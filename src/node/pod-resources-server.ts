import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { mkdir } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import type { CpuManager } from "./cpu-manager.js";
import type { DeviceManager } from "./device-manager.js";
import type { DRANodePluginManager } from "./dra-node-plugins.js";
import type { MemoryManager } from "./memory-manager.js";
import { prepareUnixSocket } from "./unix-socket.js";

type JsonRecord = Record<string, unknown>;

export interface PodResourcesOptions {
  listActivePods?: boolean;
  getEnabled?: boolean;
  dynamicResources?: boolean;
}

const protoOptions: protoLoader.Options = {
  keepCase: true, longs: String, enums: String, defaults: true, arrays: true, objects: true,
};

function service(version: "v1" | "v1alpha1"): grpc.ServiceDefinition {
  const path = fileURLToPath(new URL("../../upstream/v1.37/kubelet-podresources/" + version + "/api.proto", import.meta.url));
  const definition = protoLoader.loadSync(path, protoOptions)[version + ".PodResourcesLister"];
  if (definition === undefined) throw new Error("PodResources gRPC definition is unavailable: " + version);
  return definition as grpc.ServiceDefinition;
}

const v1 = service("v1");
const v1alpha1 = service("v1alpha1");

export class PodResourcesServer {
  private server?: grpc.Server;
  private external?: AbortSignal;
  private abort?: () => void;
  private tokens = 10;
  private lastRefill = performance.now();
  private readonly socket: string;

  constructor(directory: string, private readonly pods: () => readonly KubernetesObject[],
    private readonly cpu: CpuManager | undefined, private readonly memory: MemoryManager | undefined,
    private readonly devices: DeviceManager, private readonly dra: DRANodePluginManager,
    private readonly options: PodResourcesOptions = {}) {
    this.socket = join(resolve(directory), "kubelet.sock");
  }

  private allow(): boolean {
    const now = performance.now();
    this.tokens = Math.min(10, this.tokens + (now - this.lastRefill) / 10);
    this.lastRefill = now;
    if (this.tokens < 1) return false;
    this.tokens--;
    return true;
  }

  private unary(handler: (request: JsonRecord) => object): grpc.handleUnaryCall<JsonRecord, object> {
    return (call, callback) => {
      if (!this.allow()) {
        callback({ code: grpc.status.RESOURCE_EXHAUSTED, message: "rejected by rate limit" });
        return;
      }
      try { callback(null, handler(call.request)); }
      catch (error) {
        callback({ code: grpc.status.UNKNOWN, message: error instanceof Error ? error.message : String(error) });
      }
    };
  }

  private pod(pod: KubernetesObject, alpha = false): object {
    const uid = pod.metadata.uid ?? "";
    const spec = record(pod.spec) ?? {};
    const containers = alpha ? records(spec.containers) : [
      ...records(spec.initContainers).filter((container) => container.restartPolicy === "Always"),
      ...records(spec.containers),
    ];
    const resources = containers.map((container) => {
      const name = typeof container.name === "string" ? container.name : "";
      const devices = this.devices.containerDevices(uid, name);
      if (alpha) return {
        name, devices: devices.map(({ resource_name, device_ids }) => ({ resource_name, device_ids })),
      };
      return {
        name, devices, cpu_ids: this.cpu?.exclusiveCpus(pod, name) ?? [],
        memory: this.memory?.containerMemory(uid, name) ?? [],
        dynamic_resources: this.options.dynamicResources === false ? [] : this.dra.dynamicResources(pod, container),
      };
    });
    return {
      name: pod.metadata.name ?? "", namespace: pod.metadata.namespace ?? "default", containers: resources,
      ...(alpha ? {} : { cpu_ids: this.cpu?.podCpus(uid) ?? [], memory: this.memory?.podMemory(uid) ?? [] }),
    };
  }

  async start(signal: AbortSignal): Promise<void> {
    if (this.server !== undefined) throw new Error("PodResources server is already running");
    signal.throwIfAborted();
    await mkdir(dirname(this.socket), { recursive: true, mode: 0o755 });
    await prepareUnixSocket(this.socket);
    const server = new grpc.Server();
    server.addService(v1, {
      List: this.unary(() => ({
        pod_resources: this.pods().filter((pod) => this.options.listActivePods === false ||
          (pod.status?.phase !== "Succeeded" && pod.status?.phase !== "Failed")).map((pod) => this.pod(pod)),
      })),
      GetAllocatableResources: this.unary(() => ({
        devices: this.devices.allocatableDevices(), cpu_ids: this.cpu?.allocatableCpus() ?? [],
        memory: this.memory?.allocatableMemory() ?? [],
      })),
      Get: this.unary((request) => {
        if (this.options.getEnabled === false) throw new Error("PodResources API Get method disabled");
        const name = request.pod_name;
        const namespace = request.pod_namespace;
        const pod = this.pods().find((item) => item.metadata.name === name && (item.metadata.namespace ?? "default") === namespace);
        if (pod === undefined) throw new Error("pod " + String(name) + " in namespace " + String(namespace) + " not found");
        return { pod_resources: this.pod(pod) };
      }),
    });
    server.addService(v1alpha1, {
      List: this.unary(() => ({ pod_resources: this.pods().map((pod) => this.pod(pod, true)) })),
    });
    try {
      await new Promise<void>((resolvePromise, reject) => server.bindAsync("unix://" + this.socket,
        grpc.ServerCredentials.createInsecure(), (error) => error === null ? resolvePromise() : reject(error)));
    } catch (error) { server.forceShutdown(); throw error; }
    this.server = server;
    this.external = signal;
    this.abort = () => this.close();
    signal.addEventListener("abort", this.abort, { once: true });
    if (signal.aborted) this.close();
  }

  close(): void {
    if (this.external !== undefined && this.abort !== undefined) this.external.removeEventListener("abort", this.abort);
    this.external = undefined;
    this.abort = undefined;
    this.server?.forceShutdown();
    this.server = undefined;
  }
}
