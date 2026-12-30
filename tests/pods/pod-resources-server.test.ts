import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import type { KubernetesObject } from "../../src/api/types.js";
import type { CpuManager } from "../../src/node/cpu-manager.js";
import type { DeviceManager } from "../../src/node/device-manager.js";
import type { DRANodePluginManager } from "../../src/node/dra-node-plugins.js";
import type { MemoryManager } from "../../src/node/memory-manager.js";
import { PodResourcesServer } from "../../src/node/pod-resources-server.js";

type Message = Record<string, unknown>;
type Callback = (error: grpc.ServiceError | null, response: Message) => void;
type Client = grpc.Client & {
  list(request: Message, callback: Callback): void;
  get(request: Message, callback: Callback): void;
  getAllocatableResources(request: Message, callback: Callback): void;
};

function call(client: Client, method: "list" | "get" | "getAllocatableResources", request: Message = {}): Promise<Message> {
  return new Promise((resolve, reject) => client[method](request, (error, response) => error ? reject(error) : resolve(response)));
}

test("PodResources serves current and legacy resource views over gRPC", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-resources-"));
  const stop = new AbortController();
  const active: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "active", namespace: "ns", uid: "uid" },
    spec: { initContainers: [{ name: "setup" }, { name: "sidecar", restartPolicy: "Always" }], containers: [{ name: "app" }] },
    status: { phase: "Running" } };
  const finished: KubernetesObject = { ...active, metadata: { name: "done", namespace: "ns", uid: "done-uid" }, status: { phase: "Succeeded" } };
  const device = { resource_name: "example.com/gpu", device_ids: ["gpu-1"], topology: { nodes: [{ ID: 0 }] } };
  const memory = { memory_type: "memory", size: "4096", topology: { nodes: [{ ID: 0 }] } };
  const cpu = { exclusiveCpus: () => [2], podCpus: () => [2, 3], allocatableCpus: () => [0, 1, 2, 3] } as unknown as CpuManager;
  const memories = { containerMemory: () => [memory], podMemory: () => [memory], allocatableMemory: () => [memory] } as unknown as MemoryManager;
  const devices = { containerDevices: () => [device], allocatableDevices: () => [device] } as unknown as DeviceManager;
  const dra = { dynamicResources: () => [{ claim_name: "claim", claim_namespace: "ns", claim_resources: [{
    driver_name: "example.com", pool_name: "pool", device_name: "gpu", cdi_devices: [{ name: "example.com/gpu=1" }],
  }] }] } as unknown as DRANodePluginManager;
  const options = { listActivePods: true, getEnabled: true, dynamicResources: true };
  let failPodList = false;
  const server = new PodResourcesServer(directory, () => {
    if (failPodList) throw new Error("pod list failed");
    return [active, finished];
  }, cpu, memories, devices, dra, options);
  const clients: Client[] = [];
  try {
    await server.start(stop.signal);
    await assert.rejects(server.start(stop.signal), /already running/);
    for (const version of ["v1", "v1alpha1"] as const) {
      const definition = protoLoader.loadSync(fileURLToPath(new URL("../../upstream/v1.37/kubelet-podresources/" + version + "/api.proto", import.meta.url)),
        { keepCase: true, longs: String, enums: String, defaults: true, arrays: true, objects: true });
      const loaded = grpc.loadPackageDefinition(definition) as unknown as Record<string, { PodResourcesLister: grpc.ServiceClientConstructor }>;
      clients.push(new loaded[version]!.PodResourcesLister("unix://" + join(directory, "kubelet.sock"), grpc.credentials.createInsecure()) as unknown as Client);
    }
    const current = clients[0]!, legacy = clients[1]!;
    const listed = (await call(current, "list")).pod_resources as Message[];
    assert.equal(listed.length, 1);
    assert.deepEqual(listed[0]?.cpu_ids, ["2", "3"]);
    const containers = listed[0]?.containers as Message[];
    assert.deepEqual(containers.map((container) => container.name), ["sidecar", "app"]);
    assert.deepEqual(containers[1]?.cpu_ids, ["2"]);
    assert.equal((containers[1]?.dynamic_resources as Message[])[0]?.claim_name, "claim");
    assert.equal((containers[1]?.devices as Message[])[0]?.resource_name, "example.com/gpu");
    assert.deepEqual((await call(current, "get", { pod_name: "active", pod_namespace: "ns" })).pod_resources, listed[0]);
    const allocatable = await call(current, "getAllocatableResources");
    assert.deepEqual(allocatable.cpu_ids, ["0", "1", "2", "3"]);
    assert.equal((allocatable.memory as Message[])[0]?.size, "4096");
    const old = (await call(legacy, "list")).pod_resources as Message[];
    assert.deepEqual(old.map((pod) => pod.name), ["active", "done"]);
    assert.deepEqual((old[0]?.containers as Message[]).map((container) => container.name), ["app"]);
    options.listActivePods = false;
    options.dynamicResources = false;
    const all = (await call(current, "list")).pod_resources as Message[];
    assert.equal(all.length, 2);
    assert.deepEqual(((all[0]?.containers as Message[])[0]?.dynamic_resources), []);
    options.getEnabled = false;
    await assert.rejects(call(current, "get", { pod_name: "active", pod_namespace: "ns" }), /disabled/);
    options.getEnabled = true;
    await assert.rejects(call(current, "get", { pod_name: "missing", pod_namespace: "ns" }), /not found/);
    failPodList = true;
    await assert.rejects(call(current, "list"), /pod list failed/);
    failPodList = false;
    const limiter = server as unknown as { tokens: number; lastRefill: number };
    limiter.tokens = 0;
    limiter.lastRefill = performance.now() + 1_000_000;
    await assert.rejects(call(current, "list"), (error) =>
      error instanceof Error && "code" in error && error.code === grpc.status.RESOURCE_EXHAUSTED);
  } finally {
    for (const client of clients) client.close();
    stop.abort();
    server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("PodResources supplies empty defaults for absent managers and malformed Pod fields", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-resources-defaults-"));
  const stop = new AbortController();
  const pods: KubernetesObject[] = [
    { apiVersion: "v1", kind: "Pod", metadata: {}, spec: "invalid" } as unknown as KubernetesObject,
    { apiVersion: "v1", kind: "Pod", metadata: { name: "" }, spec: { containers: [{}] } },
  ];
  let failure: unknown;
  const devices = { containerDevices: () => [], allocatableDevices: () => [] } as unknown as DeviceManager;
  const dra = { dynamicResources: () => [] } as unknown as DRANodePluginManager;
  const server = new PodResourcesServer(directory, () => {
    if (failure !== undefined) throw failure;
    return pods;
  }, undefined, undefined, devices, dra);
  const clients: Client[] = [];
  try {
    await server.start(stop.signal);
    const definition = protoLoader.loadSync(fileURLToPath(new URL("../../upstream/v1.37/kubelet-podresources/v1/api.proto", import.meta.url)),
      { keepCase: true, longs: String, enums: String, defaults: true, arrays: true, objects: true });
    const loaded = grpc.loadPackageDefinition(definition) as unknown as Record<string, { PodResourcesLister: grpc.ServiceClientConstructor }>;
    const client = new loaded.v1!.PodResourcesLister("unix://" + join(directory, "kubelet.sock"), grpc.credentials.createInsecure()) as unknown as Client;
    clients.push(client);

    const listed = (await call(client, "list")).pod_resources as Message[];
    assert.equal(listed.length, 2);
    assert.equal(listed[0]?.name, "");
    assert.equal(listed[0]?.namespace, "default");
    assert.deepEqual(listed[0]?.containers, []);
    const container = ((listed[1]?.containers as Message[])[0]);
    assert.equal(container?.name, "");
    assert.deepEqual(container?.cpu_ids, []);
    assert.deepEqual(container?.memory, []);
    assert.deepEqual(container?.dynamic_resources, []);
    assert.deepEqual((await call(client, "get", { pod_name: "", pod_namespace: "default" })).pod_resources, listed[1]);
    assert.deepEqual(await call(client, "getAllocatableResources"), { devices: [], cpu_ids: [], memory: [] });

    failure = "non-error Pod source failure";
    await assert.rejects(call(client, "list"), /non-error Pod source failure/);
  } finally {
    for (const client of clients) client.close();
    stop.abort();
    server.close();
    await rm(directory, { recursive: true, force: true });
  }
});
