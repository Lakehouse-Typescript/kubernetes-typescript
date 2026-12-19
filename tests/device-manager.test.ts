import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import type { KubernetesObject } from "../src/api/types.js";
import { DeviceManager } from "../src/node/device-manager.js";
import { extendedDeviceResource } from "../src/node/device-plugin.js";
import { TopologyManager } from "../src/node/topology-manager.js";

const resource = "example.com/gpu";
const options: protoLoader.Options = { keepCase: true, longs: String, arrays: true, objects: true };
const definitions = protoLoader.loadSync(fileURLToPath(new URL("../upstream/v1.37/kubelet-deviceplugin/v1beta1/api.proto", import.meta.url)), options);
const deviceService = definitions["v1beta1.DevicePlugin"] as grpc.ServiceDefinition;
const registrationService = definitions["v1beta1.Registration"] as grpc.ServiceDefinition;
const Registration = grpc.makeGenericClientConstructor(registrationService, "v1beta1.Registration");

async function waitFor(check: () => boolean): Promise<void> {
  const deadline = Date.now() + 15_000;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error("Device plugin update timed out");
    await delay(30);
  }
}

function pod(uid: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: uid, uid, namespace: "default" }, spec: {
    containers: [{ name: "worker", resources: { limits: { [resource]: "1" } } }],
  } };
}

test("device registration, allocation, health changes and checkpoint recovery", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-device-"));
  const sockets = join(directory, "sockets"), registry = join(directory, "registry"), state = join(directory, "state");
  const server = new grpc.Server();
  let stream: grpc.ServerWritableStream<object, object> | undefined;
  let allocations = 0, starts = 0, preferences = 0;
  server.addService(deviceService, {
    getDevicePluginOptions: (_call, callback) => callback(null, { pre_start_required: true, get_preferred_allocation_available: true }),
    listAndWatch: (call: grpc.ServerWritableStream<object, object>) => {
      stream = call;
      call.write({ devices: [
        { ID: "gpu-1", health: "Healthy", topology: { nodes: [{ ID: 0 }] } },
        { ID: "gpu-2", health: "Healthy", topology: { nodes: [{ ID: 1 }] } },
      ] });
    },
    getPreferredAllocation: (call, callback) => {
      const request = (call.request as { container_requests: Array<{ available_deviceIDs: string[] }> }).container_requests[0]!;
      preferences++;
      callback(null, { container_responses: [{ deviceIDs: [request.available_deviceIDs[0]] }] });
    },
    allocate: (call, callback) => {
      const ids = (call.request as { container_requests: Array<{ devices_ids: string[] }> }).container_requests[0]!.devices_ids;
      allocations++;
      callback(null, { container_responses: [{ envs: { GPU: ids[0] }, cdi_devices: [{ name: "example.com/gpu=" + ids[0] }],
        annotations: { source: "plugin" }, mounts: [{ container_path: "/container", host_path: "/host", read_only: true }],
        devices: [{ container_path: "/dev/container", host_path: "/dev/host", permissions: "rw" }] }] });
    },
    preStartContainer: (call, callback) => {
      assert.deepEqual((call.request as { devices_ids: string[] }).devices_ids, ["gpu-1"]);
      starts++;
      callback(null, {});
    },
  });
  const topology = await TopologyManager.create({ policy: "none" });
  const manager = await DeviceManager.create(state, sockets, registry, topology, () => undefined);
  const controller = new AbortController();
  let client: grpc.Client | undefined;
  try {
    await manager.start(controller.signal);
    await new Promise<void>((resolve, reject) => server.bindAsync("unix://" + join(sockets, "plugin.sock"), grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    client = new Registration("unix://" + join(sockets, "kubelet.sock"), grpc.credentials.createInsecure());
    const register = (client as unknown as { Register: (request: object, callback: grpc.requestCallback<object>) => void }).Register;
    await new Promise<void>((resolve, reject) => register.call(client, { version: "v1beta1", endpoint: "plugin.sock", resource_name: resource },
      (error) => error ? reject(error) : resolve()));
    await waitFor(() => manager.capacity().allocatable[resource] === "2");
    assert.equal(extendedDeviceResource(resource), true);
    assert.equal(extendedDeviceResource("kubernetes.io/gpu"), false);
    const plan = manager.plan(pod("pod-1"))!;
    assert.equal(plan.needsAllocation, true);
    await plan.allocateWithoutCpu();
    await plan.commit();
    assert.equal(allocations, 1);
    assert.equal(preferences, 1);
    assert.deepEqual(manager.options("pod-1", "worker").cdiDevices, ["example.com/gpu=gpu-1"]);
    assert.deepEqual(manager.resourceStatus("pod-1", "worker"), [{ name: resource, resources: [{ resourceID: "gpu-1", health: "Healthy" }] }]);
    assert.equal(manager.allocatableDevices().length, 2);
    assert.equal(manager.containerDevices("pod-1", "worker")[0]?.topology?.nodes[0]?.ID, 0);
    stream?.write({ devices: [{ ID: "gpu-1", health: "Unhealthy" }, { ID: "gpu-2", health: "Healthy" }] });
    await waitFor(() => manager.capacity().allocatable[resource] === "1");
    await assert.rejects(manager.preStart("pod-1", "worker"), /Allocated device is unavailable/);
    stream?.write({ devices: [{ ID: "gpu-1", health: "Healthy" }, { ID: "gpu-2", health: "Healthy" }] });
    await waitFor(() => manager.capacity().allocatable[resource] === "2");
    await manager.preStart("pod-1", "worker");
    assert.equal(starts, 1);
    manager.close();
    const restored = await DeviceManager.create(state, sockets, registry, topology, () => undefined);
    try {
      assert.equal(restored.plan(pod("pod-1"))?.needsAllocation, false);
      assert.deepEqual(restored.options("pod-1", "worker").envs, { GPU: "gpu-1" });
      await restored.prune(new Set());
      assert.deepEqual(restored.containerDevices("pod-1", "worker"), []);
    } finally { restored.close(); }
  } finally {
    client?.close();
    controller.abort();
    manager.close();
    server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});
