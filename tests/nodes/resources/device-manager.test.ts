import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DeviceManager, DevicePlan } from "../../../src/node/device-manager.js";
import { DevicePluginConnections, extendedDeviceResource, type PluginDevice } from "../../../src/node/device-plugin.js";
import type { MemoryPlan } from "../../../src/node/memory-manager.js";
import { checkpointDigest } from "../../../src/node/resource-checkpoint.js";
import { TopologyManager } from "../../../src/node/topology-manager.js";

const resource = "example.com/gpu";
const options: protoLoader.Options = { keepCase: true, longs: String, arrays: true, objects: true };
const definitions = protoLoader.loadSync(fileURLToPath(new URL("../../../upstream/v1.37/kubelet-deviceplugin/v1beta1/api.proto", import.meta.url)), options);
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

type UnaryCall = grpc.ServerUnaryCall<Record<string, unknown>, object>;
type UnaryCallback = grpc.sendUnaryData<object>;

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
  let allocations = 0, starts = 0, preferences = 0, streams = 0;
  server.addService(deviceService, {
    getDevicePluginOptions: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { pre_start_required: true, get_preferred_allocation_available: true }),
    listAndWatch: (call: grpc.ServerWritableStream<object, object>) => {
      streams += 1;
      stream = call;
      call.write({ devices: [
        { ID: "gpu-1", health: "Healthy", topology: { nodes: [{ ID: 0 }] } },
        { ID: "gpu-2", health: "Healthy", topology: { nodes: [{ ID: 1 }] } },
      ] });
    },
    getPreferredAllocation: (call: UnaryCall, callback: UnaryCallback) => {
      const request = (call.request as { container_requests: Array<{ available_deviceIDs: string[] }> }).container_requests[0]!;
      preferences++;
      callback(null, { container_responses: [{ deviceIDs: [request.available_deviceIDs[0]] }] });
    },
    allocate: (call: UnaryCall, callback: UnaryCallback) => {
      const ids = (call.request as { container_requests: Array<{ devices_ids: string[] }> }).container_requests[0]!.devices_ids;
      allocations++;
      callback(null, { container_responses: [{ envs: { GPU: ids[0] }, cdi_devices: [{ name: "example.com/gpu=" + ids[0] }],
        annotations: { source: "plugin" }, mounts: [{ container_path: "/container", host_path: "/host", read_only: true }],
        devices: [{ container_path: "/dev/container", host_path: "/dev/host", permissions: "rw" }] }] });
    },
    preStartContainer: (call: UnaryCall, callback: UnaryCallback) => {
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
    await new Promise<void>((resolve, reject) => register.call(client, { version: "v1beta1", endpoint: "plugin.sock", resource_name: resource },
      (error) => error ? reject(error) : resolve()));
    await waitFor(() => streams === 2 && manager.capacity().allocatable[resource] === "2");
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

    const committedPlan = manager.plan(pod("pod-2"));
    const stalePlan = manager.plan(pod("pod-3"));
    assert.ok(committedPlan && stalePlan);
    await committedPlan.allocateWithoutCpu();
    await stalePlan.allocateWithoutCpu();
    await committedPlan.commit();
    await assert.rejects(stalePlan.commit(), /Device Manager state changed during allocation/);

    stream?.write({ devices: [{ ID: "", health: "Healthy" }] });
    await waitFor(() => manager.capacity().allocatable[resource] === "0");
    manager.close();
    const restored = await DeviceManager.create(state, sockets, registry, topology, () => undefined);
    try {
      const restoredPlan = restored.plan(pod("pod-1"))!;
      assert.equal(restoredPlan.needsAllocation, false);
      assert.equal(restoredPlan.hints().length, 1);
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

test("device plans aggregate init-container requests and coordinate pod-level memory allocation", async () => {
  const devices = new Map<string, PluginDevice>();
  const plugins = {
    devices: () => devices,
    endpoint: () => undefined,
  } as unknown as DevicePluginConnections;
  const topology = {
    policy: "none", scope: "pod", merge: () => undefined,
  } as unknown as TopologyManager;
  const value = pod("pod-plan");
  value.spec = {
    initContainers: [
      { name: "sidecar", restartPolicy: "Always", resources: { limits: { [resource]: "1" } } },
      { name: "setup", restartPolicy: "Never", resources: { limits: { [resource]: "1" } } },
    ],
    containers: [{ name: "worker", resources: { limits: { [resource]: "1" } } }],
  };
  const requestPlan = new DevicePlan(value, new Set([resource]), new Map(), plugins, topology, undefined, async () => undefined);
  assert.equal(requestPlan.needsAllocation, true);
  assert.equal(requestPlan.hints().length, 1);

  const resourceFreePod = pod("pod-memory-plan");
  resourceFreePod.spec = { initContainers: [{ name: "sidecar", restartPolicy: "Always" }, { name: "setup" }],
    containers: [{ name: "worker" }] };
  const plan = new DevicePlan(resourceFreePod, new Set(), new Map(), plugins, topology, undefined, async () => undefined);
  await plan.allocateWithoutCpu();

  let podAllocations = 0, containerAllocations = 0;
  const podMemory = {
    podLevel: true,
    hints: () => undefined,
    allocatePod: () => { podAllocations++; },
    allocateContainer: () => { containerAllocations++; },
  } as unknown as MemoryPlan;
  await plan.allocateWithoutCpu(podMemory);
  assert.equal(podAllocations, 1);
  assert.equal(containerAllocations, 0);

  const containerMemory = {
    ...podMemory,
    podLevel: false,
    allocateContainer: () => { containerAllocations++; },
  } as unknown as MemoryPlan;
  await plan.allocateWithoutCpu(containerMemory);
  assert.equal(containerAllocations, 3);
});

test("device plugin directory registration switches to a remaining endpoint", { timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "kts-device-dir-"));
  const registry = join(directory, "registry"), sockets = join(directory, "sockets");
  await mkdir(registry);
  const registration = protoLoader.loadSync(fileURLToPath(new URL("../../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", import.meta.url)),
    { keepCase: true })["pluginregistration.Registration"] as grpc.ServiceDefinition;
  const servers: grpc.Server[] = [], notifications: boolean[] = [];
  const connections = new DevicePluginConnections(sockets, registry, () => undefined);
  const controller = new AbortController();
  try {
    for (const name of ["first", "second"]) {
      const path = join(registry, name + ".sock");
      const server = new grpc.Server();
      servers.push(server);
      server.addService(registration, {
        getInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { type: "DevicePlugin", name: resource,
          endpoint: name === "first" ? "unix://" + path : "unix:" + path,
          supported_versions: ["v1beta1"] }),
        notifyRegistrationStatus: (call: UnaryCall, callback: UnaryCallback) => { notifications.push(call.request.plugin_registered as boolean); callback(null, {}); },
      });
      server.addService(deviceService, {
        getDevicePluginOptions: (_call: UnaryCall, callback: UnaryCallback) => callback(null, {}),
        listAndWatch: (call: grpc.ServerWritableStream<object, object>) => {
          call.write({ devices: [{ ID: name, health: "Healthy" }] });
        },
        getPreferredAllocation: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { container_responses: [{}] }),
        allocate: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { container_responses: [] }),
        preStartContainer: (_call: UnaryCall, callback: UnaryCallback) => callback(null, {}),
      });
      await new Promise<void>((resolve, reject) => server.bindAsync("unix://" + path, grpc.ServerCredentials.createInsecure(),
        (error) => error ? reject(error) : resolve()));
    }
    await connections.start(controller.signal);
    await waitFor(() => notifications.length === 2 && connections.capacity().allocatable[resource] === "1");
    const primary = connections.endpoint(resource)?.path;
    assert.ok(primary);
    const endpoint = connections.endpoint(resource);
    assert.ok(endpoint);
    assert.deepEqual(await endpoint.preferred([], [], 0), []);
    await assert.rejects(endpoint.allocate(["missing"]), /no container allocation/);
    await endpoint.preStart([]);
    const aborted = new AbortController();
    aborted.abort(new Error("request canceled"));
    await assert.rejects(endpoint.preferred([], [], 0, aborted.signal), /request canceled/);
    await unlink(primary);
    await waitFor(() => connections.endpoint(resource) !== undefined && connections.endpoint(resource)?.path !== primary);
    const remaining = connections.endpoint(resource)?.path;
    assert.ok(remaining);
    assert.notEqual(remaining, primary);
    assert.deepEqual(notifications, [true, true]);
    await unlink(remaining);
    await waitFor(() => connections.capacity().allocatable[resource] === "0");
    assert.equal(connections.capacity().capacity[resource], "1");
  } finally {
    controller.abort();
    connections.close();
    for (const server of servers) server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});

test("extended device resource names validate Kubernetes domain and key limits", () => {
  for (const name of ["example.com/gpu", "custom.example/test_key", "localhost/device-1"]) {
    assert.equal(extendedDeviceResource(name), true, name);
  }
  for (const name of [
    "", "gpu", "example.com/gpu/extra", "kubernetes.io/gpu", "compute.kubernetes.io/gpu", "requests.example.com/gpu",
    "EXAMPLE.com/gpu", "example-.com/gpu", "example..com/gpu", `${"a".repeat(64)}.com/gpu`,
    `example.com/${"g".repeat(64)}`, "example.com/-gpu", "example.com/gpu!", `${"a".repeat(254)}/gpu`,
  ]) assert.equal(extendedDeviceResource(name), false, name);
});

test("device checkpoint recovery rejects malformed allocations and artifact data", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kts-device-checkpoint-"));
  const state = join(directory, "state"), sockets = join(directory, "sockets"), registry = join(directory, "registry");
  const checkpointPath = join(state, "device_manager_state");
  const topology = await TopologyManager.create({ policy: "none" });
  await mkdir(state, { recursive: true });
  const data = (allocations: unknown, registered: unknown = []) => ({ version: 1, registered, allocations });
  const save = async (value: Record<string, unknown>, checksum = checkpointDigest(value)) => {
    await writeFile(checkpointPath, JSON.stringify({ data: value, checksum }), "utf8");
  };
  const create = () => DeviceManager.create(state, sockets, registry, topology, () => undefined);

  try {
    const invalidEnvelopes = [
      { value: { ...data({}), version: 2 }, message: /Invalid Device Manager checkpoint/ },
      { value: data({}, "invalid"), message: /Invalid Device Manager checkpoint/ },
      { value: data([]), message: /Invalid Device Manager checkpoint/ },
      { value: data({}), checksum: "invalid", message: /Invalid Device Manager checkpoint/ },
    ];
    for (const item of invalidEnvelopes) {
      await save(item.value, item.checksum);
      await assert.rejects(create(), item.message);
    }
    await save(data({}, ["invalid"]));
    await assert.rejects(create(), /Invalid registered device resource/);

    const allocation = (ids: unknown = ["gpu-1"], options: {
      topology?: unknown;
      artifacts?: unknown;
    } = {}) => ({ ids, topology: options.topology === undefined ? { "gpu-1": [] } : options.topology,
      artifacts: options.artifacts === undefined ? {} : options.artifacts });
    const validDevice = allocation();
    const invalidAllocations = [
      { allocations: { pod: null }, message: /Invalid device checkpoint Pod/ },
      { allocations: { "": {} }, message: /Invalid device checkpoint Pod/ },
      { allocations: { pod: { worker: null } }, message: /Invalid device checkpoint container/ },
      { allocations: { pod: { "": {} } }, message: /Invalid device checkpoint container/ },
      { allocations: { pod: { worker: { invalid: validDevice } } }, message: /Invalid device checkpoint allocation/ },
      { allocations: { pod: { worker: { [resource]: allocation("gpu-1") } } }, message: /Invalid device checkpoint allocation/ },
      { allocations: { pod: { worker: { [resource]: allocation([]) } } }, message: /Invalid device checkpoint allocation/ },
      { allocations: { pod: { worker: { [resource]: allocation([""]) } } }, message: /Invalid device checkpoint allocation/ },
      { allocations: { pod: { worker: { [resource]: allocation(["x".repeat(64)]) } } }, message: /Invalid device checkpoint allocation/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1", "gpu-1"]) } } }, message: /Invalid device checkpoint allocation/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1"], { topology: {} }) } } }, message: /Invalid device checkpoint topology/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1"], { topology: null }) } } }, message: /Invalid device checkpoint topology/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1"], { topology: { "gpu-1": [-1] } }) } } }, message: /Invalid device checkpoint topology/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1"], { artifacts: null }) } } }, message: /Invalid device plugin allocation response/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1"], { artifacts: { envs: { "": "bad" } } }) } } }, message: /Invalid device plugin string map/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1"], { artifacts: { mounts: [{ container_path: "relative", host_path: "/host" }] } }) } } }, message: /Invalid device plugin mount/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1"], { artifacts: { devices: [{ container_path: "/device", host_path: "relative", permissions: "rw" }] } }) } } }, message: /Invalid device plugin device/ },
      { allocations: { pod: { worker: { [resource]: allocation(["gpu-1"], { artifacts: { cdiDevices: [""] } }) } } }, message: /Invalid CDI device name/ },
      { allocations: {
        first: { worker: { [resource]: validDevice } },
        second: { worker: { [resource]: validDevice } },
      }, message: /assigns a device to multiple Pods/ },
    ];
    for (const item of invalidAllocations) {
      await save(data(item.allocations));
      await assert.rejects(create(), item.message);
    }

    await save(data({ pod: { worker: { [resource]: validDevice } } }, [resource]));
    const restored = await create();
    try {
      assert.equal(restored.capacity().capacity[resource], "0");
      assert.equal(restored.capacity().allocatable[resource], "0");
      assert.equal(restored.containerDevices("pod", "worker")[0]?.topology, undefined);
      assert.deepEqual(restored.resourceStatus("pod", "worker"), [{
        name: resource,
        resources: [{ resourceID: "gpu-1", health: "Unknown" }],
      }]);
    } finally {
      restored.close();
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("device manager skips absent Pod allocations and propagates checkpoint read errors", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kts-device-manager-state-"));
  const state = join(directory, "state"), sockets = join(directory, "sockets"), registry = join(directory, "registry");
  const topology = await TopologyManager.create({ policy: "none" });
  try {
    const manager = await DeviceManager.create(state, sockets, registry, topology, () => undefined);
    try {
      const withoutUid = pod("unnamed");
      delete withoutUid.metadata.uid;
      assert.equal(manager.plan(withoutUid), undefined);
      await manager.removePod("missing");
      await manager.prune(new Set());
    } finally {
      manager.close();
    }

    const invalidStatePath = join(directory, "state-file");
    await writeFile(invalidStatePath, "not a directory", "utf8");
    await assert.rejects(DeviceManager.create(invalidStatePath, sockets, registry, topology, () => undefined), { code: "ENOTDIR" });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("kubelet device registration rejects invalid versions, resources, and socket names", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kts-device-register-"));
  const sockets = join(directory, "sockets"), registry = join(directory, "registry");
  const connections = new DevicePluginConnections(sockets, registry, () => undefined);
  const controller = new AbortController();
  let client: grpc.Client | undefined;
  try {
    await connections.start(controller.signal);
    await connections.start(controller.signal);
    client = new Registration("unix://" + join(sockets, "kubelet.sock"), grpc.credentials.createInsecure());
    const register = (client as unknown as { Register: (request: object, callback: grpc.requestCallback<object>) => void }).Register;
    for (const request of [
      { version: "v1alpha1", endpoint: "plugin.sock", resource_name: resource },
      { version: "v1beta1", endpoint: "plugin.sock", resource_name: "kubernetes.io/gpu" },
      { version: "v1beta1", endpoint: "", resource_name: resource },
      { version: "v1beta1", endpoint: "../plugin.sock", resource_name: resource },
      { version: "v1beta1", endpoint: ".", resource_name: resource },
      { version: "v1beta1", endpoint: "..", resource_name: resource },
    ]) {
      await assert.rejects(new Promise<void>((resolve, reject) => register.call(client, request,
        (error) => error ? reject(error) : resolve())), (error: unknown) =>
        typeof error === "object" && error !== null && "code" in error && error.code === grpc.status.INVALID_ARGUMENT);
    }
    await assert.rejects(new Promise<void>((resolve, reject) => register.call(client,
      { version: "v1beta1", endpoint: "missing.sock", resource_name: resource },
      (error) => error ? reject(error) : resolve())), (error: unknown) =>
      typeof error === "object" && error !== null && "code" in error && error.code === grpc.status.UNAVAILABLE);
  } finally {
    client?.close();
    controller.abort();
    connections.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("registry scanning rejects malformed plugin details and ignores other plugin types", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kts-device-invalid-registry-"));
  const sockets = join(directory, "sockets"), registry = join(directory, "registry");
  await mkdir(registry);
  const connections = new DevicePluginConnections(sockets, registry, () => undefined);
  const controller = new AbortController();
  const registration = protoLoader.loadSync(fileURLToPath(new URL("../../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", import.meta.url)),
    { keepCase: true })["pluginregistration.Registration"] as grpc.ServiceDefinition;
  const servers: grpc.Server[] = [];
  const outcomes: Array<{ name: string; registered: boolean }> = [];
  try {
    for (const [socketName, info] of [
      ["other.sock", { type: "CSIPlugin", name: resource, supported_versions: ["v1beta1"] }],
      ["invalid-name.sock", { type: "DevicePlugin", name: "kubernetes.io/gpu", supported_versions: ["v1beta1"] }],
      ["invalid-version.sock", { type: "DevicePlugin", name: resource, supported_versions: ["v1alpha1"] }],
      ["relative-endpoint.sock", { type: "DevicePlugin", name: resource, endpoint: "plugin.sock", supported_versions: ["v1beta1"] }],
    ] as const) {
      const path = join(registry, socketName);
      const server = new grpc.Server();
      servers.push(server);
      server.addService(registration, {
        getInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, info),
        notifyRegistrationStatus: (call: UnaryCall, callback: UnaryCallback) => {
          outcomes.push({ name: socketName, registered: call.request.plugin_registered as boolean });
          callback(null, {});
        },
      });
      await new Promise<void>((resolve, reject) => server.bindAsync("unix://" + path, grpc.ServerCredentials.createInsecure(),
        (error) => error ? reject(error) : resolve()));
    }
    await connections.start(controller.signal);
    await waitFor(() => outcomes.length >= 3);
    assert.deepEqual(outcomes.map(({ name, registered }) => [name, registered]).sort(), [
      ["invalid-name.sock", false], ["invalid-version.sock", false], ["relative-endpoint.sock", false],
    ]);
    assert.deepEqual(connections.names(), []);
  } finally {
    controller.abort();
    connections.close();
    for (const server of servers) server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});
