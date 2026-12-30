import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DRANodePluginManager } from "../../../src/node/dra-node-plugins.js";
import { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";

type UnaryCall = grpc.ServerUnaryCall<Record<string, unknown>, unknown>;
type UnaryCallback = grpc.sendUnaryData<unknown>;

function serviceDefinition(path: string, name: string): grpc.ServiceDefinition {
  return protoLoader.loadSync(fileURLToPath(new URL(path, import.meta.url)), { keepCase: true })[name] as grpc.ServiceDefinition;
}

const registration = serviceDefinition("../../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", "pluginregistration.Registration");
const dra = serviceDefinition("../../../upstream/v1.37/kubelet-dra/v1/api.proto", "k8s.io.kubelet.pkg.apis.dra.v1.DRAPlugin");

function pod(uid: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: uid, uid, namespace: "team" },
    spec: { resourceClaims: [{ name: "gpu", resourceClaimName: "claim" }] } };
}

function claim(): KubernetesObject {
  return { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim", metadata: { name: "claim", namespace: "team", uid: "claim-uid" },
    status: { reservedFor: [{ resource: "pods", uid: "pod-1" }, { resource: "pods", uid: "pod-2" }],
      allocation: { devices: { results: [{ driver: "gpu.example.com", pool: "pool", device: "gpu-1", request: "fast" }] } } } };
}

test("DRA registration prepares shared claims, restores state and unprepares the last pod", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-"));
  const registrationDirectory = join(directory, "registration");
  const statePath = join(directory, "state.json");
  const endpoint = "unix://" + join(registrationDirectory, "plugin.sock");
  const { mkdir } = await import("node:fs/promises");
  await mkdir(registrationDirectory);
  const server = new grpc.Server();
  let prepares = 0, unprepares = 0;
  const registrations: boolean[] = [];
  server.addService(registration, {
    getInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { type: "DRAPlugin", name: "gpu.example.com", endpoint,
      supported_versions: ["v1.DRAPlugin"] }),
    notifyRegistrationStatus: (call: UnaryCall, callback: UnaryCallback) => { registrations.push(call.request.plugin_registered as boolean); callback(null, {}); },
  });
  server.addService(dra, {
    nodePrepareResources: (call: UnaryCall, callback: UnaryCallback) => {
      const request = call.request as { claims: Array<{ uid: string; name: string; namespace: string }> };
      assert.deepEqual(request.claims, [{ uid: "claim-uid", name: "claim", namespace: "team" }]);
      prepares++;
      callback(null, { claims: { "claim-uid": { devices: [
        { request_names: ["fast"], pool_name: "pool", device_name: "gpu-1", cdi_device_ids: ["gpu.example.com/device=1"], share_id: "share" },
      ] } } });
    },
    nodeUnprepareResources: (call: UnaryCall, callback: UnaryCallback) => {
      assert.equal((call.request as { claims: Array<{ uid: string }> }).claims[0]?.uid, "claim-uid");
      unprepares++;
      callback(null, { claims: { "claim-uid": {} } });
    },
  });
  const api = new KubernetesApiClient("http://localhost", "token");
  context.mock.method(api, "get", async <T>(path: string): Promise<T> => {
    assert.equal(path, "/apis/resource.k8s.io/v1/namespaces/team/resourceclaims/claim");
    return claim() as T;
  });
  const managers: DRANodePluginManager[] = [];
  try {
    await new Promise<void>((resolve, reject) => server.bindAsync(endpoint, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    const first = new DRANodePluginManager(api, registrationDirectory, statePath, { enabled: true, changed: () => undefined });
    managers.push(first);
    await first.start();
    await first.preparePod(pod("pod-1"));
    await first.preparePod(pod("pod-2"));
    assert.equal(prepares, 1);
    const container = { name: "worker", resources: { claims: [{ name: "gpu", request: "fast" }] } };
    assert.deepEqual(first.containerDevices(pod("pod-1"), container), [{ name: "gpu.example.com/device=1" }]);
    assert.deepEqual(first.containerDevices(pod("pod-1"), { resources: { claims: [{ name: "gpu", request: "slow" }] } }), []);
    assert.deepEqual(first.dynamicResources(pod("pod-1"), container), [{ claim_name: "claim", claim_namespace: "team",
      claim_resources: [{ driver_name: "gpu.example.com", pool_name: "pool", device_name: "gpu-1", share_id: "share",
        cdi_devices: [{ name: "gpu.example.com/device=1" }] }] }]);
    assert.deepEqual(first.resourceStatus(pod("pod-1"), container, true), [{ name: "claim:gpu/fast",
      resources: [{ resourceID: "gpu.example.com/device=1", health: "Unknown" }] }]);
    assert.deepEqual(first.resourceStatus(pod("pod-1"), { resources: { claims: [{ name: "gpu", request: "slow" }] } }, false), []);
    assert.deepEqual(first.resourceStatus(pod("other"), container, false), []);
    const state = JSON.parse(await readFile(statePath, "utf8")) as { claims: Array<{ podUids: string[] }> };
    assert.deepEqual(state.claims[0]?.podUids, ["pod-1", "pod-2"]);
    first.close();

    const restored = new DRANodePluginManager(api, registrationDirectory, statePath);
    managers.push(restored);
    await restored.start();
    await restored.preparePod(pod("pod-1"));
    assert.equal(prepares, 2);
    await restored.unpreparePod("pod-1");
    assert.equal(unprepares, 0);
    await restored.reconcileActivePods(new Set());
    assert.equal(unprepares, 1);
    assert.deepEqual((JSON.parse(await readFile(statePath, "utf8")) as { claims: unknown[] }).claims, []);
    assert.deepEqual(registrations, [true, true]);
  } finally {
    for (const manager of managers) manager.close();
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA rejects invalid checkpoints and unreserved claims before preparing devices", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-state-"));
  const statePath = join(directory, "state.json");
  const api = new KubernetesApiClient("http://localhost", "token");
  context.mock.method(api, "get", async <T>(): Promise<T> => claim() as T);
  const manager = new DRANodePluginManager(api, join(directory, "registration"), statePath);
  try {
    await writeFile(statePath, "{invalid");
    await assert.rejects(manager.start(), /invalid JSON/);
    await assert.rejects(manager.preparePod(pod("other-pod")), /not reserved/);
    await assert.rejects(manager.preparePod({ ...pod("pod-1"), metadata: { name: "pod" } }), /Pod identity/);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA state files reject malformed claims and driver records", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-state-shapes-"));
  const driver = { name: "gpu.example.com", skipPrepare: false, skipUnprepare: false, attempted: true, prepared: true, devices: [] };
  const savedClaim = { namespace: "team", name: "claim", uid: "claim-uid", podUids: ["pod-1"], drivers: [driver] };
  const cases: Array<[unknown, RegExp]> = [
    [{ version: 2, claims: [] }, /unsupported format/],
    [{ version: 1, claims: [{}] }, /invalid ResourceClaim entry/],
    [{ version: 1, claims: [{ ...savedClaim, podUids: [4] }] }, /invalid Pod reference/],
    [{ version: 1, claims: [{ ...savedClaim, drivers: [{}] }] }, /invalid driver entry/],
    [{ version: 1, claims: [{ ...savedClaim, drivers: [{ ...driver, devices: [null] }] }] }, /invalid prepared device data/],
    [{ version: 1, claims: [savedClaim, savedClaim] }, /duplicate ResourceClaims/],
  ];
  try {
    for (const [index, [value, message]] of cases.entries()) {
      const statePath = join(directory, `state-${index}.json`);
      await writeFile(statePath, JSON.stringify(value));
      const manager = new DRANodePluginManager({} as KubernetesApiClient, join(directory, `registration-${index}`), statePath);
      try { await assert.rejects(manager.start(), message); }
      finally { manager.close(); }
    }
    const unreadablePath = join(directory, "unreadable");
    await mkdir(unreadablePath);
    const unreadable = new DRANodePluginManager({} as KubernetesApiClient, join(directory, "registration-unreadable"), unreadablePath);
    try { await assert.rejects(unreadable.start(), { code: "EISDIR" }); }
    finally { unreadable.close(); }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("DRA maps extended claim requests and retries unprepare when a driver disappears", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-extended-"));
  const api = new KubernetesApiClient("http://localhost", "token");
  const claimValue: KubernetesObject = { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim",
    metadata: { name: "extended", namespace: "team", uid: "extended-uid" },
    status: { reservedFor: [{ resource: "pods", uid: "pod-1" }], allocation: { devices: { results: [
      { driver: "gpu.example.com", pool: "pool", device: "gpu-1", request: "fast" },
    ] } } } };
  let currentClaim = claimValue;
  context.mock.method(api, "get", async <T>(): Promise<T> => currentClaim as T);
  const device = { pool_name: "pool", device_name: "gpu-1", request_names: ["fast"],
    cdi_device_ids: ["gpu.example.com/device=1"], share_id: "shared" };
  let failUnprepare = false;
  const plugin = { async call(method: string) {
    if (method === "NodePrepareResources") return { claims: { "extended-uid": { devices: [device] } } };
    if (failUnprepare) throw new Error("driver unavailable");
    return { claims: { "extended-uid": {} } };
  } };
  let activePlugin: typeof plugin | undefined = plugin;
  const manager = new DRANodePluginManager(api, join(directory, "registration"), join(directory, "state.json"));
  Object.assign(manager, { getPlugin: () => activePlugin });
  const workload: KubernetesObject = { ...pod("pod-1"), spec: {}, status: { extendedResourceClaimStatus: {
    resourceClaimName: "extended", requestMappings: [{ containerName: "worker", requestName: "fast" }],
  } } };
  try {
    await manager.start();
    await manager.preparePod(workload);
    const worker = { name: "worker" };
    assert.deepEqual(manager.containerDevices(workload, worker), [{ name: "gpu.example.com/device=1" }]);
    assert.deepEqual(manager.dynamicResources(workload, worker), [{ claim_name: "extended", claim_namespace: "team",
      claim_resources: [{ driver_name: "gpu.example.com", pool_name: "pool", device_name: "gpu-1", share_id: "shared",
        cdi_devices: [{ name: "gpu.example.com/device=1" }] }] }]);

    currentClaim = { ...claimValue, metadata: { ...claimValue.metadata, uid: "replacement-uid" } };
    await assert.rejects(manager.preparePod(workload), /was replaced while its devices are prepared/);
    currentClaim = claimValue;
    activePlugin = undefined;
    await assert.rejects(manager.unpreparePod("pod-1"), /is not registered while/);
    activePlugin = plugin;
    failUnprepare = true;
    const log = context.mock.method(console, "error", () => undefined);
    await manager.reconcileActivePods(new Set());
    assert.equal(log.mock.callCount(), 1);
    failUnprepare = false;
    await manager.unpreparePod("pod-1");
    assert.deepEqual((JSON.parse(await readFile(join(directory, "state.json"), "utf8")) as { claims: unknown[] }).claims, []);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA removes temporary checkpoint files when state replacement fails", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-checkpoint-"));
  const statePath = join(directory, "state.json");
  const manager = new DRANodePluginManager({} as KubernetesApiClient, join(directory, "registration"), statePath);
  try {
    await manager.start();
    await mkdir(statePath);
    const persist = (manager as unknown as { persistState(): Promise<void> }).persistState.bind(manager);
    await assert.rejects(persist());
    assert.equal((await readdir(directory)).some((entry) => entry.startsWith("state.json.") && entry.endsWith(".tmp")), false);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA retries socket scans and forgets removed registrations", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-scan-"));
  const registrationDirectory = join(directory, "registration");
  const manager = new DRANodePluginManager({} as KubernetesApiClient, registrationDirectory, join(directory, "state.json"));
  const internal = manager as unknown as {
    scheduleScan(signal?: AbortSignal): void;
    scan(signal?: AbortSignal): Promise<void>;
    scanDirectory(signal?: AbortSignal): Promise<void>;
    scanTask?: Promise<void>;
    sockets: Map<string, { signature: string; driverName: string; endpoint: string }>;
    ignoredSockets: Map<string, string>;
    plugins: Map<string, Map<string, { close(): void }>>;
  };
  const log = context.mock.method(console, "error", () => undefined);
  try {
    internal.scheduleScan();
    const scheduled = internal.scanTask;
    assert.ok(scheduled);
    internal.scheduleScan();
    await scheduled;
    assert.equal(log.mock.callCount(), 1);
    await internal.scan();
    assert.equal(log.mock.callCount(), 2);
    const aborted = new AbortController();
    aborted.abort();
    internal.scheduleScan(aborted.signal);
    assert.equal(internal.scanTask, undefined);

    await mkdir(registrationDirectory);
    let closed = 0;
    const socket = join(registrationDirectory, "removed.sock");
    internal.sockets.set(socket, { signature: "old", driverName: "gpu.example.com", endpoint: socket });
    internal.ignoredSockets.set(join(registrationDirectory, "ignored.sock"), "old");
    internal.plugins.set("gpu.example.com", new Map([[socket, { close: () => { closed++; } }]]));
    await internal.scanDirectory();
    assert.equal(closed, 1);
    assert.equal(internal.sockets.size, 0);
    assert.equal(internal.ignoredSockets.size, 0);
    assert.equal(internal.plugins.size, 0);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA registration reports a plugin that fails to identify itself", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-registration-error-"));
  const registrationDirectory = join(directory, "registration");
  await mkdir(registrationDirectory);
  const endpoint = "unix://" + join(registrationDirectory, "plugin.sock");
  const server = new grpc.Server();
  const notifications: boolean[] = [];
  server.addService(registration, {
    getInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(new Error("registration handshake failed")),
    notifyRegistrationStatus: (call: UnaryCall, callback: UnaryCallback) => {
      notifications.push(call.request.plugin_registered as boolean);
      callback(null, {});
    },
  });
  const manager = new DRANodePluginManager({} as KubernetesApiClient, registrationDirectory, join(directory, "state.json"));
  const log = context.mock.method(console, "error", () => undefined);
  try {
    await new Promise<void>((resolve, reject) => server.bindAsync(endpoint, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    await manager.start();
    assert.deepEqual(notifications, [false]);
    assert.equal(log.mock.callCount(), 1);
  } finally {
    manager.close();
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA ignores registration sockets that advertise another plugin kind", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-ignored-"));
  const registrationDirectory = join(directory, "registration");
  await mkdir(registrationDirectory);
  const socketPath = join(registrationDirectory, "other.sock");
  const endpoint = "unix://" + socketPath;
  const server = new grpc.Server();
  let notifications = 0;
  server.addService(registration, {
    getInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { type: "OtherPlugin", name: "other.example.com", endpoint }),
    notifyRegistrationStatus: (_call: UnaryCall, callback: UnaryCallback) => { notifications++; callback(null, {}); },
  });
  const manager = new DRANodePluginManager({} as KubernetesApiClient, registrationDirectory, join(directory, "state.json"));
  const ignoredSockets = (manager as unknown as { ignoredSockets: Map<string, string> }).ignoredSockets;
  try {
    await new Promise<void>((resolve, reject) => server.bindAsync(endpoint, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    await manager.start();
    assert.equal(ignoredSockets.has(socketPath), true);
    await (manager as unknown as { scanDirectory(): Promise<void> }).scanDirectory();
    assert.equal(notifications, 0);
  } finally {
    manager.close();
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA rejects devices with missing node details and claims without prepared CDI data", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-device-errors-"));
  const api = new KubernetesApiClient("http://localhost", "token");
  context.mock.method(api, "get", async <T>(): Promise<T> => claim() as T);
  const manager = new DRANodePluginManager(api, join(directory, "registration"), join(directory, "state.json"));
  const invalidPlugin = { async call() {
    return { claims: { "claim-uid": { devices: [{ request_names: ["fast", 1], pool_name: "pool", device_name: "gpu-1", cdi_device_ids: [] }] } } };
  } };
  Object.assign(manager, { getPlugin: () => invalidPlugin });
  try {
    await manager.start();
    const container = { resources: { claims: [{ name: "gpu", request: "fast" }] } };
    assert.throws(() => manager.containerDevices(pod("pod-1"), container), /has not been prepared/);
    await assert.rejects(manager.preparePod(pod("pod-1")), /invalid device data/);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA plugin manager closes when its external signal aborts", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-abort-"));
  const manager = new DRANodePluginManager({} as KubernetesApiClient, join(directory, "registration"), join(directory, "state.json"));
  const controller = new AbortController();
  try {
    await manager.start(controller.signal);
    assert.equal((manager as unknown as { closed: boolean }).closed, false);
    controller.abort();
    assert.equal((manager as unknown as { closed: boolean }).closed, true);
    await manager.start(controller.signal);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA resolves generated claims owned by a PodGroup and skips driver operations when requested", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-group-"));
  const api = new KubernetesApiClient("http://localhost", "token");
  const group = { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
    metadata: { name: "workers", namespace: "team", uid: "group-uid" },
    spec: { resourceClaims: [{ name: "gpu", resourceClaimTemplateName: "template" }] } };
  const generated = { ...claim(), metadata: { ...claim().metadata,
    ownerReferences: [{ apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup", name: "workers", uid: "group-uid", controller: true }] },
    status: { reservedFor: [{ resource: "podgroups", uid: "group-uid" }], allocation: { devices: { results: [
      { driver: "gpu.example.com", pool: "pool", device: "gpu-1", skipNodeOperations: ["*"] },
    ] } } } };
  context.mock.method(api, "get", async <T>(path: string): Promise<T> => {
    if (path.endsWith("/podgroups/workers")) return group as T;
    assert.equal(path, "/apis/resource.k8s.io/v1/namespaces/team/resourceclaims/claim");
    return generated as T;
  });
  const manager = new DRANodePluginManager(api, join(directory, "registration"), join(directory, "state.json"));
  const workload: KubernetesObject = { ...pod("pod-1"),
    spec: { schedulingGroup: { podGroupName: "workers" }, resourceClaims: [{ name: "gpu", resourceClaimTemplateName: "template" }] },
    status: { resourceClaimStatuses: [{ name: "gpu", resourceClaimName: "claim" }] } };
  const container = { resources: { claims: [{ name: "gpu" }] } };
  try {
    await manager.start();
    await assert.rejects(manager.preparePod({ ...workload, status: {} }), /has not been resolved/);
    generated.metadata.ownerReferences[0]!.uid = "old-group";
    await assert.rejects(manager.preparePod(workload), /was not generated/);
    generated.metadata.ownerReferences[0]!.uid = "group-uid";
    await manager.preparePod(workload);
    assert.deepEqual(manager.dynamicResources(workload, container), [{ claim_name: "claim", claim_namespace: "team", claim_resources: [] }]);
    assert.deepEqual(manager.containerDevices(workload, container), []);
    await manager.unpreparePod("pod-1");
    assert.deepEqual(manager.dynamicResources(workload, container), []);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA retries incomplete preparation and retains cleanup state until the driver succeeds", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-retry-"));
  const statePath = join(directory, "state.json");
  const api = new KubernetesApiClient("http://localhost", "token");
  context.mock.method(api, "get", async <T>(): Promise<T> => claim() as T);
  const manager = new DRANodePluginManager(api, join(directory, "registration"), statePath);
  let prepareValid = false, cleanup: "unknown" | "missing" | "failure" | "success" = "unknown";
  const calls: string[] = [];
  const plugin = { async call(method: string) {
    calls.push(method);
    if (method === "NodePrepareResources") return { claims: { "claim-uid": { devices: prepareValid ? [
      { request_names: ["fast"], pool_name: "pool", device_name: "gpu-1", cdi_device_ids: ["gpu.example.com/device=1"] },
    ] : null } } };
    if (cleanup === "unknown") return { claims: { other: {} } };
    if (cleanup === "missing") return { claims: {} };
    if (cleanup === "failure") return { claims: { "claim-uid": { error: "driver unavailable" } } };
    return { claims: { "claim-uid": {} } };
  } };
  Object.assign(manager, { getPlugin: () => plugin });
  const state = async () => JSON.parse(await readFile(statePath, "utf8")) as {
    claims: Array<{ unpreparing: boolean; drivers: Array<{ attempted: boolean; prepared: boolean }> }>;
  };
  try {
    await manager.start();
    await assert.rejects(manager.preparePod(pod("pod-1")), /invalid device data|invalid devices/);
    assert.equal((await state()).claims[0]?.drivers[0]?.attempted, true);
    prepareValid = true;
    await manager.preparePod(pod("pod-1"));
    assert.equal((await state()).claims[0]?.drivers[0]?.prepared, true);
    for (const [failure, message] of [["unknown", /unknown claim/], ["missing", /skipped unpreparing/],
      ["failure", /driver unavailable/]] as const) {
      cleanup = failure;
      await assert.rejects(manager.unpreparePod("pod-1"), message);
      assert.equal((await state()).claims[0]?.unpreparing, false);
      assert.equal((await state()).claims[0]?.drivers[0]?.attempted, true);
    }
    cleanup = "success";
    await manager.unpreparePod("pod-1");
    assert.deepEqual((await state()).claims, []);
    assert.deepEqual(calls, ["NodePrepareResources", "NodePrepareResources", ...Array<string>(4).fill("NodeUnprepareResources")]);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});
