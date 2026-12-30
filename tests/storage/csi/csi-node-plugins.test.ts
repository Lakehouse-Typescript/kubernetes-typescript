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
import { CsiNodeDriver, CsiNodePluginManager, type CsiDriverInfo } from "../../../src/node/csi-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";

type UnaryCall = grpc.ServerUnaryCall<{ plugin_registered?: boolean }, object>;
type UnaryCallback = grpc.sendUnaryData<object>;

function definition(path: string, service: string): grpc.ServiceDefinition {
  return protoLoader.loadSync(fileURLToPath(new URL(path, import.meta.url)), { keepCase: true })[service] as grpc.ServiceDefinition;
}

async function waitFor(check: () => boolean): Promise<void> {
  const deadline = Date.now() + 15_000;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error("CSI plugin update timed out");
    await delay(30);
  }
}

interface MockCsiPluginOptions {
  registration?: Record<string, unknown>;
  registrationDirectory?: string;
  socketName?: string;
  pluginName?: string;
  nodeId?: string;
  maxVolumesPerNode?: unknown;
  topology?: Record<string, string>;
}

async function mockCsiPlugin(directory: string, options: MockCsiPluginOptions = {}) {
  const server = new grpc.Server();
  const registrationPath = join(options.registrationDirectory ?? join(directory, "registration"), options.socketName ?? "driver.sock");
  const endpoint = `unix://${join(directory, "csi.sock")}`;
  const notifications: boolean[] = [];
  let infoCalls = 0;
  server.addService(definition("../../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", "pluginregistration.Registration"), {
    getInfo: (_call: UnaryCall, callback: UnaryCallback) => {
      infoCalls += 1;
      callback(null, {
        type: "CSIPlugin", name: "storage.example.com", endpoint, supported_versions: ["1.0.0"],
        ...options.registration,
      });
    },
    notifyRegistrationStatus: (call: UnaryCall, callback: UnaryCallback) => {
      notifications.push(call.request.plugin_registered as boolean);
      callback(null, {});
    },
  });
  server.addService(definition("../../../upstream/v1.37/csi/csi.proto", "csi.v1.Identity"), {
    getPluginInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { name: options.pluginName ?? "storage.example.com", vendor_version: "1.0" }),
  });
  server.addService(definition("../../../upstream/v1.37/csi/csi.proto", "csi.v1.Node"), {
    nodeGetInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, {
      node_id: options.nodeId ?? "node-id",
      max_volumes_per_node: options.maxVolumesPerNode === undefined ? "12" : options.maxVolumesPerNode,
      accessible_topology: { segments: options.topology ?? { "topology.example.com/zone": "zone-a" } },
    }),
    nodeGetCapabilities: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { capabilities: [{ rpc: { type: "STAGE_UNSTAGE_VOLUME" } }] }),
  });
  for (const socket of [endpoint, `unix://${registrationPath}`]) {
    await new Promise<void>((resolve, reject) => server.bindAsync(socket, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
  }
  return { server, registrationPath, endpoint, notifications, getInfoCalls: () => infoCalls };
}

test("CSI registration updates the node and CSINode, retries conflicts and removes the driver", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-"));
  const registrationDirectory = join(directory, "registration");
  const registrationPath = join(registrationDirectory, "driver.sock");
  const endpoint = "unix://" + join(directory, "csi.sock");
  await mkdir(registrationDirectory);
  const server = new grpc.Server();
  const notifications: boolean[] = [];
  server.addService(definition("../../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", "pluginregistration.Registration"), {
    getInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { type: "CSIPlugin", name: "storage.example.com", endpoint, supported_versions: ["1.0.0"] }),
    notifyRegistrationStatus: (call: UnaryCall, callback: UnaryCallback) => { notifications.push(call.request.plugin_registered as boolean); callback(null, {}); },
  });
  server.addService(definition("../../../upstream/v1.37/csi/csi.proto", "csi.v1.Identity"), {
    getPluginInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { name: "storage.example.com", vendor_version: "1.0" }),
  });
  server.addService(definition("../../../upstream/v1.37/csi/csi.proto", "csi.v1.Node"), {
    nodeGetInfo: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { node_id: "node-id", max_volumes_per_node: "12",
      accessible_topology: { segments: { "topology.example.com/zone": "zone-a" } } }),
    nodeGetCapabilities: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { capabilities: [{ rpc: { type: "STAGE_UNSTAGE_VOLUME" } }] }),
  });
  let csiNode: KubernetesObject | undefined;
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node", resourceVersion: "1", labels: { existing: "yes" } } };
  let creates = 0, topologyPatches = 0;
  const api = {
    get: async (path: string) => {
      if (path === "/api/v1/nodes/node") return node;
      if (path === "/apis/storage.k8s.io/v1/csinodes/node") {
        if (csiNode === undefined) throw new KubernetesApiError(404, "NotFound", "missing");
        return csiNode;
      }
      throw new Error("Unexpected path " + path);
    },
    create: async (_path: string, value: KubernetesObject) => {
      if (++creates === 1) throw new KubernetesApiError(409, "Conflict", "changed");
      csiNode = value;
      return value;
    },
    patch: async (path: string, patch: { metadata?: { labels?: Record<string, string> }; spec?: Record<string, unknown> }) => {
      if (path === "/api/v1/nodes/node") {
        if (++topologyPatches === 1) throw new KubernetesApiError(409, "Conflict", "changed");
        Object.assign(node.metadata, patch.metadata);
        return node;
      }
      if (csiNode === undefined) throw new Error("CSINode is missing");
      csiNode = { ...csiNode, spec: patch.spec };
      return csiNode;
    },
  } as unknown as KubernetesApiClient;
  const manager = new CsiNodePluginManager(api, "node", registrationDirectory);
  try {
    for (const socket of [endpoint, "unix://" + registrationPath]) {
      await new Promise<void>((resolve, reject) => server.bindAsync(socket, grpc.ServerCredentials.createInsecure(),
        (error) => error ? reject(error) : resolve()));
    }
    await manager.start();
    const driver = manager.getDriver("storage.example.com");
    assert.ok(driver);
    assert.equal(driver.info.nodeId, "node-id");
    assert.equal(driver.info.maxVolumesPerNode, 12);
    assert.equal(driver.supports("STAGE_UNSTAGE_VOLUME"), true);
    assert.deepEqual(node.metadata.labels, { existing: "yes", "topology.example.com/zone": "zone-a" });
    assert.deepEqual(csiNode?.spec?.drivers, [{ name: "storage.example.com", nodeID: "node-id",
      topologyKeys: ["topology.example.com/zone"], allocatable: { count: 12 } }]);
    assert.equal(creates, 2);
    assert.equal(topologyPatches, 2);
    assert.deepEqual(notifications, [true]);
    assert.equal((await driver.call<{ node_id: string }>("NodeGetInfo", {})).node_id, "node-id");
    const scan = (manager as unknown as { scan(signal?: AbortSignal): Promise<void> }).scan;
    await Promise.all([scan.call(manager), scan.call(manager)]);
    await unlink(registrationPath);
    await waitFor(() => manager.getDriver("storage.example.com") === undefined);
    await waitFor(() => JSON.stringify(csiNode?.spec?.drivers) === "[]");
    await assert.rejects(driver.call("NodeGetInfo", {}), /unavailable/);
  } finally {
    manager.close();
    server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI plugin manager closes when its external signal aborts", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-abort-"));
  const manager = new CsiNodePluginManager({} as KubernetesApiClient, "node", directory);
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

test("CSI scans log directory failures and keep scheduled retries contained", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-scan-error-"));
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const manager = new CsiNodePluginManager({} as KubernetesApiClient, "node", join(directory, "missing"));
  const internals = manager as unknown as {
    scan(signal?: AbortSignal): Promise<void>;
    scheduleScan(signal?: AbortSignal): void;
  };
  try {
    await internals.scan.call(manager);
    assert.equal(errors[0]?.[0], "CSI plugin registration scan failed");
    assert.match(String(errors[0]?.[1]), /ENOENT/);
    internals.scan = () => Promise.reject(new Error("unexpected scan failure"));
    internals.scheduleScan.call(manager);
    await waitFor(() => errors.length === 2);
    assert.match(String(errors[1]?.[1]), /unexpected scan failure/);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI registration rejects invalid plugin identities and endpoints", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const cases: Array<{ options: MockCsiPluginOptions; notified: boolean }> = [
    { options: { registration: { type: "Other" } }, notified: false },
    { options: { registration: { name: "" } }, notified: true },
    { options: { registration: { supported_versions: ["0.9.0"] } }, notified: true },
    { options: { registration: { supported_versions: "1.0.0" } }, notified: true },
    { options: { registration: { endpoint: "" } }, notified: true },
    { options: { registration: { endpoint: "unix://relative.sock" } }, notified: true },
    { options: { registration: { endpoint: "unix:" } }, notified: true },
    { options: { registration: { endpoint: "tcp://127.0.0.1:1234" } }, notified: true },
    { options: { pluginName: "different.example.com" }, notified: true },
    { options: { nodeId: "" }, notified: true },
    { options: { maxVolumesPerNode: "not-a-number" }, notified: true },
  ];
  for (const { options, notified } of cases) {
    const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-invalid-"));
    const registrationDirectory = join(directory, "registration");
    await mkdir(registrationDirectory);
    const plugin = await mockCsiPlugin(directory, options);
    const manager = new CsiNodePluginManager({} as KubernetesApiClient, "node", registrationDirectory);
    try {
      await manager.start();
      assert.equal(manager.getDriver("storage.example.com"), undefined);
      assert.deepEqual(plugin.notifications, notified ? [false] : []);
      assert.equal(plugin.getInfoCalls(), 1);
    } finally {
      manager.close();
      plugin.server.forceShutdown();
      await rm(directory, { recursive: true, force: true });
    }
  }
});

test("CSI registration updates an existing CSINode and handles empty or large capacity", async () => {
  const cases: Array<{ maximum: number | string; expectedCount: number | undefined; topology: Record<string, string>; endpoint: string }> = [
    { maximum: 0, expectedCount: undefined, topology: {}, endpoint: "bare" },
    { maximum: "9223372036854775807", expectedCount: 2_147_483_647, topology: { "topology.example.com/zone": "zone-b" }, endpoint: "unix" },
  ];
  for (const { maximum, expectedCount, topology, endpoint: endpointStyle } of cases) {
    const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-existing-"));
    const registrationDirectory = join(directory, "registration");
    await mkdir(registrationDirectory);
    const endpoint = join(directory, "csi.sock");
    const plugin = await mockCsiPlugin(directory, {
      maxVolumesPerNode: maximum,
      topology,
      registration: { endpoint: endpointStyle === "bare" ? endpoint : `unix:${endpoint}` },
    });
    const csiNode: KubernetesObject = {
      apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "node" },
      spec: { drivers: [{ name: "storage.example.com", nodeID: "old", topologyKeys: ["old"] }, { name: "other", nodeID: "other" }] },
    };
    const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node", labels: { existing: "yes" } } };
    let csiPatches = 0;
    let nodePatches = 0;
    const api = {
      get: async (path: string) => {
        if (path === "/apis/storage.k8s.io/v1/csinodes/node") return csiNode;
        if (path === "/api/v1/nodes/node") return node;
        throw new Error("Unexpected path " + path);
      },
      patch: async (path: string, patch: { metadata?: { labels?: Record<string, string> }; spec?: Record<string, unknown> }) => {
        if (path === "/apis/storage.k8s.io/v1/csinodes/node") {
          csiPatches += 1;
          csiNode.spec = patch.spec;
          return csiNode;
        }
        nodePatches += 1;
        Object.assign(node.metadata, patch.metadata);
        return node;
      },
    } as unknown as KubernetesApiClient;
    const manager = new CsiNodePluginManager(api, "node", registrationDirectory);
    try {
      await manager.start();
      await waitFor(() => manager.getDriver("storage.example.com") !== undefined);
      assert.equal(manager.getDriver("storage.example.com")?.info.maxVolumesPerNode, expectedCount);
      assert.deepEqual(csiNode.spec?.drivers, [
        { name: "other", nodeID: "other" },
        { name: "storage.example.com", nodeID: "node-id", topologyKeys: Object.keys(topology).sort(),
          ...(expectedCount === undefined ? {} : { allocatable: { count: expectedCount } }) },
      ]);
      assert.equal(csiPatches, 1);
      assert.equal(nodePatches, Object.keys(topology).length === 0 ? 0 : 1);
      assert.deepEqual(plugin.notifications, [true]);
    } finally {
      manager.close();
      plugin.server.forceShutdown();
      await rm(directory, { recursive: true, force: true });
    }
  }
});

test("CSI node driver handles unsupported methods, cancellation and repeated close", async () => {
  const info: CsiDriverInfo = {
    name: "storage.example.com", nodeId: "node-id", endpoint: "unix:///tmp/csi.sock", topology: {},
    capabilities: new Set(), registrationSocket: "/tmp/driver.sock",
  };
  const client = { closeCalls: 0, NodeGetInfo() {}, close() { this.closeCalls += 1; } };
  const driver = new CsiNodeDriver(info, client as never, 100);
  await assert.rejects(driver.call("MissingMethod", {}), /does not implement MissingMethod/);
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(driver.call("NodeGetInfo", {}, controller.signal), /call was aborted/);
  driver.close();
  driver.close();
  assert.equal(client.closeCalls, 1);
  await assert.rejects(driver.call("NodeGetInfo", {}), /unavailable/);

  let cancelled = false;
  const pendingClient = {
    NodeGetInfo: (_request: object, _metadata: grpc.Metadata, _options: grpc.CallOptions, _callback: (error?: Error, response?: object) => void) => ({
      cancel() { cancelled = true; },
    }),
    close() {},
  };
  const pendingDriver = new CsiNodeDriver(info, pendingClient as never, 100);
  const pendingController = new AbortController();
  const pending = pendingDriver.call("NodeGetInfo", {}, pendingController.signal);
  pendingController.abort();
  await assert.rejects(pending, /call was aborted/);
  assert.equal(cancelled, true);

  let abortedDuringRegistration = false;
  const racingSignal = {
    get aborted() { return abortedDuringRegistration; },
    addEventListener(_type: string, listener: EventListenerOrEventListenerObject) {
      abortedDuringRegistration = true;
      if (typeof listener === "function") listener(new Event("abort"));
      else listener.handleEvent(new Event("abort"));
    },
    removeEventListener() {},
  } as unknown as AbortSignal;
  const racing = new CsiNodeDriver(info, pendingClient as never, 100).call("NodeGetInfo", {}, racingSignal);
  await assert.rejects(racing, /call was aborted/);

  const nonError = "non-Error RPC failure";
  const nonErrorClient = {
    NodeGetInfo: () => { throw nonError; },
    close() {},
  };
  await assert.rejects(new CsiNodeDriver(info, nonErrorClient as never, 100).call("NodeGetInfo", {}), /non-Error RPC failure/);

  const throwingClient = {
    NodeGetInfo: () => { throw new Error("synchronous RPC failure"); },
    close() {},
  };
  await assert.rejects(new CsiNodeDriver(info, throwingClient as never, 100).call("NodeGetInfo", {}), /synchronous RPC failure/);

  const callbackClient = {
    NodeGetInfo: (_request: object, _metadata: grpc.Metadata, _options: grpc.CallOptions, callback: (error?: Error, response?: object) => void) => {
      callback(new Error("RPC failed"), undefined);
      callback(undefined, undefined);
      return { cancel() {} };
    },
    close() {},
  };
  await assert.rejects(new CsiNodeDriver(info, callbackClient as never, 100).call("NodeGetInfo", {}), /RPC failed/);

  const emptyClient = {
    NodeGetInfo: (_request: object, _metadata: grpc.Metadata, _options: grpc.CallOptions, callback: (error?: Error, response?: object) => void) => {
      callback(undefined, undefined);
      return { cancel() {} };
    },
    close() {},
  };
  assert.deepEqual(await new CsiNodeDriver(info, emptyClient as never, 100).call("NodeGetInfo", {}), {});
  assert.throws(() => new CsiNodePluginManager({} as KubernetesApiClient, "node", "/tmp/csi", 0), /positive integer/);
});

test("CSI plugin scan ignores hidden files and non-plugin sockets", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-scan-"));
  const registrationDirectory = join(directory, "registration");
  await mkdir(join(registrationDirectory, "nested"), { recursive: true });
  await writeFile(join(registrationDirectory, ".hidden"), "ignored");
  const plugin = await mockCsiPlugin(directory, { registration: { type: "Other" } });
  const manager = new CsiNodePluginManager({} as KubernetesApiClient, "node", registrationDirectory);
  try {
    await manager.start();
    assert.equal(manager.getDriver("storage.example.com"), undefined);
    assert.equal(plugin.getInfoCalls(), 1);
    await writeFile(join(registrationDirectory, "trigger"), "rescan");
    await delay(100);
    assert.equal(plugin.getInfoCalls(), 1);
  } finally {
    manager.close();
    plugin.server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI plugin manager replacement closes the older driver", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-replace-"));
  const registrationDirectory = join(directory, "registration");
  const secondDirectory = join(directory, "second");
  await mkdir(registrationDirectory);
  await mkdir(secondDirectory);
  const firstPlugin = await mockCsiPlugin(directory, { registrationDirectory, topology: {} });
  const csiNode: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "node" }, spec: { drivers: [] } };
  const api = {
    get: async () => csiNode,
    patch: async (_path: string, patch: { spec?: Record<string, unknown> }) => { csiNode.spec = patch.spec; return csiNode; },
  } as unknown as KubernetesApiClient;
  const manager = new CsiNodePluginManager(api, "node", registrationDirectory);
  let secondPlugin: Awaited<ReturnType<typeof mockCsiPlugin>> | undefined;
  try {
    await manager.start();
    const previous = manager.getDriver("storage.example.com");
    assert.equal(previous?.info.endpoint, firstPlugin.endpoint);
    secondPlugin = await mockCsiPlugin(secondDirectory, { registrationDirectory, socketName: "second.sock", topology: {} });
    await waitFor(() => manager.getDriver("storage.example.com")?.info.endpoint === secondPlugin?.endpoint);
    await assert.rejects(previous?.call("NodeGetInfo", {}), /unavailable/);
    assert.equal(secondPlugin.getInfoCalls(), 1);
  } finally {
    manager.close();
    firstPlugin.server.forceShutdown();
    secondPlugin?.server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI plugin manager handles an already-aborted startup signal", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-pre-aborted-"));
  const controller = new AbortController();
  controller.abort();
  const manager = new CsiNodePluginManager({} as KubernetesApiClient, "node", directory);
  try {
    await manager.start(controller.signal);
    assert.equal((manager as unknown as { closed: boolean }).closed, true);
  } finally {
    manager.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI registration stops if its signal aborts during CSINode update", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-aborted-update-"));
  const registrationDirectory = join(directory, "registration");
  await mkdir(registrationDirectory);
  const plugin = await mockCsiPlugin(directory, { topology: {} });
  const controller = new AbortController();
  const csiNode: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "node" }, spec: { drivers: [] } };
  const api = {
    get: async () => csiNode,
    patch: async (_path: string, patch: { spec?: Record<string, unknown> }) => {
      csiNode.spec = patch.spec;
      controller.abort();
      return csiNode;
    },
  } as unknown as KubernetesApiClient;
  const manager = new CsiNodePluginManager(api, "node", registrationDirectory);
  try {
    await manager.start(controller.signal);
    assert.equal(manager.getDriver("storage.example.com"), undefined);
    assert.equal((manager as unknown as { closed: boolean }).closed, true);
  } finally {
    manager.close();
    plugin.server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI registration retries CSINode conflicts and reports exhausted API updates", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const cases = ["create-failure", "driver-conflict", "driver-failure", "topology-conflict", "topology-failure"] as const;
  for (const failure of cases) {
    const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-api-error-"));
    const registrationDirectory = join(directory, "registration");
    await mkdir(registrationDirectory);
    const plugin = await mockCsiPlugin(directory);
    const csiNode: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "node" }, spec: { drivers: [] } };
    const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node" } };
    let creates = 0;
    let driverPatches = 0;
    let topologyPatches = 0;
    const api = {
      get: async (path: string) => {
        if (path === "/apis/storage.k8s.io/v1/csinodes/node") {
          if (failure === "create-failure") throw new KubernetesApiError(404, "NotFound", "missing");
          return csiNode;
        }
        if (path === "/api/v1/nodes/node") return node;
        throw new Error("Unexpected path " + path);
      },
      create: async () => {
        creates += 1;
        throw new Error("CSINode create failed");
      },
      patch: async (path: string, patch: { spec?: Record<string, unknown> }) => {
        if (path === "/apis/storage.k8s.io/v1/csinodes/node") {
          driverPatches += 1;
          if (failure === "driver-conflict") throw new KubernetesApiError(409, "Conflict", "changed");
          if (failure === "driver-failure") throw new Error("CSINode patch failed");
          csiNode.spec = patch.spec;
          return csiNode;
        }
        topologyPatches += 1;
        if (failure === "topology-failure") throw new Error("Node topology patch failed");
        throw new KubernetesApiError(409, "Conflict", "changed");
      },
    } as unknown as KubernetesApiClient;
    const manager = new CsiNodePluginManager(api, "node", registrationDirectory);
    try {
      await manager.start();
      assert.equal(manager.getDriver("storage.example.com"), undefined);
      assert.deepEqual(plugin.notifications, [false]);
      if (failure === "create-failure") assert.equal(creates, 1);
      if (failure === "driver-conflict") assert.equal(driverPatches, 5);
      if (failure === "driver-failure") assert.equal(driverPatches, 1);
      if (failure === "topology-conflict") {
        assert.equal(driverPatches, 1);
        assert.equal(topologyPatches, 5);
      }
      if (failure === "topology-failure") {
        assert.equal(driverPatches, 1);
        assert.equal(topologyPatches, 1);
      }
    } finally {
      manager.close();
      plugin.server.forceShutdown();
      await rm(directory, { recursive: true, force: true });
    }
  }
});

test("CSI socket removal tolerates missing CSINodes and reports cleanup failures", async (context) => {
  context.mock.method(console, "error", () => undefined);
  for (const removal of ["missing", "conflict", "get-failure", "patch-failure"] as const) {
    const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-remove-"));
    const registrationDirectory = join(directory, "registration");
    await mkdir(registrationDirectory);
    const plugin = await mockCsiPlugin(directory, { topology: {} });
    const csiNode: KubernetesObject = {
      apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "node" },
      spec: { drivers: [{ name: "storage.example.com", nodeID: "old" }] },
    };
    let removed = false;
    let csiReads = 0;
    let csiPatches = 0;
    const api = {
      get: async (path: string) => {
        if (path === "/apis/storage.k8s.io/v1/csinodes/node") {
          csiReads += 1;
          if (removed && removal === "missing") throw new KubernetesApiError(404, "NotFound", "deleted");
          if (removed && removal === "get-failure") throw new Error("CSINode read failed");
          return csiNode;
        }
        throw new Error("Unexpected path " + path);
      },
      patch: async (_path: string, patch: { spec?: Record<string, unknown> }) => {
        csiPatches += 1;
        if (removed && removal === "conflict" && csiPatches === 2) throw new KubernetesApiError(409, "Conflict", "changed");
        if (removed && removal === "patch-failure") throw new Error("CSINode cleanup failed");
        csiNode.spec = patch.spec;
        return csiNode;
      },
    } as unknown as KubernetesApiClient;
    const manager = new CsiNodePluginManager(api, "node", registrationDirectory);
    try {
      await manager.start();
      assert.ok(manager.getDriver("storage.example.com"));
      removed = true;
      await unlink(plugin.registrationPath);
      if (removal === "missing" || removal === "get-failure") {
        await waitFor(() => csiReads >= 2 && manager.getDriver("storage.example.com") === undefined);
      } else if (removal === "conflict") {
        await waitFor(() => csiPatches >= 3 && manager.getDriver("storage.example.com") === undefined);
      } else {
        await waitFor(() => csiPatches >= 2 && manager.getDriver("storage.example.com") === undefined);
      }
      if (removal === "missing") assert.equal(csiPatches, 1);
      if (removal === "conflict") assert.deepEqual(csiNode.spec?.drivers, []);
      if (removal === "get-failure" || removal === "patch-failure") assert.equal((csiNode.spec?.drivers as unknown[] | undefined)?.length, 1);
    } finally {
      manager.close();
      plugin.server.forceShutdown();
      await rm(directory, { recursive: true, force: true });
    }
  }
});
