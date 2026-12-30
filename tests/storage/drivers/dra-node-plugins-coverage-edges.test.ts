import assert from "node:assert/strict";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DRANodePluginManager } from "../../../src/node/dra-node-plugins.js";
import { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";

type PreparedDevice = {
  requestNames: string[];
  cdiDeviceIds: string[];
  poolName?: string;
  deviceName?: string;
  shareId?: string;
};

type PreparedDriver = {
  skipPrepare: boolean;
  skipUnprepare: boolean;
  attempted: boolean;
  prepared: boolean;
  devices: PreparedDevice[];
};

type PreparedClaim = {
  namespace: string;
  name: string;
  uid: string;
  podUids: Set<string>;
  drivers: Map<string, PreparedDriver>;
  unpreparing: boolean;
};

type RegistrationCall = grpc.ServerUnaryCall<{ plugin_registered?: boolean }, object>;
type RegistrationReply = grpc.sendUnaryData<object>;

const partialPod = (value: object) => value as KubernetesObject;

type ManagerInternals = {
  preparedClaims: Map<string, PreparedClaim>;
  plugins: Map<string, Map<string, { call: (method: string, request: object, signal?: AbortSignal) => Promise<object> }>>;
  scanTask?: Promise<void>;
  health?: {
    close: () => void;
    get: (driver: string, pool: string, device: string, includeMessage: boolean) => { health: string };
  };
  loadState: () => Promise<void>;
};

const registration = protoLoader.loadSync(fileURLToPath(new URL("../../../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", import.meta.url)), {
  keepCase: true,
})["pluginregistration.Registration"] as grpc.ServiceDefinition;

async function registrationServer(
  directory: string,
  info: Record<string, unknown>,
  failSuccessfulNotification = false,
): Promise<{ server: grpc.Server; manager: DRANodePluginManager; statuses: boolean[] }> {
  const registrationDirectory = join(directory, "registration");
  await mkdir(registrationDirectory, { recursive: true });
  const endpoint = `unix://${join(registrationDirectory, "plugin.sock")}`;
  const server = new grpc.Server();
  const statuses: boolean[] = [];
  server.addService(registration, {
    getInfo: (_call: RegistrationCall, callback: RegistrationReply) => callback(null, info),
    notifyRegistrationStatus: (call: RegistrationCall, callback: RegistrationReply) => {
      const registered = call.request.plugin_registered === true;
      statuses.push(registered);
      if (registered && failSuccessfulNotification) callback(new Error("registration was declined"));
      else callback(null, {});
    },
  });
  await new Promise<void>((resolve, reject) => server.bindAsync(endpoint, grpc.ServerCredentials.createInsecure(), (error) => {
    if (error) reject(error);
    else resolve();
  }));
  return {
    server,
    manager: new DRANodePluginManager({} as KubernetesApiClient, registrationDirectory, join(directory, "state.json")),
    statuses,
  };
}

function manager(directory: string): DRANodePluginManager {
  return new DRANodePluginManager({} as KubernetesApiClient, join(directory, "registration"), join(directory, "state.json"));
}

function podWithClaims(uid = "pod-1"): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: uid, namespace: "team", uid },
    spec: { resourceClaims: [{ name: "gpu", resourceClaimName: "claim" }] },
  };
}

function preparedClaim(
  name: string,
  podUids: string[],
  devices: PreparedDevice[] = [],
): PreparedClaim {
  return {
    namespace: "team",
    name,
    uid: `${name}-uid`,
    podUids: new Set(podUids),
    drivers: new Map([["gpu.example.com", {
      skipPrepare: false,
      skipUnprepare: false,
      attempted: true,
      prepared: true,
      devices,
    }]]),
    unpreparing: false,
  };
}

test("DRA claim references handle unresolved, malformed, default namespace, and missing pod identity cases", (context) => {
  const instance = manager("/tmp/dra-reference-edges");
  context.after(() => instance.close());

  assert.deepEqual(instance.containerDevices(partialPod({ metadata: { namespace: "team" } }), {}), []);
  assert.deepEqual(instance.containerDevices(partialPod({
    metadata: { uid: "pod-1" },
    spec: { resourceClaims: [{}] },
  }), {}), []);
  assert.throws(() => instance.containerDevices(partialPod({
    metadata: { uid: "pod-1" },
    spec: { resourceClaims: [{ resourceClaimName: "claim" }] },
  }), {}), /missing its name/);
  assert.throws(() => instance.containerDevices(partialPod({
    metadata: { uid: "pod-1" },
    spec: { resourceClaims: [{ name: "gpu" }] },
  }), {}), /has not been resolved/);

  assert.deepEqual(instance.containerDevices(partialPod({
    metadata: { uid: "pod-1" },
    spec: { resourceClaims: [{ name: "gpu" }] },
    status: { resourceClaimStatuses: [{ name: "gpu", resourceClaimName: 42 }] },
  }), {}), []);
});

test("DRA dynamic resources and resource status filter claim and device shapes", (context) => {
  const instance = manager("/tmp/dra-resource-view-edges");
  context.after(() => instance.close());
  const internal = instance as unknown as ManagerInternals;
  const healthCalls: Array<[string, string, string, boolean]> = [];
  internal.health = {
    close: () => undefined,
    get: (driver, pool, device, includeMessage) => {
      healthCalls.push([driver, pool, device, includeMessage]);
      return { health: "Healthy" };
    },
  };
  internal.preparedClaims.set("team/claim", preparedClaim("claim", ["pod-1"], [
    { requestNames: ["fast"], cdiDeviceIds: ["shared-cdi"], poolName: "pool", deviceName: "gpu-1", shareId: "share" },
    { requestNames: ["fast"], cdiDeviceIds: ["shared-cdi"], poolName: "pool", deviceName: "gpu-2" },
    { requestNames: [], cdiDeviceIds: [], poolName: "pool", deviceName: "gpu-3" },
    { requestNames: [], cdiDeviceIds: ["no-pool"], deviceName: "gpu-4" },
    { requestNames: [], cdiDeviceIds: ["no-device"], poolName: "pool" },
  ]));
  internal.preparedClaims.set("team/foreign", preparedClaim("foreign", ["another-pod"]));

  assert.deepEqual(instance.dynamicResources(partialPod({ metadata: { uid: "pod-1" } }), {}), []);
  assert.deepEqual(instance.dynamicResources(partialPod({ metadata: { uid: "pod-1", namespace: "team" } }), {
    resources: { claims: [{ name: 1 }, { name: "unknown" }] },
  }), []);
  assert.deepEqual(instance.dynamicResources(partialPod({
    metadata: { uid: "pod-1", namespace: "team" },
    spec: { resourceClaims: [{ name: "gpu" }] },
  }), { resources: { claims: [{ name: "gpu" }] } }), []);
  assert.deepEqual(instance.dynamicResources(partialPod({
    metadata: { uid: "pod-1", namespace: "team" },
    spec: { resourceClaims: [{ name: "gpu", resourceClaimName: "foreign" }] },
  }), { resources: { claims: [{ name: "gpu" }] } }), []);

  const pod = podWithClaims();
  const container = { name: "worker", resources: { claims: [{ name: "gpu", request: "fast/subrequest" }] } };
  assert.deepEqual(instance.dynamicResources(pod, container), [{
    claim_name: "claim",
    claim_namespace: "team",
    claim_resources: [
      { driver_name: "gpu.example.com", pool_name: "pool", device_name: "gpu-1", share_id: "share", cdi_devices: [{ name: "shared-cdi" }] },
      { driver_name: "gpu.example.com", pool_name: "pool", device_name: "gpu-2", cdi_devices: [{ name: "shared-cdi" }] },
      { driver_name: "gpu.example.com", pool_name: "pool", device_name: "gpu-3", cdi_devices: [] },
    ],
  }]);
  assert.deepEqual(instance.containerDevices(pod, container), [
    { name: "shared-cdi" },
    { name: "no-pool" },
    { name: "no-device" },
  ]);

  const status = instance.resourceStatus(pod, {
    resources: { claims: [{}, { name: "missing" }, { name: "gpu", request: "fast/subrequest" }] },
  }, true);
  assert.deepEqual(status, [{
    name: "claim:gpu/fast/subrequest",
    resources: [
      { resourceID: "gpu.example.com/pool/gpu-3", health: "Healthy" },
      { resourceID: "shared-cdi", health: "Healthy" },
    ],
  }]);
  assert.deepEqual(healthCalls, [
    ["gpu.example.com", "pool", "gpu-1", true],
    ["gpu.example.com", "pool", "gpu-3", true],
  ]);
  assert.deepEqual(instance.resourceStatus(pod, { resources: { claims: [{ name: "gpu" }] } }, false), [{
    name: "claim:gpu",
    resources: [
      { resourceID: "gpu.example.com/pool/gpu-3", health: "Healthy" },
      { resourceID: "shared-cdi", health: "Healthy" },
    ],
  }]);
});

test("DRA checkpoint loading retains optional device fields only when present", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-device-fields-"));
  const instance = manager(directory);
  context.after(async () => {
    instance.close();
    await rm(directory, { recursive: true, force: true });
  });
  await writeFile(join(directory, "state.json"), JSON.stringify({
    version: 1,
    claims: [{
      namespace: "team",
      name: "claim",
      uid: "claim-uid",
      podUids: ["pod-1"],
      drivers: [{
        name: "gpu.example.com",
        skipPrepare: true,
        skipUnprepare: false,
        attempted: false,
        prepared: false,
        devices: [
          { requestNames: ["fast"], cdiDeviceIds: ["id-only"] },
          { requestNames: [], cdiDeviceIds: [], poolName: "pool", deviceName: "gpu-1" },
          { requestNames: [], cdiDeviceIds: ["shared"], poolName: "pool", deviceName: "gpu-2", shareId: "share" },
        ],
      }],
    }],
  }));

  await (instance as unknown as ManagerInternals).loadState();
  assert.deepEqual(instance.dynamicResources(podWithClaims(), { resources: { claims: [{ name: "gpu" }] } }), [{
    claim_name: "claim",
    claim_namespace: "team",
    claim_resources: [
      { driver_name: "gpu.example.com", pool_name: "pool", device_name: "gpu-1", cdi_devices: [] },
      { driver_name: "gpu.example.com", pool_name: "pool", device_name: "gpu-2", share_id: "share", cdi_devices: [{ name: "shared" }] },
    ],
  }]);
});

test("DRA registration accepts the beta service and handles unavailable methods, aborted calls, and closed clients", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-beta-registration-"));
  const session = await registrationServer(directory, {
    type: "DRAPlugin",
    name: "beta.example.com",
    endpoint: `unix:${join(directory, "driver.sock")}`,
    supported_versions: ["v1beta1.DRAPlugin"],
  });
  context.after(async () => {
    session.manager.close();
    await new Promise<void>((resolve) => session.server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  });

  await session.manager.start();
  assert.deepEqual(session.statuses, [true]);
  await (session.manager as unknown as { scanDirectory: () => Promise<void> }).scanDirectory();
  const plugin = [...(session.manager as unknown as ManagerInternals).plugins.get("beta.example.com")!.values()][0]!;
  await assert.rejects(plugin.call("MissingMethod", {}), /does not implement MissingMethod/);
  const aborted = new AbortController();
  aborted.abort();
  await assert.rejects(plugin.call("NodePrepareResources", {}, aborted.signal), /call was aborted/);
  session.manager.close();
  await assert.rejects(plugin.call("NodePrepareResources", {}), /is unavailable/);
});

test("DRA registration reports invalid endpoints and driver metadata to the kubelet", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-invalid-registration-"));
  const log = context.mock.method(console, "error", () => undefined);
  const session = await registrationServer(directory, {
    type: "DRAPlugin",
    name: "gpu.example.com",
    endpoint: "unix://relative.sock",
    supported_versions: ["v1.DRAPlugin"],
  });
  context.after(async () => {
    session.manager.close();
    await new Promise<void>((resolve) => session.server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  });

  await session.manager.start();
  assert.deepEqual(session.statuses, [false]);
  assert.equal(log.mock.callCount(), 1);
  assert.equal((session.manager as unknown as ManagerInternals).plugins.size, 0);
});

test("DRA registration rejects missing driver names and unsupported service versions", async (context) => {
  const cases: Array<{ directory: string; info: Record<string, unknown> }> = [
    {
      directory: await mkdtemp(join(tmpdir(), "kubernetes-dra-missing-driver-")),
      info: { type: "DRAPlugin", endpoint: "unix:///tmp/driver.sock", supported_versions: ["v1.DRAPlugin"] },
    },
    {
      directory: await mkdtemp(join(tmpdir(), "kubernetes-dra-unsupported-version-")),
      info: { type: "DRAPlugin", name: "gpu.example.com", endpoint: "unix:///tmp/driver.sock", supported_versions: ["v9.DRAPlugin"] },
    },
  ];
  const log = context.mock.method(console, "error", () => undefined);
  for (const [index, entry] of cases.entries()) {
    const session = await registrationServer(entry.directory, entry.info);
    try {
      await session.manager.start();
      assert.deepEqual(session.statuses, [false]);
      assert.equal((session.manager as unknown as ManagerInternals).plugins.size, 0);
    } finally {
      session.manager.close();
      await new Promise<void>((resolve) => session.server.tryShutdown(() => resolve()));
      await rm(entry.directory, { recursive: true, force: true });
    }
    assert.equal(log.mock.callCount(), index + 1);
  }
});

test("DRA replaces an earlier plugin registration for the same endpoint", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-replace-registration-"));
  const info = {
    type: "DRAPlugin",
    name: "gpu.example.com",
    endpoint: `unix://${join(directory, "driver.sock")}`,
    supported_versions: ["v1.DRAPlugin"],
  };
  const session = await registrationServer(directory, info);
  const secondServer = new grpc.Server();
  context.after(async () => {
    session.manager.close();
    await new Promise<void>((resolve) => secondServer.tryShutdown(() => resolve()));
    await new Promise<void>((resolve) => session.server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  });

  await session.manager.start();
  const registrationDirectory = join(directory, "registration");
  const secondSocket = `unix://${join(registrationDirectory, "second-plugin.sock")}`;
  const secondStatuses: boolean[] = [];
  secondServer.addService(registration, {
    getInfo: (_call: RegistrationCall, callback: RegistrationReply) => callback(null, info),
    notifyRegistrationStatus: (call: RegistrationCall, callback: RegistrationReply) => {
      secondStatuses.push(call.request.plugin_registered === true);
      callback(null, {});
    },
  });
  await new Promise<void>((resolve, reject) => secondServer.bindAsync(secondSocket, grpc.ServerCredentials.createInsecure(), (error) => {
    if (error) reject(error);
    else resolve();
  }));
  await (session.manager as unknown as { scanDirectory: () => Promise<void> }).scanDirectory();
  const pendingScan = (session.manager as unknown as ManagerInternals).scanTask;
  if (pendingScan !== undefined) await pendingScan;

  assert.ok(secondStatuses.length >= 1);
  assert.ok(secondStatuses.every(Boolean));
  assert.equal((session.manager as unknown as ManagerInternals).plugins.get("gpu.example.com")?.size, 1);
});

test("DRA closes a plugin whose registration notification fails", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-notification-failure-"));
  const log = context.mock.method(console, "error", () => undefined);
  const session = await registrationServer(directory, {
    type: "DRAPlugin",
    name: "gpu.example.com",
    endpoint: `unix://${join(directory, "driver.sock")}`,
    supported_versions: ["v1.DRAPlugin"],
  }, true);
  context.after(async () => {
    session.manager.close();
    await new Promise<void>((resolve) => session.server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  });

  await session.manager.start();
  assert.deepEqual(session.statuses, [true, false]);
  assert.equal(log.mock.callCount(), 1);
  assert.equal((session.manager as unknown as ManagerInternals).plugins.size, 0);
});
