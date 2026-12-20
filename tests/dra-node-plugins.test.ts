import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import type { KubernetesObject } from "../src/api/types.js";
import { DRANodePluginManager } from "../src/node/dra-node-plugins.js";
import { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";

function serviceDefinition(path: string, name: string): grpc.ServiceDefinition {
  return protoLoader.loadSync(fileURLToPath(new URL(path, import.meta.url)), { keepCase: true })[name] as grpc.ServiceDefinition;
}

const registration = serviceDefinition("../upstream/v1.37/kubelet-pluginregistration/v1/api.proto", "pluginregistration.Registration");
const dra = serviceDefinition("../upstream/v1.37/kubelet-dra/v1/api.proto", "k8s.io.kubelet.pkg.apis.dra.v1.DRAPlugin");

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
    getInfo: (_call, callback) => callback(null, { type: "DRAPlugin", name: "gpu.example.com", endpoint,
      supported_versions: ["v1.DRAPlugin"] }),
    notifyRegistrationStatus: (call, callback) => { registrations.push(call.request.plugin_registered as boolean); callback(null, {}); },
  });
  server.addService(dra, {
    nodePrepareResources: (call, callback) => {
      const request = call.request as { claims: Array<{ uid: string; name: string; namespace: string }> };
      assert.deepEqual(request.claims, [{ uid: "claim-uid", name: "claim", namespace: "team" }]);
      prepares++;
      callback(null, { claims: { "claim-uid": { devices: [
        { request_names: ["fast"], pool_name: "pool", device_name: "gpu-1", cdi_device_ids: ["gpu.example.com/device=1"], share_id: "share" },
      ] } } });
    },
    nodeUnprepareResources: (call, callback) => {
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
