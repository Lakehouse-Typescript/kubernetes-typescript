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
    const first = new DRANodePluginManager(api, registrationDirectory, statePath);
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
