import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { EphemeralVolumeController } from "../src/cluster/ephemeral-volume-controller.js";
import { GarbageCollectorController } from "../src/cluster/garbage-collector.js";
import { PersistentVolumeController } from "../src/cluster/persistent-volume-controller.js";
import { VolumeProtectionController } from "../src/cluster/volume-protection-controller.js";
import type { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../src/node/pod-volume-manager.js";
import { DefaultScheduler } from "../src/scheduler/default-scheduler.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { ephemeralClaimIsForPod, ephemeralClaimName, podVolumeClaimName } from "../src/storage/ephemeral-volume.js";

test("ephemeral claim names follow Pod and volume identity", () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" } };
  assert.equal(ephemeralClaimName(pod, "scratch"), "app-scratch");
  assert.equal(ephemeralClaimName({ ...pod, metadata: { ...pod.metadata, name: "" } }, "scratch"), undefined);
  assert.equal(podVolumeClaimName(pod, { name: "scratch", ephemeral: {} }), "app-scratch");
  assert.equal(podVolumeClaimName(pod, { name: "data", persistentVolumeClaim: { claimName: "existing" } }), "existing");
  assert.equal(podVolumeClaimName(pod, { name: "plain" }), undefined);
  assert.equal(ephemeralClaimIsForPod({ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
    namespace: "ns", ownerReferences: [{ controller: true, uid: "pod-uid" }],
  } }, pod), true);
});

test("ephemeral volume templates validate claim fields in Pod and Deployment specs", () => {
  const registry = new ResourceRegistry();
  const spec = { containers: [{ name: "app", image: "app" }], volumes: [
    { name: "scratch", ephemeral: { volumeClaimTemplate: { metadata: { name: "fixed" },
      spec: { accessModes: ["ReadWriteOncePod", "ReadWriteOnce"], resources: { requests: { storage: "0" } } } } } },
  ] };
  const invalidAt = (field: string) => (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === field) === true;
  const pods = registry.getByPlural("pods", "", "v1")!;
  assert.throws(() => normalizeObject({ metadata: { name: "app" }, spec }, pods, "ns"),
    invalidAt("spec.volumes[0].ephemeral.volumeClaimTemplate.spec.resources.requests.storage"));
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  assert.throws(() => normalizeObject({ metadata: { name: "app" }, spec: {
    selector: { matchLabels: { app: "app" } }, template: { metadata: { labels: { app: "app" } }, spec },
  } }, deployments, "ns"), invalidAt("spec.template.spec.volumes[0].ephemeral.volumeClaimTemplate.metadata.name"));
});

test("generic ephemeral volumes create owned claims, bind, mount and collect", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "ephemeral-volume-"));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const stop = new AbortController();
  const { controllerStore: store, registry } = server;
  const update = (resource: Parameters<typeof server.updateObjectFromGarbageCollector>[0], object: KubernetesObject) =>
    server.updateObjectFromGarbageCollector(resource, object);
  const tasks = [
    new EphemeralVolumeController(store, registry).run(stop.signal),
    new VolumeProtectionController(store, registry, update).run(stop.signal),
    new PersistentVolumeController(store, registry).run(stop.signal),
    new DefaultScheduler(store, registry).run(stop.signal),
    new GarbageCollectorController(store, registry, update,
      (resource, object, policy) => server.deleteObjectFromGarbageCollector(resource, object, policy)).run(stop.signal),
  ];
  const request = async (path: string, method: string, body: unknown, status: number) => {
    const response = await fetch(base + path, { method, headers: { authorization: "Bearer test",
      "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
      body: JSON.stringify(body) });
    const value = await response.json();
    assert.equal(response.status, status, JSON.stringify(value));
  };
  const waitFor = async (check: () => Promise<boolean>) => {
    const deadline = Date.now() + 8_000;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail("ephemeral volume did not reconcile");
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  };
  const pods = registry.getByPlural("pods", "", "v1")!;
  const claims = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
  const pod = (name: string) => ({ apiVersion: "v1", kind: "Pod", metadata: { name }, spec: {
    automountServiceAccountToken: false, containers: [{ name: "app", image: "app" }], volumes: [{ name: "scratch", ephemeral: {
      volumeClaimTemplate: { metadata: { labels: { purpose: "scratch" } },
        spec: { storageClassName: "", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } },
    } }],
  } });
  try {
    await request("/api/v1/namespaces", "POST", { apiVersion: "v1", kind: "Namespace", metadata: { name: "ns" } }, 201);
    await request("/api/v1/nodes", "POST", { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } }, 201);
    await request("/api/v1/nodes/worker/status", "PATCH", { status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" },
      conditions: [{ type: "Ready", status: "True" }] } }, 200);
    await request("/api/v1/persistentvolumes", "POST", { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "local" },
      spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], storageClassName: "", hostPath: { path: directory } } }, 201);
    await request("/api/v1/namespaces/ns/pods", "POST", pod("app"), 201);
    await waitFor(async () => (await store.get(pods, "ns", "app"))?.spec?.nodeName === "worker" &&
      (await store.get(claims, "ns", "app-scratch"))?.status?.phase === "Bound");
    const running = (await store.get(pods, "ns", "app"))!;
    const claim = (await store.get(claims, "ns", "app-scratch"))!;
    assert.equal(claim.metadata.ownerReferences?.[0]?.uid, running.metadata.uid);
    assert.equal(claim.metadata.labels?.purpose, "scratch");
    assert.ok(claim.metadata.finalizers?.includes("kubernetes.io/pvc-protection"));
    const api = { get: async (path: string) => {
      const parts = path.split("/");
      const resource = parts.at(-2) === "persistentvolumes" ? registry.getByPlural("persistentvolumes", "", "v1")! : claims;
      const object = await store.get(resource, resource.namespaced ? "ns" : undefined, parts.at(-1)!);
      if (object === undefined) throw new Error("object not found");
      return object;
    } };
    const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, join(directory, "pods"),
      {} as CsiNodePluginManager, "worker");
    const prepared = await manager.prepare(running);
    assert.equal(prepared.volumes.get("scratch")?.path, directory);
    const unrelated = { ...claim, metadata: { ...claim.metadata, ownerReferences: [] } };
    const wrongApi = { get: async (path: string) => path.includes("persistentvolumeclaims") ? unrelated : api.get(path) };
    const wrong = new PodVolumeManager(wrongApi as unknown as KubernetesApiClient, join(directory, "other"),
      {} as CsiNodePluginManager, "worker");
    await assert.rejects(wrong.prepare(running), /not controlled by this Pod/);
    await request("/api/v1/namespaces/ns/pods/app", "DELETE", { gracePeriodSeconds: 0 }, 200);
    await waitFor(async () => (await store.get(claims, "ns", "app-scratch")) === undefined);
    await request("/api/v1/persistentvolumes", "POST", { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "collision-pv" },
      spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], storageClassName: "", hostPath: { path: directory } } }, 201);
    await request("/api/v1/namespaces/ns/persistentvolumeclaims", "POST", { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "collision-scratch" }, spec: { storageClassName: "", volumeName: "collision-pv",
        accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } }, 201);
    await waitFor(async () => (await store.get(claims, "ns", "collision-scratch"))?.status?.phase === "Bound");
    await request("/api/v1/namespaces/ns/pods", "POST", pod("collision"), 201);
    const events = registry.getByPlural("events", "", "v1")!;
    await waitFor(async () => (await store.list(events, "ns")).items.some((event) =>
      event.reason === "FailedBinding" && (event.involvedObject as { name?: string })?.name === "collision"));
    assert.equal((await store.get(pods, "ns", "collision"))?.spec?.nodeName, undefined);
  } finally {
    stop.abort();
    await Promise.all(tasks);
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});
