import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { EphemeralVolumeController } from "../../../src/cluster/ephemeral-volume-controller.js";
import { GarbageCollectorController } from "../../../src/cluster/garbage-collector.js";
import { PersistentVolumeController } from "../../../src/cluster/persistent-volume-controller.js";
import { VolumeProtectionController } from "../../../src/cluster/volume-protection-controller.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { ephemeralClaimIsForPod, ephemeralClaimName, podVolumeClaimName } from "../../../src/storage/ephemeral-volume.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";

test("ephemeral claim names follow Pod and volume identity", () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" } };
  assert.equal(ephemeralClaimName(pod, "scratch"), "app-scratch");
  assert.equal(ephemeralClaimName({ ...pod, metadata: { ...pod.metadata, name: "" } }, "scratch"), undefined);
  assert.equal(podVolumeClaimName(pod, { name: "scratch", ephemeral: {} }), "app-scratch");
  assert.equal(podVolumeClaimName(pod, { name: "data", persistentVolumeClaim: { claimName: "existing" } }), "existing");
  assert.equal(podVolumeClaimName(pod, { name: "plain" }), undefined);
  assert.equal(ephemeralClaimIsForPod({ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
    namespace: "ns", ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "app", controller: true, uid: "pod-uid" }],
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
    invalidAt("spec.volumes[0].ephemeral.volumeClaimTemplate.spec.resources[storage]"));
  const deployments = registry.getByPlural("deployments", "apps", "v1")!;
  assert.throws(() => normalizeObject({ metadata: { name: "app" }, spec: {
    selector: { matchLabels: { app: "app" } }, template: { metadata: { labels: { app: "app" } }, spec },
  } }, deployments, "ns"), invalidAt("spec.template.spec.volumes[0].ephemeral.volumeClaimTemplate.metadata.name"));
});

test("ephemeral reconciliation creates annotated claims and reports ownership collisions once", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const events = registry.getByPlural("events")!;
  const internal = new EphemeralVolumeController(store, registry) as unknown as {
    reconcile(pods: ResourceDefinition, claims: ResourceDefinition, namespace?: string): Promise<void>;
  };
  const pod = (name: string, uid: string, volumes: unknown[], extra: KubernetesObject["metadata"] = {}) => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid, ...extra }, spec: { volumes },
  });
  const volume = (name: string, metadata: Record<string, unknown> = {}) => ({ name, ephemeral: { volumeClaimTemplate: {
    metadata, spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } },
  } } });
  try {
    await store.create(pods, pod("created", "created-uid", [volume("scratch", {
      labels: { purpose: "scratch" }, annotations: { owner: "runtime" },
    })]));
    await store.create(pods, pod("owned", "owned-uid", [volume("scratch")]));
    await store.create(pods, pod("collision", "collision-uid", [volume("scratch")]));
    await store.create(pods, pod("missing-uid", "", [volume("scratch")]));
    await store.create(pods, pod("terminating", "terminating-uid", [volume("scratch")], {
      deletionTimestamp: "2025-01-01T00:00:00Z",
    }));
    await store.create(pods, pod("ordinary", "ordinary-uid", [{ name: "data" }, { name: "incomplete", ephemeral: {} },
      { ephemeral: { volumeClaimTemplate: { spec: {} } } }]));
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "owned-scratch", namespace: "ns", ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "owned", uid: "owned-uid", controller: true }],
    }, spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "collision-scratch", namespace: "ns", ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "other", uid: "other-pod", controller: true }],
    }, spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });

    await internal.reconcile(pods, claims, "ns");
    const created = await store.get(claims, "ns", "created-scratch");
    assert.equal(created?.metadata.labels?.purpose, "scratch");
    assert.equal(created?.metadata.annotations?.owner, "runtime");
    assert.ok(created?.metadata.finalizers?.includes("kubernetes.io/pvc-protection"));
    assert.equal(await store.get(claims, "ns", "missing-uid-scratch"), undefined);
    let warningEvents = (await store.list(events, "ns")).items.filter((event) => event.reason === "FailedBinding");
    assert.equal(warningEvents.length, 1);
    await internal.reconcile(pods, claims, "ns");
    warningEvents = (await store.list(events, "ns")).items.filter((event) => event.reason === "FailedBinding");
    assert.equal(warningEvents.length, 1);
  } finally {
    await store.close();
  }
});

test("ephemeral reconciliation tolerates claim races and reports unexpected create errors", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const events = registry.getByPlural("events")!;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "race", namespace: "ns", uid: "race-uid" },
    spec: { volumes: [{ name: "scratch", ephemeral: { volumeClaimTemplate: {
      spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } },
    } } }] } };
  const makeStore = (createClaim: () => Promise<unknown>, createEvent: () => Promise<unknown> = async () => undefined) => ({
    async list(resource: ResourceDefinition) { return { revision: "1", items: resource === pods ? [pod] : [] }; },
    async get() { return undefined; },
    async create(resource: ResourceDefinition) {
      if (resource === claims) return createClaim();
      if (resource === events) return createEvent();
      throw new Error("unexpected resource");
    },
  }) as unknown as ObjectStore;
  const reconcile = (store: ObjectStore) => (new EphemeralVolumeController(store, registry) as unknown as {
    reconcile(pods: ResourceDefinition, claims: ResourceDefinition, namespace?: string): Promise<void>;
  }).reconcile(pods, claims, "ns");

  await assert.doesNotReject(reconcile(makeStore(async () => { throw new ApiError("AlreadyExists", "claim raced"); })));
  const logged: unknown[][] = [];
  await assert.rejects(reconcile(makeStore(async () => { throw new Error("claim storage failed"); })), /claim storage failed/);
  const noEventRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  const noEventController = new EphemeralVolumeController(makeStore(async () => undefined), noEventRegistry) as unknown as {
    warn(pod: KubernetesObject, volumeName: string, message: string): Promise<void>;
  };
  await noEventController.warn(pod, "scratch", "no events API");
  const missingIdentity = { ...pod, metadata: { name: "race", namespace: "ns" } };
  const missingIdentityController = new EphemeralVolumeController(makeStore(async () => undefined), registry) as unknown as {
    warn(pod: KubernetesObject, volumeName: string, message: string): Promise<void>;
  };
  await missingIdentityController.warn(missingIdentity, "scratch", "missing identity");
  const failingEventController = new EphemeralVolumeController(makeStore(async () => undefined,
    async () => { throw new Error("event storage failed"); }), registry) as unknown as {
    warn(pod: KubernetesObject, volumeName: string, message: string): Promise<void>;
  };
  const originalError = console.error;
  console.error = (...args: unknown[]) => { logged.push(args); };
  try {
    await failingEventController.warn(pod, "scratch", "event failure");
  } finally {
    console.error = originalError;
  }
  assert.equal(logged.length, 1);

  const duplicateEventController = new EphemeralVolumeController(makeStore(async () => undefined,
    async () => { throw new ApiError("AlreadyExists", "event raced"); }), registry) as unknown as {
    warn(pod: KubernetesObject, volumeName: string, message: string): Promise<void>;
  };
  let duplicateEventLogs = 0;
  console.error = () => { duplicateEventLogs++; };
  try {
    await duplicateEventController.warn(pod, "scratch", "concurrent warning");
  } finally {
    console.error = originalError;
  }
  assert.equal(duplicateEventLogs, 0);
});

test("ephemeral controller exits without required APIs and drains empty initial watches", async () => {
  const noApiStore = new MemoryObjectStore();
  await new EphemeralVolumeController(noApiStore, new ResourceRegistry([])).run(new AbortController().signal);
  await noApiStore.close();

  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const stop = new AbortController();
  const pods = registry.getByPlural("pods")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "initial", namespace: "ns", uid: "initial-uid" },
    spec: { volumes: [{ name: "scratch", ephemeral: { volumeClaimTemplate: {
      spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } },
    } } }] } });
  const running = new EphemeralVolumeController(store, registry).run(stop.signal);
  try {
    await new Promise((resolve) => setTimeout(resolve, 20));
    stop.abort();
    await running;
    assert.ok(await store.get(claims, "ns", "initial-scratch"));
  } finally {
    stop.abort();
    await store.close();
  }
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
