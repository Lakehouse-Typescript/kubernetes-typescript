import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { parse } from "yaml";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { CsiControllerManager } from "../../src/cluster/csi-controller-manager.js";
import { SnapshotCommonController } from "../../src/cluster/snapshot-common-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

const group = "snapshot.storage.k8s.io";
const prefix = "snapshot.storage.kubernetes.io";
const driver = "example.csi.test";
const sourceProtection = prefix + "/pvc-as-source-protection";
const boundProtection = prefix + "/volumesnapshot-bound-protection";
const contentProtection = prefix + "/volumesnapshotcontent-bound-protection";

function registerSnapshots(registry: ResourceRegistry): void {
  for (const [plural, kind, scope] of [
    ["volumesnapshots", "VolumeSnapshot", "Namespaced"],
    ["volumesnapshotcontents", "VolumeSnapshotContent", "Cluster"],
    ["volumesnapshotclasses", "VolumeSnapshotClass", "Cluster"],
  ]) {
    registry.registerCustomResourceDefinition({
      apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: plural + "." + group },
      spec: { group, scope, names: { plural, kind }, versions: [{ name: "v1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } },
        subresources: { status: {} } }] },
    });
  }
}

function finalizingUpdate(store: MemoryObjectStore) {
  return async (resource: ResourceDefinition, object: KubernetesObject): Promise<void> => {
    const saved = await store.update(resource, object, object.metadata.resourceVersion);
    if (saved.metadata.deletionTimestamp !== undefined && (saved.metadata.finalizers?.length ?? 0) === 0) {
      await store.delete(resource, resource.namespaced ? saved.metadata.namespace : undefined,
        saved.metadata.name!, saved.metadata.resourceVersion);
    }
  };
}

async function eventually(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 8_000;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail("snapshot reconciliation did not finish");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

async function seedVolume(store: MemoryObjectStore, registry: ResourceRegistry): Promise<void> {
  await store.create(registry.getByPlural("persistentvolumeclaims")!, {
    apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "source", namespace: "ns", uid: "claim-uid" },
    spec: { volumeName: "pv" }, status: { phase: "Bound" },
  });
  await store.create(registry.getByPlural("persistentvolumes")!, {
    apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv", uid: "pv-uid" },
    spec: { claimRef: { name: "source", namespace: "ns", uid: "claim-uid" }, volumeMode: "Filesystem",
      csi: { driver, volumeHandle: "volume-id" } },
  });
}

function snapshot(name: string, uid: string, source: Record<string, unknown>): KubernetesObject {
  return { apiVersion: group + "/v1", kind: "VolumeSnapshot",
    metadata: { name, namespace: "ns", uid }, spec: { source } };
}

test("snapshot binding discovers late CRDs and drives CSI creation and deletion", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "snapshot-controller-"));
  const server = new grpc.Server(), stop = new AbortController();
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const errors: unknown[] = [], creates: Record<string, unknown>[] = [], deletes: Record<string, unknown>[] = [];
  const tasks: Promise<void>[] = [];
  try {
    const proto = fileURLToPath(new URL("../../upstream/v1.37/csi/csi.proto", import.meta.url));
    const definition = protoLoader.loadSync(proto, { keepCase: true, longs: String, enums: String,
      defaults: true, arrays: true, objects: true, oneofs: true });
    const services = grpc.loadPackageDefinition(definition) as unknown as {
      csi: { v1: { Controller: grpc.ServiceClientConstructor; Identity: grpc.ServiceClientConstructor } };
    };
    server.addService(services.csi.v1.Identity.service, {
      getPluginCapabilities: (_call: grpc.ServerUnaryCall<object, object>, cb: grpc.sendUnaryData<object>) =>
        cb(null, { capabilities: [] }),
    });
    server.addService(services.csi.v1.Controller.service, {
      controllerGetCapabilities: (_call: grpc.ServerUnaryCall<object, object>, cb: grpc.sendUnaryData<object>) =>
        cb(null, { capabilities: [{ rpc: { type: "CREATE_DELETE_SNAPSHOT" } }] }),
      createSnapshot: (call: grpc.ServerUnaryCall<Record<string, unknown>, object>, cb: grpc.sendUnaryData<object>) => {
        creates.push(call.request);
        cb(null, { snapshot: { snapshot_id: "snapshot-id", source_volume_id: "volume-id",
          ready_to_use: true, size_bytes: "1024", creation_time: { seconds: "1700000000", nanos: 0 } } });
      },
      deleteSnapshot: (call: grpc.ServerUnaryCall<Record<string, unknown>, object>, cb: grpc.sendUnaryData<object>) => {
        deletes.push(call.request); cb(null, {});
      },
    });
    const socket = "unix://" + join(directory, "csi.sock");
    await new Promise<void>((resolve, reject) => server.bindAsync(socket, grpc.ServerCredentials.createInsecure(),
      (error) => error === null ? resolve() : reject(error)));
    tasks.push(new SnapshotCommonController(store, registry, finalizingUpdate(store)).run(stop.signal));
    tasks.push(new CsiControllerManager(store, registry, { endpoints: { [driver]: socket }, retryIntervalMs: 50,
      requestTimeoutMs: 2_000, onError: (error) => errors.push(error) }).run(stop.signal));
    registerSnapshots(registry);
    const snapshots = registry.getByPlural("volumesnapshots", group)!;
    const contents = registry.getByPlural("volumesnapshotcontents", group)!;
    const classes = registry.getByPlural("volumesnapshotclasses", group)!;
    const claims = registry.getByPlural("persistentvolumeclaims")!;
    await seedVolume(store, registry);
    await store.create(classes, { apiVersion: group + "/v1", kind: "VolumeSnapshotClass",
      metadata: { name: "fast", annotations: { [prefix + "/is-default-class"]: "true" } },
      driver, deletionPolicy: "Delete" });
    await store.create(snapshots, snapshot("daily", "snapshot-uid", { persistentVolumeClaimName: "source" }));
    await eventually(async () => (await store.get(snapshots, "ns", "daily"))?.status?.readyToUse === true);
    const ready = (await store.get(snapshots, "ns", "daily"))!;
    assert.equal(ready.spec?.volumeSnapshotClassName, "fast");
    assert.equal(ready.status?.boundVolumeSnapshotContentName, "snapcontent-snapshot-uid");
    assert.equal(ready.status?.creationTime, "2023-11-14T22:13:20.000Z");
    assert.equal(ready.status?.restoreSize, "1024");
    assert.ok(ready.metadata.finalizers?.includes(boundProtection));
    const content = (await store.get(contents, undefined, "snapcontent-snapshot-uid"))!;
    assert.ok(content.metadata.finalizers?.includes(contentProtection));
    assert.equal((content.spec?.volumeSnapshotRef as Record<string, unknown>).uid, "snapshot-uid");
    await eventually(async () => !(await store.get(claims, "ns", "source"))?.metadata.finalizers?.includes(sourceProtection));
    assert.equal(creates.length, 1);
    assert.equal(creates[0]?.source_volume_id, "volume-id");
    await store.update(snapshots, { ...ready, metadata: { ...ready.metadata, deletionTimestamp: new Date().toISOString() } },
      ready.metadata.resourceVersion);
    await eventually(async () => (await store.get(snapshots, "ns", "daily")) === undefined &&
      (await store.get(contents, undefined, "snapcontent-snapshot-uid")) === undefined);
    assert.equal(deletes.length, 1);
    assert.equal(deletes[0]?.snapshot_id, "snapshot-id");
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await Promise.all(tasks);
    server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});

test("snapshot watch reports a startup failure and stops cleanly after abort", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  registerSnapshots(registry);
  const stop = new AbortController();
  const messages: unknown[][] = [];
  let failed = false;
  const originalWatch = store.watch.bind(store);
  context.mock.method(store, "watch", (...args: Parameters<typeof store.watch>) => {
    if (!failed) {
      failed = true;
      throw new Error("watch startup failed");
    }
    return originalWatch(...args);
  });
  context.mock.method(console, "error", (...args: unknown[]) => { messages.push(args); });
  const controller = new SnapshotCommonController(store, registry, finalizingUpdate(store));
  const running = controller.run(stop.signal);
  try {
    await eventually(async () => messages.length > 0);
    assert.equal(messages[0]?.[0], "snapshot reconciliation failed");
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});

test("snapshot watch closes when startup is aborted after listener registration", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  registerSnapshots(registry);
  const stop = new AbortController();
  const signal = stop.signal;
  const addEventListener = signal.addEventListener.bind(signal);
  Object.defineProperty(signal, "addEventListener", {
    configurable: true,
    value: (...args: Parameters<AbortSignal["addEventListener"]>) => {
      addEventListener(...args);
      stop.abort();
    },
  });
  try {
    await new SnapshotCommonController(store, registry, finalizingUpdate(store)).run(signal);
    assert.equal(signal.aborted, true);
  } finally {
    stop.abort();
    await store.close();
  }
});

test("snapshot controller waits for a complete group snapshot API set", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  registerSnapshots(registry);
  registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "volumegroupsnapshots.groupsnapshot.storage.k8s.io" },
    spec: { group: "groupsnapshot.storage.k8s.io", scope: "Namespaced",
      names: { plural: "volumegroupsnapshots", kind: "VolumeGroupSnapshot" },
      versions: [{ name: "v1beta2", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } }] },
  });
  try {
    await new SnapshotCommonController(store, registry, finalizingUpdate(store), true).reconcile();
  } finally { await store.close(); }
});

test("snapshot reconciliation tolerates driver status values it cannot normalize", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  registerSnapshots(registry);
  const snapshots = registry.getByPlural("volumesnapshots", group)!;
  const contents = registry.getByPlural("volumesnapshotcontents", group)!;
  try {
    await store.create(snapshots, { apiVersion: group + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "daily", namespace: "ns", uid: "snapshot-uid" },
      spec: { source: { volumeSnapshotContentName: "imported" } } });
    await store.create(contents, { apiVersion: group + "/v1", kind: "VolumeSnapshotContent",
      metadata: { name: "imported" }, spec: { driver, deletionPolicy: "Retain",
        source: { snapshotHandle: "snapshot-id" },
        volumeSnapshotRef: { name: "daily", namespace: "ns", uid: "snapshot-uid" } },
      status: { readyToUse: true, creationTime: "not-a-number", restoreSize: "1Gi", error: { message: "driver error" } } });
    const controller = new SnapshotCommonController(store, registry, finalizingUpdate(store));
    await controller.reconcile();
    let status = (await store.get(snapshots, "ns", "daily"))?.status;
    assert.equal(status?.creationTime, undefined);
    assert.equal(status?.restoreSize, undefined);
    assert.deepEqual(status?.error, { message: "driver error" });

    let content = (await store.get(contents, undefined, "imported"))!;
    content = await store.update(contents, { ...content, status: { readyToUse: true, creationTime: "0",
      restoreSize: 1024 } }, content.metadata.resourceVersion);
    await controller.reconcile();
    status = (await store.get(snapshots, "ns", "daily"))?.status;
    assert.equal(status?.creationTime, undefined);
    assert.equal(status?.restoreSize, "1024");
    assert.equal(status?.error, undefined);

    for (const creationTime of ["9".repeat(30), "9".repeat(400)]) {
      content = await store.update(contents, { ...content, status: { readyToUse: true, creationTime } },
        content.metadata.resourceVersion);
      await controller.reconcile();
      assert.equal((await store.get(snapshots, "ns", "daily"))?.status?.creationTime, undefined);
    }
  } finally { await store.close(); }
});

test("shared source protection and pre-provisioned retention respect snapshot identity", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  registerSnapshots(registry);
  const snapshots = registry.getByPlural("volumesnapshots", group)!;
  const contents = registry.getByPlural("volumesnapshotcontents", group)!;
  const classes = registry.getByPlural("volumesnapshotclasses", group)!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  await seedVolume(store, registry);
  await store.create(classes, { apiVersion: group + "/v1", kind: "VolumeSnapshotClass",
    metadata: { name: "retain" }, driver, deletionPolicy: "Retain",
    parameters: { "csi.storage.k8s.io/snapshotter-secret-name": "secret-${volumesnapshot.name}",
      "csi.storage.k8s.io/snapshotter-secret-namespace": "${volumesnapshot.namespace}" } });
  for (const name of ["one", "two"]) {
    const value = snapshot(name, name + "-uid", { persistentVolumeClaimName: "source" });
    value.spec!.volumeSnapshotClassName = "retain";
    await store.create(snapshots, value);
  }
  const controller = new SnapshotCommonController(store, registry, finalizingUpdate(store));
  await controller.reconcile();
  await controller.reconcile();
  assert.ok((await store.get(claims, "ns", "source"))?.metadata.finalizers?.includes(sourceProtection));
  const oneContent = (await store.get(contents, undefined, "snapcontent-one-uid"))!;
  assert.equal(oneContent.metadata.annotations?.[prefix + "/deletion-secret-name"], "secret-one");
  assert.equal(oneContent.metadata.annotations?.[prefix + "/deletion-secret-namespace"], "ns");
  await store.update(contents, { ...oneContent, status: { readyToUse: true } }, oneContent.metadata.resourceVersion);
  await controller.reconcile();
  await controller.reconcile();
  assert.ok((await store.get(claims, "ns", "source"))?.metadata.finalizers?.includes(sourceProtection));
  const twoContent = (await store.get(contents, undefined, "snapcontent-two-uid"))!;
  await store.update(contents, { ...twoContent, status: { readyToUse: true } }, twoContent.metadata.resourceVersion);
  await controller.reconcile();
  await controller.reconcile();
  assert.ok(!(await store.get(claims, "ns", "source"))?.metadata.finalizers?.includes(sourceProtection));
  await store.create(contents, { apiVersion: group + "/v1", kind: "VolumeSnapshotContent",
    metadata: { name: "static", uid: "content-uid" }, spec: { driver, deletionPolicy: "Retain",
      source: { snapshotHandle: "existing" }, volumeSnapshotRef: { name: "static", namespace: "ns" } },
    status: { readyToUse: true } });
  await store.create(snapshots, snapshot("static", "static-uid", { volumeSnapshotContentName: "static" }));
  await controller.reconcile();
  const bound = (await store.get(contents, undefined, "static"))!;
  assert.equal((bound.spec?.volumeSnapshotRef as Record<string, unknown>).uid, "static-uid");
  assert.equal((await store.get(snapshots, "ns", "static"))?.status?.readyToUse, true);
  const staticSnapshot = (await store.get(snapshots, "ns", "static"))!;
  await store.update(snapshots, { ...staticSnapshot, metadata: { ...staticSnapshot.metadata,
    deletionTimestamp: new Date().toISOString() } }, staticSnapshot.metadata.resourceVersion);
  await controller.reconcile();
  assert.equal(await store.get(snapshots, "ns", "static"), undefined);
  assert.ok(await store.get(contents, undefined, "static"));
  await store.create(snapshots, snapshot("other", "other-uid", { volumeSnapshotContentName: "static" }));
  await controller.reconcile();
  assert.equal((await store.get(snapshots, "ns", "other"))?.status?.readyToUse, false);
  const other = (await store.get(snapshots, "ns", "other"))!;
  await store.update(snapshots, { ...other, metadata: { ...other.metadata, deletionTimestamp: new Date().toISOString() } },
    other.metadata.resourceVersion);
  await controller.reconcile();
  assert.equal((await store.get(contents, undefined, "static"))?.metadata.deletionTimestamp, undefined);
});

test("only authorized cross-namespace restores delay snapshot deletion", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  registerSnapshots(registry);
  const grantGroup = "gateway.networking.k8s.io";
  registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "referencegrants." + grantGroup },
    spec: { group: grantGroup, scope: "Namespaced", names: { plural: "referencegrants", kind: "ReferenceGrant" },
      versions: [{ name: "v1beta1", served: true, storage: true,
        schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } }] },
  });
  const snapshots = registry.getByPlural("volumesnapshots", group)!;
  const contents = registry.getByPlural("volumesnapshotcontents", group)!;
  const grants = registry.getByPlural("referencegrants", grantGroup, "v1beta1")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  await store.create(contents, { apiVersion: group + "/v1", kind: "VolumeSnapshotContent",
    metadata: { name: "static", uid: "content-uid" }, spec: { driver, deletionPolicy: "Delete",
      source: { snapshotHandle: "existing" }, volumeSnapshotRef: { name: "daily", namespace: "ns" } },
    status: { readyToUse: true } });
  await store.create(snapshots, snapshot("daily", "snapshot-uid", { volumeSnapshotContentName: "static" }));
  await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "restore", namespace: "other", uid: "restore-uid" },
    spec: { dataSourceRef: { apiGroup: group, kind: "VolumeSnapshot", name: "daily", namespace: "ns" } },
    status: { phase: "Pending" } });
  await store.create(grants, { apiVersion: grantGroup + "/v1beta1", kind: "ReferenceGrant",
    metadata: { name: "allow", namespace: "ns" }, spec: {
      from: [{ group: "", kind: "PersistentVolumeClaim", namespace: "other" }],
      to: [{ group, kind: "VolumeSnapshot", name: "daily" }],
    } });
  const controller = new SnapshotCommonController(store, registry, finalizingUpdate(store));
  await controller.reconcile();
  const current = (await store.get(snapshots, "ns", "daily"))!;
  await store.update(snapshots, { ...current, metadata: { ...current.metadata, deletionTimestamp: new Date().toISOString() } },
    current.metadata.resourceVersion);
  await controller.reconcile();
  assert.equal((await store.get(contents, undefined, "static"))?.metadata.deletionTimestamp, undefined);
  await store.delete(grants, "ns", "allow");
  await controller.reconcile();
  assert.ok((await store.get(contents, undefined, "static"))?.metadata.deletionTimestamp);
});

test("snapshot reconciliation reports invalid bindings and keeps errors stable", async (context) => {
  interface Scenario {
    name: string;
    message: RegExp;
    source?: Record<string, unknown>;
    claimPhase?: string;
    claimDeleting?: boolean;
    volumeRefUid?: string;
    csi?: boolean;
    omitClass?: boolean;
    classDriver?: string;
    policy?: string;
    parameters?: Record<string, string>;
    staticSource?: Record<string, string>;
    staticRefUid?: string;
    staticDeleting?: boolean;
  }
  const scenarios: Scenario[] = [
    { name: "missing source", source: {}, message: /exactly one source/ },
    { name: "two sources", source: { persistentVolumeClaimName: "source", volumeSnapshotContentName: "static" }, message: /exactly one source/ },
    { name: "unbound claim", claimPhase: "Pending", message: /not bound to its PV/ },
    { name: "different claim UID", volumeRefUid: "different", message: /not bound to its PV/ },
    { name: "non CSI volume", csi: false, message: /must use CSI/ },
    { name: "missing class", omitClass: true, message: /unique VolumeSnapshotClass/ },
    { name: "wrong driver", classDriver: "other.csi.test", message: /unique VolumeSnapshotClass/ },
    { name: "invalid policy", policy: "Other", message: /driver or deletion policy is invalid/ },
    { name: "incomplete secret", parameters: { "csi.storage.k8s.io/snapshotter-secret-name": "secret" }, message: /incomplete/ },
    { name: "unknown secret token", parameters: { "csi.storage.k8s.io/snapshotter-secret-name": "${unknown}",
      "csi.storage.k8s.io/snapshotter-secret-namespace": "ns" }, message: /unknown token/ },
    { name: "invalid secret name", parameters: { "csi.storage.k8s.io/snapshotter-secret-name": "INVALID",
      "csi.storage.k8s.io/snapshotter-secret-namespace": "ns" }, message: /reference is invalid/ },
    { name: "invalid secret namespace", parameters: { "csi.storage.k8s.io/snapshotter-secret-name": "secret",
      "csi.storage.k8s.io/snapshotter-secret-namespace": "ns.other" }, message: /namespace is invalid/ },
    { name: "deleting claim", claimDeleting: true, message: /PVC is being deleted/ },
    { name: "missing content", source: { volumeSnapshotContentName: "static" }, message: /Content is missing/ },
    { name: "different snapshot UID", source: { volumeSnapshotContentName: "static" },
      staticSource: { snapshotHandle: "existing" }, staticRefUid: "different", message: /different snapshot or source/ },
    { name: "wrong content source", source: { volumeSnapshotContentName: "static" },
      staticSource: { volumeHandle: "volume" }, message: /different snapshot or source/ },
    { name: "deleting content", source: { volumeSnapshotContentName: "static" },
      staticSource: { snapshotHandle: "existing" }, staticDeleting: true, message: /Content is being deleted/ },
  ];
  for (const scenario of scenarios) await context.test(scenario.name, async () => {
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    registerSnapshots(registry);
    const snapshots = registry.getByPlural("volumesnapshots", group)!;
    const contents = registry.getByPlural("volumesnapshotcontents", group)!;
    const classes = registry.getByPlural("volumesnapshotclasses", group)!;
    const claims = registry.getByPlural("persistentvolumeclaims")!;
    const volumes = registry.getByPlural("persistentvolumes")!;
    try {
      await seedVolume(store, registry);
      const claim = (await store.get(claims, "ns", "source"))!;
      if (scenario.claimPhase !== undefined || scenario.claimDeleting) {
        await store.update(claims, { ...claim, status: { phase: scenario.claimPhase ?? "Bound" },
          metadata: { ...claim.metadata, ...(scenario.claimDeleting ? { deletionTimestamp: new Date().toISOString() } : {}) } });
      }
      const volume = (await store.get(volumes, undefined, "pv"))!;
      if (scenario.volumeRefUid !== undefined || scenario.csi === false) {
        await store.update(volumes, { ...volume, spec: { ...volume.spec,
          ...(scenario.volumeRefUid === undefined ? {} : { claimRef: { name: "source", namespace: "ns", uid: scenario.volumeRefUid } }),
          ...(scenario.csi === false ? { csi: undefined } : {}) } });
      }
      if (!scenario.omitClass) await store.create(classes, { apiVersion: group + "/v1", kind: "VolumeSnapshotClass",
        metadata: { name: "fast", annotations: { [prefix + "/is-default-class"]: "true" } },
        driver: scenario.classDriver ?? driver, deletionPolicy: scenario.policy ?? "Delete", parameters: scenario.parameters });
      if (scenario.staticSource !== undefined) await store.create(contents, {
        apiVersion: group + "/v1", kind: "VolumeSnapshotContent", metadata: { name: "static", uid: "content-uid",
          ...(scenario.staticDeleting ? { deletionTimestamp: new Date().toISOString() } : {}) },
        spec: { driver, deletionPolicy: "Delete", source: scenario.staticSource,
          volumeSnapshotRef: { name: "daily", namespace: "ns", uid: scenario.staticRefUid } },
      });
      await store.create(snapshots, snapshot("daily", "snapshot-uid", scenario.source ?? { persistentVolumeClaimName: "source" }));
      const controller = new SnapshotCommonController(store, registry, finalizingUpdate(store));
      await controller.reconcile();
      const failed = (await store.get(snapshots, "ns", "daily"))!;
      assert.equal(failed.status?.readyToUse, false);
      assert.match(String((failed.status?.error as Record<string, unknown>)?.message), scenario.message);
      await controller.reconcile();
      assert.equal((await store.get(snapshots, "ns", "daily"))?.metadata.resourceVersion, failed.metadata.resourceVersion);
    } finally { await store.close(); }
  });
});

test("standard snapshot CRDs work through the Kubernetes API", { timeout: 30_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const stop = new AbortController();
  const task = new SnapshotCommonController(server.controllerStore, server.registry,
    (resource, object) => server.updateObjectFromGarbageCollector(resource, object)).run(stop.signal);
  const request = async (method: string, path: string, body?: unknown, expected = 200): Promise<KubernetesObject> => {
    const response = await fetch(base + path, { method, headers: { authorization: "Bearer test",
      ...(body === undefined ? {} : { "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const result = await response.json() as KubernetesObject;
    assert.equal(response.status, expected, JSON.stringify(result));
    return result;
  };
  try {
    const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
    for (const name of ["volumesnapshots", "volumesnapshotcontents", "volumesnapshotclasses"]) {
      const manifest = parse(await readFile(new URL("../../upstream/external-snapshotter/v8.4.0/" + name + ".yaml", import.meta.url), "utf8"));
      await request("POST", crds, manifest, 201);
    }
    await request("POST", "/api/v1/namespaces", { apiVersion: "v1", kind: "Namespace", metadata: { name: "ns" } }, 201);
    const claim = await request("POST", "/api/v1/namespaces/ns/persistentvolumeclaims", {
      apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "source" }, spec: {
        volumeName: "pv", storageClassName: "", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } },
      },
    }, 201);
    await request("POST", "/api/v1/persistentvolumes", { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "pv" }, spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"],
        storageClassName: "", claimRef: { name: "source", namespace: "ns", uid: claim.metadata.uid },
        csi: { driver, volumeHandle: "volume-id" } } }, 201);
    await request("PATCH", "/api/v1/namespaces/ns/persistentvolumeclaims/source/status", { status: { phase: "Bound" } });
    const api = "/apis/" + group + "/v1";
    await request("POST", api + "/volumesnapshotclasses", { apiVersion: group + "/v1", kind: "VolumeSnapshotClass",
      metadata: { name: "fast", annotations: { [prefix + "/is-default-class"]: "true" } }, driver, deletionPolicy: "Delete" }, 201);
    const snapshotPath = api + "/namespaces/ns/volumesnapshots";
    const created = await request("POST", snapshotPath, { apiVersion: group + "/v1", kind: "VolumeSnapshot",
      metadata: { name: "daily" }, spec: { source: { persistentVolumeClaimName: "source" } } }, 201);
    const contentName = "snapcontent-" + created.metadata.uid;
    const contents = server.registry.getByPlural("volumesnapshotcontents", group)!;
    const snapshots = server.registry.getByPlural("volumesnapshots", group)!;
    await eventually(async () => (await server.controllerStore.get(contents, undefined, contentName)) !== undefined);
    await request("PATCH", api + "/volumesnapshotcontents/" + contentName + "/status",
      { status: { snapshotHandle: "snapshot-id", readyToUse: true, creationTime: 1700000000000000000, restoreSize: 1024 } });
    await eventually(async () => (await server.controllerStore.get(snapshots, "ns", "daily"))?.status?.readyToUse === true);
    const ready = await request("GET", snapshotPath + "/daily");
    assert.equal(ready.status?.boundVolumeSnapshotContentName, contentName);
    await request("DELETE", snapshotPath + "/daily", undefined, 200);
    await eventually(async () => (await server.controllerStore.get(contents, undefined, contentName))?.metadata.deletionTimestamp !== undefined);
    await request("PATCH", api + "/volumesnapshotcontents/" + contentName, { metadata: { finalizers: [] } });
    await eventually(async () => (await server.controllerStore.get(snapshots, "ns", "daily")) === undefined);
  } finally {
    stop.abort();
    await task;
    await server.close();
  }
});
