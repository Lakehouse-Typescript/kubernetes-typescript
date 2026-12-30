import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { status as grpcStatus } from "@grpc/grpc-js";
import { ApiError } from "../../../src/api/errors.js";
import { volumeGroupSnapshotContentFinalizer } from "../../../src/api/finalizers.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { SnapshotCommonController } from "../../../src/cluster/snapshot-common-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: (error: Error | null, response: Message) => void) => {
    queueMicrotask(() => { try { callback(null, handler(request)); } catch (error) { callback(error as Error, {}); } });
    return { cancel() {} };
  };
}

class ApiStore extends MemoryObjectStore {
  override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    return super.create(resource, { ...object, metadata: { ...object.metadata, uid: object.metadata.uid ?? randomUUID() } });
  }
}

class GroupMemberRaceStore extends ApiStore {
  readonly racedKinds = new Set<string>();
  failKind: string | undefined;

  override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    if (object.kind === this.failKind) {
      this.failKind = undefined;
      throw new Error("member creation interrupted");
    }
    const created = await super.create(resource, object);
    if (object.kind === "VolumeSnapshotContent" || object.kind === "VolumeSnapshot") {
      this.racedKinds.add(object.kind);
      throw new ApiError("AlreadyExists", object.kind + " was created concurrently");
    }
    return created;
  }
}

class ReconcileConflictStore extends ApiStore {
  readonly conflictedKinds = new Set<string>();
  failureReason: "Conflict" | "Invalid" = "Conflict";
  failureKinds = new Set(["VolumeGroupSnapshot", "VolumeSnapshot"]);

  override async update(resource: ResourceDefinition, object: KubernetesObject, expectedResourceVersion?: string): Promise<KubernetesObject> {
    if (this.failureKinds.has(object.kind ?? "") && !this.conflictedKinds.has(object.kind ?? "")) {
      this.conflictedKinds.add(object.kind);
      throw new ApiError(this.failureReason, object.kind + " changed during reconciliation");
    }
    return super.update(resource, object, expectedResourceVersion);
  }
}

function registerSnapshots(registry: ResourceRegistry): void {
  for (const [group, version, plural, kind, scope] of [
    ["snapshot.storage.k8s.io", "v1", "volumesnapshots", "VolumeSnapshot", "Namespaced"],
    ["snapshot.storage.k8s.io", "v1", "volumesnapshotcontents", "VolumeSnapshotContent", "Cluster"],
    ["snapshot.storage.k8s.io", "v1", "volumesnapshotclasses", "VolumeSnapshotClass", "Cluster"],
    ["groupsnapshot.storage.k8s.io", "v1beta2", "volumegroupsnapshots", "VolumeGroupSnapshot", "Namespaced"],
    ["groupsnapshot.storage.k8s.io", "v1beta2", "volumegroupsnapshotcontents", "VolumeGroupSnapshotContent", "Cluster"],
    ["groupsnapshot.storage.k8s.io", "v1beta2", "volumegroupsnapshotclasses", "VolumeGroupSnapshotClass", "Cluster"],
  ] as const) {
    registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: plural + "." + group }, spec: { group, scope, names: { plural, kind },
        versions: [{ name: version, served: true, storage: true, schema: { openAPIV3Schema: {
          type: "object", "x-kubernetes-preserve-unknown-fields": true,
        } }, subresources: { status: {} } }] } });
  }
}

test("group snapshot configuration creates its CSI group controller client", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const manager = new CsiControllerManager(store, registry, {
    endpoints: new Map([["example.csi.test", "unix:///tmp/csi-group-snapshot-client.sock"]]),
    volumeGroupSnapshots: true,
  }) as unknown as {
    clients: Map<string, { close(): void }>;
    groupClients: Map<string, { close(): void }>;
    identityClients: Map<string, { close(): void }>;
  };
  try {
    assert.equal(manager.groupClients.size, 1);
    for (const clients of [manager.clients, manager.groupClients, manager.identityClients]) {
      for (const client of clients.values()) client.close();
    }
  } finally {
    await store.close();
  }
});

test("group snapshot creation retains its marker for transient failures and clears it for final failures", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
  registerSnapshots(registry);
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const marker = "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-created";
  let failure: number | undefined;
  const client = {
    groupControllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT" } }] })),
    createVolumeGroupSnapshot: unary(() => {
      if (failure !== undefined) throw Object.assign(new Error("driver response"), { code: failure });
      return { group_snapshot: { group_snapshot_id: "group", ready_to_use: true, snapshots: [
        { source_volume_id: "volume", snapshot_id: "snapshot", group_snapshot_id: "group", ready_to_use: true },
      ] } };
    }),
  };
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true }) as unknown as {
    identityClients: Map<string, object>;
    reconcileCsiVolumeGroupSnapshotContent(resource: ResourceDefinition, content: KubernetesObject, client: object, signal: AbortSignal): Promise<boolean>;
  };
  manager.identityClients.set(driver, { getPluginCapabilities: unary(() => ({ capabilities: [{ service: { type: "GROUP_CONTROLLER_SERVICE" } }] })) });
  const signal = new AbortController().signal;
  try {
    await store.create(classes, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotClass",
      metadata: { name: "fast" }, driver, parameters: { tier: "fast" } });
    for (const [name, code, retained] of [["temporary", grpcStatus.UNAVAILABLE, true], ["invalid", grpcStatus.INVALID_ARGUMENT, false]] as const) {
      const content = await store.create(contents, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotContent",
        metadata: { name }, spec: { driver, volumeGroupSnapshotClassName: "fast", source: { volumeHandles: ["volume"] } } });
      failure = code;
      await assert.rejects(manager.reconcileCsiVolumeGroupSnapshotContent(contents, content, client, signal), /driver response/);
      const current = (await store.get(contents, undefined, name))!;
      assert.equal(current.metadata.annotations?.[marker] === "yes", retained);
      if (retained) {
        failure = undefined;
        assert.equal(await manager.reconcileCsiVolumeGroupSnapshotContent(contents, current, client, signal), true);
        const completed = (await store.get(contents, undefined, name))!;
        assert.equal(completed.metadata.annotations?.[marker], undefined);
        assert.equal(completed.status?.readyToUse, true);
      }
    }
  } finally { await store.close(); }
});

test("group snapshots create members and delete the group through CSI", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
  registerSnapshots(registry);
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const secrets = registry.getByPlural("secrets")!;
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const groupContents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const members = registry.getByPlural("volumesnapshots", "snapshot.storage.k8s.io", "v1")!;
  const memberContents = registry.getByPlural("volumesnapshotcontents", "snapshot.storage.k8s.io", "v1")!;
  const updateFinalizing = async (resource: ResourceDefinition, object: KubernetesObject) => {
    const saved = await store.update(resource, object, object.metadata.resourceVersion);
    if (saved.metadata.deletionTimestamp !== undefined && (saved.metadata.finalizers?.length ?? 0) === 0) {
      await store.delete(resource, resource.namespaced ? saved.metadata.namespace : undefined, saved.metadata.name!, saved.metadata.resourceVersion);
    }
  };
  const common = new SnapshotCommonController(store, registry, updateFinalizing, true);
  const errors: unknown[] = [], calls: Array<[string, Message]> = [];
  const groupClient = {
    groupControllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT" } }] })),
    createVolumeGroupSnapshot: unary((request) => {
      calls.push(["create", request]);
      return { group_snapshot: { group_snapshot_id: "group-id", ready_to_use: true,
        creation_time: { seconds: "1700000000", nanos: 0 }, snapshots: (request.source_volume_ids as string[]).map((id) => ({
          source_volume_id: id, snapshot_id: "snap-" + id, group_snapshot_id: "group-id", ready_to_use: true,
          size_bytes: "1024", creation_time: { seconds: "1700000000", nanos: 0 },
        })) } };
    }),
    deleteVolumeGroupSnapshot: unary((request) => { calls.push(["delete", request]); return {}; }),
  };
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true, onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    groupClients: Map<string, object>; identityClients: Map<string, object>; clients: Map<string, object>;
    reconcileCsiVolumeGroupSnapshotContents(resource: ResourceDefinition, items: KubernetesObject[], signal: AbortSignal): Promise<void>;
    reconcileCsiSnapshotContents(resource: ResourceDefinition, items: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  internal.groupClients.set(driver, groupClient);
  internal.clients.set(driver, {});
  internal.identityClients.set(driver, { getPluginCapabilities: unary(() => ({ capabilities: [{ service: { type: "GROUP_CONTROLLER_SERVICE" } }] })) });
  const signal = new AbortController().signal;
  const syncCsi = async () => {
    await internal.reconcileCsiVolumeGroupSnapshotContents(groupContents, (await store.list(groupContents)).items, signal);
    await internal.reconcileCsiSnapshotContents(memberContents, (await store.list(memberContents)).items, signal);
  };
  try {
    for (const name of ["one", "two"]) {
      await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
        name, namespace: "test", uid: "claim-" + name, labels: { app: "web" },
      }, spec: { volumeName: "pv-" + name }, status: { phase: "Bound" } });
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv-" + name },
        spec: { claimRef: { name, namespace: "test", uid: "claim-" + name }, csi: { driver, volumeHandle: "vol-" + name },
          ...(name === "one" ? { volumeMode: "Block" } : {}) } });
    }
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "secret-daily", namespace: "test" },
      data: { value: Buffer.from("group snapshot").toString("base64") } });
    await store.create(classes, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotClass",
      metadata: { name: "fast", annotations: { "groupsnapshot.storage.kubernetes.io/is-default-class": "true" } }, driver,
      deletionPolicy: "Delete", parameters: {
        "csi.storage.k8s.io/group-snapshotter-secret-name": "secret-${volumegroupsnapshot.name}",
        "csi.storage.k8s.io/group-snapshotter-secret-namespace": "${volumegroupsnapshot.namespace}",
      } });
    await store.create(groups, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshot",
      metadata: { name: "daily", namespace: "test", uid: "group-uid" }, spec: { source: { selector: { matchLabels: { app: "web" } } } } });
    await common.reconcile();
    assert.ok((await store.get(claims, "test", "one"))?.metadata.finalizers?.includes("snapshot.storage.kubernetes.io/pvc-as-source-protection"));
    await syncCsi();
    await common.reconcile();
    const group = (await store.get(groups, "test", "daily"))!;
    assert.equal(group.status?.readyToUse, true);
    assert.equal(group.spec?.volumeGroupSnapshotClassName, "fast");
    assert.equal((await store.list(members, "test")).items.length, 2);
    const createdGroupContent = (await store.list(groupContents)).items[0]!;
    assert.equal(createdGroupContent.metadata.annotations?.["groupsnapshot.storage.kubernetes.io/deletion-secret-name"], "secret-daily");
    assert.equal(createdGroupContent.metadata.annotations?.["groupsnapshot.storage.kubernetes.io/deletion-secret-namespace"], "test");
    const createdMemberContents = (await store.list(memberContents)).items;
    assert.equal(createdMemberContents.length, 2);
    const blockMember = createdMemberContents.find((content) => (content.spec?.source as Message).volumeHandle === "vol-one")!;
    assert.equal(blockMember.spec?.sourceVolumeMode, "Block");
    assert.equal(blockMember.metadata.annotations?.["snapshot.storage.kubernetes.io/deletion-secret-name"], "secret-daily");
    assert.equal(blockMember.metadata.annotations?.["snapshot.storage.kubernetes.io/deletion-secret-namespace"], "test");
    assert.deepEqual((calls[0]?.[1].source_volume_ids as string[]).sort(), ["vol-one", "vol-two"]);
    assert.equal((await store.get(claims, "test", "one"))?.metadata.finalizers, undefined);
    await store.update(groups, { ...group, metadata: { ...group.metadata, deletionTimestamp: new Date().toISOString() } });
    for (let i = 0; i < 4; i++) { await common.reconcile(); await syncCsi(); }
    await common.reconcile();
    assert.equal(await store.get(groups, "test", "daily"), undefined, JSON.stringify({
      groupContents: (await store.list(groupContents)).items, members: (await store.list(members)).items,
      memberContents: (await store.list(memberContents)).items, calls, errors,
    }));
    assert.equal((await store.list(members, "test")).items.length, 0);
    assert.equal((await store.list(memberContents)).items.length, 0);
    assert.deepEqual(calls.map(([operation]) => operation), ["create", "delete"]);
    assert.deepEqual(errors, []);
  } finally { await store.close(); }
});

test("pre-provisioned group snapshots recover from mismatched responses and finish deletion", async (context) => {
  let now = Date.now(), mismatch = true;
  context.mock.method(Date, "now", () => now);
  const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
  registerSnapshots(registry);
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const secrets = registry.getByPlural("secrets")!;
  const errors: unknown[] = [], calls: Array<[string, Message]> = [];
  const client = {
    groupControllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT" } }] })),
    getVolumeGroupSnapshot: unary((request) => {
      calls.push(["get", request]);
      return { group_snapshot: { group_snapshot_id: "group", ready_to_use: true, snapshots: [
        { source_volume_id: "vol", snapshot_id: mismatch ? "other" : "snapshot", group_snapshot_id: "group", ready_to_use: true, size_bytes: "1024" },
      ] } };
    }),
    deleteVolumeGroupSnapshot: unary((request) => {
      calls.push(["delete", request]);
      throw Object.assign(new Error("already removed"), { code: grpcStatus.NOT_FOUND });
    }),
  };
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true, retryIntervalMs: 1,
    onError: (error) => errors.push(error) }) as unknown as {
    groupClients: Map<string, object>; identityClients: Map<string, object>;
    reconcileCsiVolumeGroupSnapshotContents(resource: ResourceDefinition, items: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  manager.groupClients.set(driver, client);
  manager.identityClients.set(driver, { getPluginCapabilities: unary(() => ({ capabilities: [{ service: { type: "GROUP_CONTROLLER_SERVICE" } }] })) });
  const sync = async () => manager.reconcileCsiVolumeGroupSnapshotContents(contents, (await store.list(contents)).items, new AbortController().signal);
  try {
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "snapshot-secret", namespace: "ns" },
      data: { token: Buffer.from("value").toString("base64") } });
    await store.create(classes, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotClass", metadata: { name: "fast" },
      driver, parameters: { "csi.storage.k8s.io/group-snapshotter-get-secret-name": "snapshot-secret",
        "csi.storage.k8s.io/group-snapshotter-get-secret-namespace": "ns" } });
    await store.create(contents, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotContent",
      metadata: { name: "content", finalizers: [volumeGroupSnapshotContentFinalizer] }, spec: { driver, deletionPolicy: "Delete",
        volumeGroupSnapshotClassName: "fast", source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group", volumeSnapshotHandles: ["snapshot"] } } } });
    await sync();
    assert.match(String(((await store.get(contents, undefined, "content"))?.status?.error as Message)?.message), /different member list/);
    assert.equal(errors.length, 1);
    mismatch = false; now += 2;
    await sync();
    const content = (await store.get(contents, undefined, "content"))!;
    assert.equal(content.status?.readyToUse, true);
    assert.equal(content.status?.error, undefined);
    assert.deepEqual(calls[0]?.[1].secrets, { token: "value" });
    await store.update(contents, { ...content, metadata: { ...content.metadata, deletionTimestamp: new Date().toISOString(),
      annotations: { "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-deleted": "yes" } } });
    await sync();
    assert.equal(await store.get(contents, undefined, "content"), undefined);
    assert.deepEqual(calls.at(-1), ["delete", { group_snapshot_id: "group", snapshot_ids: ["snapshot"], secrets: {} }]);
  } finally { await store.close(); }
});

test("deleting group snapshot content completes an in-progress CSI creation before cleanup", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
  registerSnapshots(registry);
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const calls: string[] = [];
  const client = {
    groupControllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT" } }] })),
    createVolumeGroupSnapshot: unary(() => {
      calls.push("create");
      return { group_snapshot: { group_snapshot_id: "group", ready_to_use: true, snapshots: [
        { source_volume_id: "volume", snapshot_id: "snapshot", group_snapshot_id: "group", ready_to_use: true },
      ] } };
    }),
    deleteVolumeGroupSnapshot: unary(() => {
      calls.push("delete");
      return {};
    }),
  };
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true }) as unknown as {
    groupClients: Map<string, object>;
    identityClients: Map<string, object>;
    reconcileCsiVolumeGroupSnapshotContents(resource: ResourceDefinition, items: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  manager.groupClients.set(driver, client);
  manager.identityClients.set(driver, { getPluginCapabilities: unary(() => ({
    capabilities: [{ service: { type: "GROUP_CONTROLLER_SERVICE" } }],
  })) });
  try {
    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "fast" }, driver });
    const content = await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
      metadata: { name: "deleting", deletionTimestamp: new Date().toISOString(),
        finalizers: [volumeGroupSnapshotContentFinalizer], annotations: {
          "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-created": "yes",
          "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-deleted": "yes",
        } },
      spec: { driver, deletionPolicy: "Delete", volumeGroupSnapshotClassName: "fast", source: { volumeHandles: ["volume"] } } });

    await manager.reconcileCsiVolumeGroupSnapshotContents(contents, [content], new AbortController().signal);

    assert.deepEqual(calls, ["create", "delete"]);
    assert.equal(await store.get(contents, undefined, "deleting"), undefined);
  } finally { await store.close(); }
});

test("group snapshot reports invalid sources and classes without repeatedly updating status", async (context) => {
  interface Scenario {
    name: string;
    message: RegExp;
    source?: Message;
    phase?: string;
    volumeRef?: string;
    csi?: Message | null;
    secondDriver?: string;
    duplicateHandle?: boolean;
    omitClass?: boolean;
    duplicateClass?: boolean;
    classDriver?: string;
    policy?: string;
    parameters?: Message;
    claimDeleting?: boolean;
  }
  const scenarios: Scenario[] = [
    { name: "two source types", source: { selector: {}, volumeGroupSnapshotContentName: "static" }, message: /exactly one/ },
    { name: "unknown selector operator", source: { selector: { matchExpressions: [{ key: "app", operator: "Other" }] } }, message: /does not match any PVCs/ },
    { name: "unbound claim", phase: "Pending", message: /not bound to a PV/ },
    { name: "mismatched claim reference", volumeRef: "another", message: /not bound to its PV/ },
    { name: "non-CSI volume", csi: null, message: /must use CSI/ },
    { name: "different drivers", secondDriver: "other.csi.test", message: /same CSI driver/ },
    { name: "duplicate handles", secondDriver: "example.csi.test", duplicateHandle: true, message: /duplicate CSI volume handles/ },
    { name: "missing class", omitClass: true, message: /unique VolumeGroupSnapshotClass/ },
    { name: "ambiguous class", duplicateClass: true, message: /unique VolumeGroupSnapshotClass/ },
    { name: "invalid policy", policy: "Invalid", message: /driver or deletion policy is invalid/ },
    { name: "wrong class driver", classDriver: "other.csi.test", message: /unique VolumeGroupSnapshotClass/ },
    { name: "deleting source claim", claimDeleting: true, message: /source PVC .* is being deleted/ },
    { name: "incomplete secret", parameters: { "csi.storage.k8s.io/group-snapshotter-secret-name": "secret" }, message: /incomplete/ },
    { name: "unknown secret token", parameters: { "csi.storage.k8s.io/group-snapshotter-secret-name": "${unknown}",
      "csi.storage.k8s.io/group-snapshotter-secret-namespace": "ns" }, message: /unresolved token/ },
    { name: "invalid secret namespace", parameters: { "csi.storage.k8s.io/group-snapshotter-secret-name": "secret",
      "csi.storage.k8s.io/group-snapshotter-secret-namespace": "a.b" }, message: /reference is invalid/ },
  ];
  for (const scenario of scenarios) await context.test(scenario.name, async () => {
    const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
    registerSnapshots(registry);
    const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
    const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const controller = new SnapshotCommonController(store, registry, async () => {}, true);
    try {
      for (const name of scenario.secondDriver === undefined ? ["one"] : ["one", "two"]) {
        await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
          name, namespace: "ns", uid: "claim-" + name, labels: { app: "web" },
        }, spec: { volumeName: "pv-" + name }, status: { phase: scenario.phase ?? "Bound" } });
        const csi = scenario.csi === null ? undefined : scenario.csi ?? {
          driver: name === "two" ? scenario.secondDriver : driver,
          volumeHandle: scenario.duplicateHandle ? "same" : "vol-" + name,
        };
        await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv-" + name },
          spec: { claimRef: { name: scenario.volumeRef ?? name, namespace: "ns", uid: "claim-" + name }, csi } });
      }
      if (scenario.claimDeleting) {
        const claim = (await store.get(claims, "ns", "one"))!;
        await store.update(claims, { ...claim, metadata: { ...claim.metadata, deletionTimestamp: new Date().toISOString() } });
      }
      if (!scenario.omitClass) {
        for (const name of scenario.duplicateClass ? ["fast", "also-fast"] : ["fast"]) {
          await store.create(classes, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotClass",
            metadata: { name, annotations: { "groupsnapshot.storage.kubernetes.io/is-default-class": "true" } },
            driver: scenario.classDriver ?? driver, deletionPolicy: scenario.policy ?? "Delete", parameters: scenario.parameters });
        }
      }
      await store.create(groups, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshot",
        metadata: { name: "daily", namespace: "ns", uid: "group-uid" },
        spec: { source: scenario.source ?? { selector: { matchLabels: { app: "web" } } } } });
      await controller.reconcile();
      const failed = (await store.get(groups, "ns", "daily"))!;
      assert.equal(failed.status?.readyToUse, false);
      assert.match(String((failed.status?.error as Message)?.message), scenario.message);
      assert.equal((await store.list(contents)).items.length, 0);
      await controller.reconcile();
      assert.equal((await store.get(groups, "ns", "daily"))?.metadata.resourceVersion, failed.metadata.resourceVersion);
    } finally { await store.close(); }
  });
});

test("pre-provisioned group snapshots reject missing or mismatched content", async (context) => {
  interface Scenario {
    name: string;
    message: RegExp;
    content?: { metadata?: Message; spec?: Message };
  }
  const contentSpec: Message = {
    driver: "example.csi.test",
    deletionPolicy: "Retain",
    volumeGroupSnapshotRef: { name: "daily", namespace: "ns", uid: "group-uid" },
    source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group", volumeSnapshotHandles: ["snapshot"] } },
  };
  const scenarios: Scenario[] = [
    { name: "missing content", message: /was not found/ },
    { name: "different group identity", message: /bound to a different VolumeGroupSnapshot/,
      content: { spec: { ...contentSpec, volumeGroupSnapshotRef: { name: "other", namespace: "ns", uid: "group-uid" } } } },
    { name: "content with both sources", message: /must specify exactly one source/,
      content: { spec: { ...contentSpec, source: { ...contentSpec.source as Message, volumeHandles: ["volume"] } } } },
    { name: "dynamic content for a static source", message: /source does not match dynamic or pre-provisioned/,
      content: { spec: { ...contentSpec, source: { volumeHandles: ["volume"] } } } },
    { name: "content being deleted", message: /is being deleted/,
      content: { metadata: { deletionTimestamp: new Date().toISOString() } } },
    { name: "missing CSI driver", message: /driver is required/,
      content: { spec: { ...contentSpec, driver: undefined } } },
  ];
  for (const scenario of scenarios) await context.test(scenario.name, async () => {
    const registry = new ResourceRegistry(), store = new ApiStore();
    registerSnapshots(registry);
    const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const controller = new SnapshotCommonController(store, registry, async () => {}, true);
    try {
      await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
        metadata: { name: "daily", namespace: "ns", uid: "group-uid" },
        spec: { source: { volumeGroupSnapshotContentName: "imported" } } });
      if (scenario.content !== undefined) {
        await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
          metadata: { name: "imported", ...scenario.content.metadata },
          spec: scenario.content.spec ?? contentSpec });
      }
      await controller.reconcile();
      const failed = (await store.get(groups, "ns", "daily"))!;
      assert.equal(failed.status?.readyToUse, false);
      assert.match(String((failed.status?.error as Message | undefined)?.message), scenario.message);
    } finally { await store.close(); }
  });
});

test("dynamic group content requires unique source volume mappings", async (context) => {
  interface Scenario {
    name: string;
    source: Message;
    volumeHandles?: string[];
    message: RegExp;
    volumes?: Array<{ name: string; handle: string }>;
  }
  const scenarios: Scenario[] = [
    { name: "empty source handles", source: { volumeHandles: [] }, message: /does not match dynamic provisioning/ },
    { name: "pre-provisioned handles on dynamic content",
      source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group" } },
      message: /does not match dynamic provisioning/ },
    { name: "duplicate PV mappings", source: { volumeHandles: ["shared"] },
      volumes: [{ name: "first", handle: "shared" }, { name: "second", handle: "shared" }],
      message: /Multiple PVs use a source volume handle/ },
  ];
  for (const scenario of scenarios) await context.test(scenario.name, async () => {
    const registry = new ResourceRegistry(), store = new ApiStore();
    registerSnapshots(registry);
    const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const volumes = registry.getByPlural("persistentvolumes")!;
    const controller = new SnapshotCommonController(store, registry, async () => {}, true);
    try {
      await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
        metadata: { name: "daily", namespace: "ns", uid: "group-uid" },
        spec: { source: { selector: { matchLabels: { app: "web" } } } } });
      await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
        metadata: { name: "groupsnapcontent-group-uid" },
        spec: { volumeGroupSnapshotRef: { name: "daily", namespace: "ns", uid: "group-uid" },
          source: scenario.source, driver: "example.csi.test", deletionPolicy: "Retain" } });
      for (const volume of scenario.volumes ?? []) {
        await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: volume.name },
          spec: { csi: { driver: "example.csi.test", volumeHandle: volume.handle } } });
      }
      await controller.reconcile();
      const failed = (await store.get(groups, "ns", "daily"))!;
      assert.equal(failed.status?.readyToUse, false);
      assert.match(String((failed.status?.error as Message | undefined)?.message), scenario.message);
    } finally { await store.close(); }
  });
});

test("orphaned retained group content clears its protection finalizer", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore();
  registerSnapshots(registry);
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const controller = new SnapshotCommonController(store, registry,
    async (resource, object) => { await store.update(resource, object, object.metadata.resourceVersion); }, true);
  try {
    await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
      metadata: { name: "orphan", deletionTimestamp: new Date().toISOString(),
        finalizers: [volumeGroupSnapshotContentFinalizer] },
      spec: { volumeGroupSnapshotRef: { name: "removed", namespace: "ns", uid: "removed-uid" },
        source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group" } }, deletionPolicy: "Retain" } });
    await controller.reconcile();
    const retained = (await store.get(contents, undefined, "orphan"))!;
    assert.equal(retained.metadata.annotations?.["groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-deleted"], "yes");
    assert.ok(!(retained.metadata.finalizers ?? []).includes(volumeGroupSnapshotContentFinalizer));
  } finally { await store.close(); }
});

test("group snapshot reconciliation defers pending snapshots and waits for creation markers to clear", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
  registerSnapshots(registry);
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true }) as unknown as {
    groupClients: Map<string, object>;
    identityClients: Map<string, object>;
    reconcileCsiVolumeGroupSnapshotContents(
      resource: ResourceDefinition,
      entries: KubernetesObject[],
      signal: AbortSignal,
    ): Promise<void>;
  };
  const client = {
    groupControllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT" } }] })),
    getVolumeGroupSnapshot: unary((request) => request.group_snapshot_id === "pending" ? {
      group_snapshot: { group_snapshot_id: "pending", ready_to_use: false, snapshots: [
        { source_volume_id: "volume", snapshot_id: "snapshot", ready_to_use: false },
      ] },
    } : {}),
  };
  manager.groupClients.set(driver, client);
  manager.identityClients.set(driver, { getPluginCapabilities: unary(() => ({
    capabilities: [{ service: { type: "GROUP_CONTROLLER_SERVICE" } }],
  })) });
  try {
    const pending = await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
      metadata: { name: "pending" }, spec: { driver, source: { groupSnapshotHandles: {
        volumeGroupSnapshotHandle: "pending", volumeSnapshotHandles: ["snapshot"],
      } } } });
    const deleting = await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
      metadata: { name: "deleting", deletionTimestamp: new Date().toISOString(),
        finalizers: [volumeGroupSnapshotContentFinalizer], annotations: {
          "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-created": "yes",
          "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-deleted": "yes",
        } }, spec: { driver, source: { groupSnapshotHandles: {
          volumeGroupSnapshotHandle: "creation-pending", volumeSnapshotHandles: ["snapshot"],
        } } } });

    await manager.reconcileCsiVolumeGroupSnapshotContents(contents, [pending, deleting], new AbortController().signal);

    assert.equal((await store.get(contents, undefined, "pending"))?.status?.readyToUse, false);
    const waiting = await store.get(contents, undefined, "deleting");
    assert.ok(waiting);
    assert.equal(waiting.metadata.annotations?.["groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-created"], "yes");
    assert.deepEqual(waiting.metadata.finalizers, [volumeGroupSnapshotContentFinalizer]);
  } finally { await store.close(); }
});

test("group snapshot reconciliation checks source and returned member consistency", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
  registerSnapshots(registry);
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true }) as unknown as {
    identityClients: Map<string, object>;
    reconcileCsiVolumeGroupSnapshotContent(resource: ResourceDefinition, content: KubernetesObject, client: object, signal: AbortSignal): Promise<boolean>;
  };
  manager.identityClients.set(driver, { getPluginCapabilities: unary(() => ({ capabilities: [{ service: { type: "GROUP_CONTROLLER_SERVICE" } }] })) });
  const member = { source_volume_id: "vol", snapshot_id: "snap", group_snapshot_id: "group", ready_to_use: true };
  let response: Message = {};
  const client = {
    groupControllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT" } }] })),
    getVolumeGroupSnapshot: unary(() => ({ group_snapshot: response })),
  };
  const imported = { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group", volumeSnapshotHandles: ["snap"] } };
  const scenarios: Array<{ source: Message; status?: Message; response?: Message; message: RegExp }> = [
    { source: {}, message: /exactly one non-empty source/ },
    { source: { volumeHandles: [], ...imported }, message: /exactly one non-empty source/ },
    { source: { volumeHandles: [] }, message: /exactly one non-empty source/ },
    { source: { groupSnapshotHandles: {} }, message: /no pre-provisioned group snapshot handle/ },
    { source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group" } }, message: /no pre-provisioned member/ },
    { source: imported, status: { volumeGroupSnapshotHandle: "other" }, message: /status does not match/ },
    { source: imported, response: { group_snapshot_id: "other", snapshots: [member] }, message: /different group snapshot handle/ },
    { source: imported, response: { group_snapshot_id: "group", snapshots: [{ snapshot_id: "snap" }] }, message: /without a volume or snapshot handle/ },
    { source: imported, response: { group_snapshot_id: "group", snapshots: [{ ...member, group_snapshot_id: "other" }] }, message: /different group snapshot/ },
    { source: imported, response: { group_snapshot_id: "group", snapshots: [member, member] }, message: /duplicate group snapshot members/ },
    { source: imported, response: { group_snapshot_id: "group", snapshots: [{ ...member, snapshot_id: "other" }] }, message: /different member list/ },
    { source: { volumeHandles: ["vol", "missing"] }, status: { volumeGroupSnapshotHandle: "group" },
      response: { group_snapshot_id: "group", snapshots: [member] }, message: /incomplete member list/ },
  ];
  try {
    await store.create(classes, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotClass",
      metadata: { name: "fast" }, driver });
    for (const [index, scenario] of scenarios.entries()) {
      const content = await store.create(contents, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotContent",
        metadata: { name: "content-" + index }, spec: { driver, volumeGroupSnapshotClassName: "fast", source: scenario.source },
        ...(scenario.status === undefined ? {} : { status: scenario.status }) });
      response = scenario.response ?? {};
      await assert.rejects(manager.reconcileCsiVolumeGroupSnapshotContent(contents, content, client, new AbortController().signal), scenario.message);
    }
    const content = await store.create(contents, { apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotContent",
      metadata: { name: "valid" }, spec: { driver, source: imported } });
    response = { group_snapshot_id: "group", snapshots: [member], ready_to_use: false };
    assert.equal(await manager.reconcileCsiVolumeGroupSnapshotContent(contents, content, client, new AbortController().signal), false);
    assert.equal((await store.get(contents, undefined, "valid"))?.status?.readyToUse, false);
  } finally { await store.close(); }
});

test("CSI group snapshots handle missing capabilities, invalid classes, and empty create responses", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore(), driver = "example.csi.test";
  registerSnapshots(registry);
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const contentResource = contents;
  const managerFor = (supportsController: boolean, createResponse: Message = {}) => {
    const controllerClient = {
      groupControllerGetCapabilities: unary(() => ({ capabilities: supportsController
        ? [{ rpc: { type: "CREATE_DELETE_GET_VOLUME_GROUP_SNAPSHOT" } }] : [] })),
      createVolumeGroupSnapshot: unary(() => createResponse),
    };
    const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true }) as unknown as {
      groupClients: Map<string, object>;
      identityClients: Map<string, object>;
      reconcileCsiVolumeGroupSnapshotContent(
        resource: ResourceDefinition,
        content: KubernetesObject,
        client: object,
        signal: AbortSignal,
      ): Promise<boolean>;
    };
    manager.groupClients.set(driver, controllerClient);
    manager.identityClients.set(driver, { getPluginCapabilities: unary(() => ({
      capabilities: [{ service: { type: "GROUP_CONTROLLER_SERVICE" } }],
    })) });
    return { manager, controllerClient };
  };
  const createContent = (name: string, className: string, source: Message) => store.create(contentResource, {
    apiVersion: contentResource.apiVersion,
    kind: contentResource.kind,
    metadata: { name },
    spec: { driver, volumeGroupSnapshotClassName: className, source },
  });
  const source = { volumeHandles: ["volume"] };

  try {
    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "fast" }, driver });
    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "wrong-driver" }, driver: "other.csi.test" });
    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "unsupported-parameter" }, driver,
      parameters: { "csi.storage.k8s.io/unknown-secret": "value" } });

    const marked = await store.create(contents, { apiVersion: contentResource.apiVersion, kind: contentResource.kind,
      metadata: { name: "ready", annotations: { "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-created": "yes" } },
      spec: { driver, source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group", volumeSnapshotHandles: ["snap"] } } },
      status: { readyToUse: true, volumeSnapshotInfoList: [{ snapshotHandle: "snap" }] } });
    const readyController = managerFor(true);
    assert.equal(await readyController.manager.reconcileCsiVolumeGroupSnapshotContent(
      contentResource, marked, readyController.controllerClient, new AbortController().signal), true);
    assert.equal((await store.get(contents, undefined, "ready"))?.metadata.annotations, undefined);

    const wrongClass = await createContent("wrong-class", "wrong-driver", source);
    const classController = managerFor(true);
    await assert.rejects(classController.manager.reconcileCsiVolumeGroupSnapshotContent(
      contentResource, wrongClass, classController.controllerClient, new AbortController().signal), /different CSI driver/);

    const unavailable = await store.create(contents, { apiVersion: contentResource.apiVersion, kind: contentResource.kind,
      metadata: { name: "unavailable" },
      spec: { driver, source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group", volumeSnapshotHandles: ["snap"] } } } });
    const unavailableController = managerFor(false);
    await assert.rejects(unavailableController.manager.reconcileCsiVolumeGroupSnapshotContent(
      contentResource, unavailable, unavailableController.controllerClient, new AbortController().signal), /does not advertise/);

    const unsupported = await createContent("unsupported-parameter", "unsupported-parameter", source);
    const unsupportedController = managerFor(true);
    await assert.rejects(unsupportedController.manager.reconcileCsiVolumeGroupSnapshotContent(
      contentResource, unsupported, unsupportedController.controllerClient, new AbortController().signal), /unsupported CSI parameter/);

    const empty = await createContent("empty-create-response", "fast", source);
    const emptyController = managerFor(true);
    await assert.rejects(emptyController.manager.reconcileCsiVolumeGroupSnapshotContent(
      contentResource, empty, emptyController.controllerClient, new AbortController().signal), /returned an empty group snapshot/);

    const missingClass = await createContent("missing-class", "", source);
    const missingClassController = managerFor(true);
    await assert.rejects(missingClassController.manager.reconcileCsiVolumeGroupSnapshotContent(
      contentResource, missingClass, missingClassController.controllerClient, new AbortController().signal),
    /requires a VolumeGroupSnapshotClass/);
  } finally {
    await store.close();
  }
});

test("retained group snapshots update members and wait for active restores before deletion", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore();
  registerSnapshots(registry);
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const groupContents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const snapshots = registry.getByPlural("volumesnapshots", "snapshot.storage.k8s.io", "v1")!;
  const contents = registry.getByPlural("volumesnapshotcontents", "snapshot.storage.k8s.io", "v1")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const finalize = async (resource: ResourceDefinition, object: KubernetesObject) => {
    const saved = await store.update(resource, object, object.metadata.resourceVersion);
    if (saved.metadata.deletionTimestamp !== undefined && (saved.metadata.finalizers?.length ?? 0) === 0) {
      await store.delete(resource, resource.namespaced ? saved.metadata.namespace : undefined, saved.metadata.name!, saved.metadata.resourceVersion);
    }
  };
  const controller = new SnapshotCommonController(store, registry, finalize, true);
  try {
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid" }, spec: { source: { volumeGroupSnapshotContentName: "imported" } } });
    await store.create(groupContents, { apiVersion: groupContents.apiVersion, kind: groupContents.kind,
      metadata: { name: "imported" }, spec: { driver: "example.csi.test", deletionPolicy: "Retain",
        volumeGroupSnapshotRef: { name: "daily", namespace: "ns" },
        source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group", volumeSnapshotHandles: ["one", "two"] } } },
      status: { volumeGroupSnapshotHandle: "group", readyToUse: false, volumeSnapshotInfoList: [
        { volumeHandle: "vol-one", snapshotHandle: "one", readyToUse: true, creationTime: "1700000000000000000", restoreSize: 1024 },
        { volumeHandle: "vol-two", snapshotHandle: "two", readyToUse: false },
      ] } });
    await controller.reconcile();
    let group = (await store.get(groups, "ns", "daily"))!;
    assert.equal(group.status?.readyToUse, false);
    let members = (await store.list(snapshots, "ns")).items;
    assert.equal(members.length, 2);
    assert.equal(members.find((member) => member.status?.restoreSize === "1024")?.status?.creationTime, "2023-11-14T22:13:20.000Z");
    for (const member of members) {
      assert.equal(member.metadata.ownerReferences?.[0]?.uid, "group-uid");
      assert.ok(member.spec?.source && (member.spec.source as Message).volumeSnapshotContentName);
    }
    const content = (await store.get(groupContents, undefined, "imported"))!;
    await store.update(groupContents, { ...content, status: { ...content.status, readyToUse: true,
      volumeSnapshotInfoList: [
        { volumeHandle: "vol-one", snapshotHandle: "one", readyToUse: true, creationTime: "1700000000000000000", restoreSize: 1024 },
        { volumeHandle: "vol-two", snapshotHandle: "two", readyToUse: true },
      ] } }, content.metadata.resourceVersion);
    await controller.reconcile();
    group = (await store.get(groups, "ns", "daily"))!;
    members = (await store.list(snapshots, "ns")).items;
    assert.equal(group.status?.readyToUse, true);
    assert.ok(members.every((member) => member.status?.readyToUse === true));
    assert.ok((await store.list(contents)).items.every((entry) => (entry.spec?.volumeSnapshotRef as Message).uid !== undefined));

    const restore = await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "restore", namespace: "ns" }, status: { phase: "Pending" },
      spec: { dataSource: { apiGroup: "snapshot.storage.k8s.io", kind: "VolumeSnapshot", name: members[0]!.metadata.name } } });
    await store.update(groups, { ...group, metadata: { ...group.metadata, deletionTimestamp: new Date().toISOString() } });
    await controller.reconcile();
    assert.ok((await store.get(groups, "ns", "daily"))?.metadata.deletionTimestamp);
    assert.ok((await store.list(snapshots, "ns")).items.every((member) => member.metadata.deletionTimestamp === undefined));
    await store.delete(claims, "ns", "restore", restore.metadata.resourceVersion);
    for (let index = 0; index < 4; index++) await controller.reconcile();
    assert.equal(await store.get(groups, "ns", "daily"), undefined);
    assert.equal((await store.list(snapshots, "ns")).items.length, 0);
    assert.equal((await store.list(contents)).items.length, 2);
    const retained = (await store.get(groupContents, undefined, "imported"))!;
    assert.equal(retained.metadata.deletionTimestamp, undefined);
    assert.equal(retained.metadata.annotations?.["groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-being-deleted"], "yes");
  } finally { await store.close(); }
});

test("group snapshot members preserve existing objects when their identities conflict", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore();
  registerSnapshots(registry);
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const groupContents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const snapshots = registry.getByPlural("volumesnapshots", "snapshot.storage.k8s.io", "v1")!;
  const contents = registry.getByPlural("volumesnapshotcontents", "snapshot.storage.k8s.io", "v1")!;
  const controller = new SnapshotCommonController(store, registry, async () => {}, true);
  const member = { volumeHandle: "volume", snapshotHandle: "snapshot", readyToUse: true };
  const setMembers = async (members: Message[]) => {
    const content = (await store.get(groupContents, undefined, "imported"))!;
    await store.update(groupContents, { ...content, status: { ...content.status, readyToUse: true, volumeSnapshotInfoList: members } });
  };
  const error = async () => ((await store.get(groups, "ns", "daily"))?.status?.error as Message | undefined)?.message;
  try {
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid" }, spec: { source: { volumeGroupSnapshotContentName: "imported" } } });
    await store.create(groupContents, { apiVersion: groupContents.apiVersion, kind: groupContents.kind,
      metadata: { name: "imported" }, spec: { driver: "example.csi.test", deletionPolicy: "Retain",
        volumeGroupSnapshotRef: { name: "daily", namespace: "ns" },
        source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group", volumeSnapshotHandles: ["snapshot"] } } },
      status: { volumeGroupSnapshotHandle: "group" } });
    await setMembers([member, member]);
    await controller.reconcile();
    assert.match(String(await error()), /duplicate source volume handles/);
    await setMembers([{ volumeHandle: "volume" }]);
    await controller.reconcile();
    assert.match(String(await error()), /without volume and snapshot handles/);
    await setMembers([member]);
    await controller.reconcile();
    assert.equal((await store.get(groups, "ns", "daily"))?.status?.readyToUse, true);
    const snapshot = (await store.list(snapshots, "ns")).items[0]!;
    const content = (await store.list(contents)).items[0]!;
    const contentName = content.metadata.name!, snapshotName = snapshot.metadata.name!;
    const changed = await store.update(contents, { ...content, spec: { ...content.spec, source: { snapshotHandle: "other" } } });
    await controller.reconcile();
    assert.match(String(await error()), /VolumeSnapshotContent name is already in use/);
    assert.deepEqual((await store.get(contents, undefined, contentName))?.spec?.source, { snapshotHandle: "other" });
    await store.update(contents, { ...changed, spec: content.spec });
    const liveSnapshot = (await store.get(snapshots, "ns", snapshotName))!;
    const foreign = await store.update(snapshots, { ...liveSnapshot, metadata: { ...liveSnapshot.metadata,
      ownerReferences: [{ apiVersion: groups.apiVersion, kind: groups.kind, name: "other", uid: "other" }] } });
    await controller.reconcile();
    assert.match(String(await error()), /VolumeSnapshot name is already in use/);
    assert.equal((await store.get(snapshots, "ns", snapshotName))?.metadata.ownerReferences?.[0]?.uid, "other");
    await store.update(snapshots, { ...foreign, metadata: { ...foreign.metadata, ownerReferences: snapshot.metadata.ownerReferences } });
    await controller.reconcile();
    assert.equal(await error(), undefined);
    assert.equal((await store.get(groups, "ns", "daily"))?.status?.readyToUse, true);
  } finally { await store.close(); }
});

test("group snapshot selectors cover expression operators and malformed selectors", async (context) => {
  const cases: Array<{ name: string; labels: Record<string, unknown>; selector: unknown; matches: boolean }> = [
    { name: "In matches", labels: { app: "web" }, selector: { matchExpressions: [{ key: "app", operator: "In", values: ["web"] }] }, matches: true },
    { name: "In rejects a different value", labels: { app: "web" }, selector: { matchExpressions: [{ key: "app", operator: "In", values: ["db"] }] }, matches: false },
    { name: "In filters non-string values", labels: { app: "web" }, selector: { matchExpressions: [{ key: "app", operator: "In", values: [3] }] }, matches: false },
    { name: "NotIn accepts a missing key", labels: { app: "web" }, selector: { matchExpressions: [{ key: "tier", operator: "NotIn", values: ["db"] }] }, matches: true },
    { name: "NotIn rejects a listed value", labels: { app: "web" }, selector: { matchExpressions: [{ key: "app", operator: "NotIn", values: ["web"] }] }, matches: false },
    { name: "Exists accepts a present key", labels: { app: "web" }, selector: { matchExpressions: [{ key: "app", operator: "Exists" }] }, matches: true },
    { name: "Exists rejects a missing key", labels: { app: "web" }, selector: { matchExpressions: [{ key: "tier", operator: "Exists" }] }, matches: false },
    { name: "DoesNotExist accepts a missing key", labels: { app: "web" }, selector: { matchExpressions: [{ key: "tier", operator: "DoesNotExist" }] }, matches: true },
    { name: "DoesNotExist rejects a present key", labels: { app: "web" }, selector: { matchExpressions: [{ key: "app", operator: "DoesNotExist" }] }, matches: false },
    { name: "unknown operator is rejected", labels: { app: "web" }, selector: { matchExpressions: [{ key: "app", operator: "Other" }] }, matches: false },
    { name: "non-object expression is rejected", labels: { app: "web" }, selector: { matchExpressions: [null] }, matches: false },
    { name: "expression without a key is rejected", labels: { app: "web" }, selector: { matchExpressions: [{ operator: "Exists" }] }, matches: false },
    { name: "non-array expressions are rejected", labels: { app: "web" }, selector: { matchExpressions: "invalid" }, matches: false },
    { name: "non-string match labels are rejected", labels: { app: "web" }, selector: { matchLabels: { app: 7 } }, matches: false },
  ];
  for (const scenario of cases) await context.test(scenario.name, async () => {
    const registry = new ResourceRegistry(), store = new ApiStore();
    registerSnapshots(registry);
    const claims = registry.getByPlural("persistentvolumeclaims")!;
    const volumes = registry.getByPlural("persistentvolumes")!;
    const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const controller = new SnapshotCommonController(store, registry, async () => {}, true);
    try {
      await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
        name: "source", namespace: "ns", uid: "claim-uid", labels: scenario.labels as Record<string, string>,
      }, spec: { volumeName: "pv" }, status: { phase: "Bound" } });
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
        spec: { claimRef: { name: "source", namespace: "ns", uid: "claim-uid" },
          csi: { driver: "example.csi.test", volumeHandle: "volume" } } });
      await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
        metadata: { name: "fast", annotations: { "groupsnapshot.storage.kubernetes.io/is-default-class": "true" } },
        driver: "example.csi.test", deletionPolicy: "Retain" });
      await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
        metadata: { name: "daily", namespace: "ns", uid: "group-uid" }, spec: { source: { selector: scenario.selector } } });
      await controller.reconcile();
      const group = (await store.get(groups, "ns", "daily"))!;
      assert.equal(group.status?.error === undefined, scenario.matches);
      assert.equal((await store.list(contents)).items.length, scenario.matches ? 1 : 0);
      if (!scenario.matches) assert.match(String((group.status?.error as Message).message), /does not match any PVCs/);
    } finally { await store.close(); }
  });
});

test("group snapshot source protection follows the bound PV after labels change", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore();
  registerSnapshots(registry);
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const controller = new SnapshotCommonController(store, registry, async () => {}, true);
  const claimProtection = "snapshot.storage.kubernetes.io/pvc-as-source-protection";
  try {
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "source", namespace: "ns", uid: "claim-uid", labels: { app: "web" },
    }, spec: { volumeName: "pv" }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
      spec: { claimRef: { name: "source", namespace: "ns", uid: "claim-uid" },
        csi: { driver: "example.csi.test", volumeHandle: "volume" } } });
    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "fast", annotations: { "groupsnapshot.storage.kubernetes.io/is-default-class": "true" } },
      driver: "example.csi.test", deletionPolicy: "Retain" });
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid" },
      spec: { source: { selector: { matchLabels: { app: "web" } } } } });
    await controller.reconcile();
    const claim = (await store.get(claims, "ns", "source"))!;
    assert.ok(claim.metadata.finalizers?.includes(claimProtection));
    await store.update(claims, { ...claim, metadata: { ...claim.metadata, labels: { app: "db" } } });
    await controller.reconcile();
    assert.ok((await store.get(claims, "ns", "source"))?.metadata.finalizers?.includes(claimProtection));
    const groupContent = (await store.get(contents, undefined, "groupsnapcontent-group-uid"))!;
    await store.update(contents, { ...groupContent,
      spec: { ...groupContent.spec, source: { volumeHandles: "invalid" } } });
    await controller.reconcile();
    assert.equal(Boolean((await store.get(claims, "ns", "source"))?.metadata.finalizers?.includes(claimProtection)), false);
  } finally { await store.close(); }
});

test("dynamic group member creation recovers from races and ignores malformed source handles", async () => {
  const registry = new ResourceRegistry(), store = new GroupMemberRaceStore();
  registerSnapshots(registry);
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const groupContents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const snapshots = registry.getByPlural("volumesnapshots", "snapshot.storage.k8s.io", "v1")!;
  const memberContents = registry.getByPlural("volumesnapshotcontents", "snapshot.storage.k8s.io", "v1")!;
  const controller = new SnapshotCommonController(store, registry, async () => {}, true);
  try {
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "source", namespace: "ns", uid: "claim-uid", labels: { app: "web" },
    }, spec: { volumeName: "pv" }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
      spec: { claimRef: { name: "source", namespace: "ns", uid: "claim-uid" },
        csi: { driver: "example.csi.test", volumeHandle: "volume" } } });
    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "fast", annotations: { "groupsnapshot.storage.kubernetes.io/is-default-class": "true" } },
      driver: "example.csi.test", deletionPolicy: "Retain" });
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid" },
      spec: { source: { selector: { matchLabels: { app: "web" } } } } });
    await controller.reconcile();
    const groupContent = (await store.get(groupContents, undefined, "groupsnapcontent-group-uid"))!;
    await store.update(groupContents, { ...groupContent,
      spec: { ...groupContent.spec, source: { volumeHandles: ["volume", 42] } },
      status: { volumeGroupSnapshotHandle: "group", readyToUse: true,
        volumeSnapshotInfoList: [{ volumeHandle: "volume", snapshotHandle: "snapshot", readyToUse: true }] },
    });
    await controller.reconcile();
    assert.deepEqual([...store.racedKinds].sort(), ["VolumeSnapshot", "VolumeSnapshotContent"]);
    assert.equal((await store.get(groups, "ns", "daily"))?.status?.readyToUse, true);
    assert.equal((await store.list(snapshots, "ns")).items.length, 1);

    const content = (await store.list(memberContents)).items[0]!;
    const snapshot = (await store.list(snapshots, "ns")).items[0]!;
    await store.delete(memberContents, undefined, content.metadata.name!, content.metadata.resourceVersion);
    store.failKind = "VolumeSnapshotContent";
    await controller.reconcile();
    assert.match(String(((await store.get(groups, "ns", "daily"))?.status?.error as Message).message), /creation interrupted/);

    await store.delete(snapshots, "ns", snapshot.metadata.name!, snapshot.metadata.resourceVersion);
    store.failKind = "VolumeSnapshot";
    await controller.reconcile();
    assert.match(String(((await store.get(groups, "ns", "daily"))?.status?.error as Message).message), /creation interrupted/);
  } finally { await store.close(); }
});

test("group member metadata errors when a returned volume has no source PVC", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore();
  registerSnapshots(registry);
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const groupContents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const classes = registry.getByPlural("volumegroupsnapshotclasses", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const controller = new SnapshotCommonController(store, registry, async () => {}, true);
  try {
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "source", namespace: "ns", uid: "claim-uid", labels: { app: "web" },
    }, spec: { volumeName: "pv" }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
      spec: { claimRef: { name: "source", namespace: "ns", uid: "claim-uid" },
        csi: { driver: "example.csi.test", volumeHandle: "volume" } } });
    await store.create(classes, { apiVersion: classes.apiVersion, kind: classes.kind,
      metadata: { name: "fast", annotations: { "groupsnapshot.storage.kubernetes.io/is-default-class": "true" } },
      driver: "example.csi.test", deletionPolicy: "Retain" });
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid" },
      spec: { source: { selector: { matchLabels: { app: "web" } } } } });
    await controller.reconcile();
    const content = (await store.get(groupContents, undefined, "groupsnapcontent-group-uid"))!;
    await store.update(groupContents, { ...content, status: { volumeGroupSnapshotHandle: "group", readyToUse: true,
      volumeSnapshotInfoList: [{ volumeHandle: "unmapped-volume", snapshotHandle: "snapshot", readyToUse: true }] } });
    await controller.reconcile();
    assert.match(String(((await store.get(groups, "ns", "daily"))?.status?.error as Message).message),
      /source PVC was not found for volume handle unmapped-volume/);
  } finally { await store.close(); }
});

test("pre-provisioned group members omit invalid CSI creation timestamps", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore();
  registerSnapshots(registry);
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const snapshots = registry.getByPlural("volumesnapshots", "snapshot.storage.k8s.io", "v1")!;
  try {
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid" },
      spec: { source: { volumeGroupSnapshotContentName: "imported" } } });
    await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
      metadata: { name: "imported" }, spec: { driver: "example.csi.test", deletionPolicy: "Retain",
        volumeGroupSnapshotClassName: "imported-class",
        volumeGroupSnapshotRef: { name: "daily", namespace: "ns", uid: "group-uid" },
        source: { groupSnapshotHandles: { volumeGroupSnapshotHandle: "group", volumeSnapshotHandles: ["zero", "date", "infinite"] } } },
      status: { volumeGroupSnapshotHandle: "group", readyToUse: true, volumeSnapshotInfoList: [
        { volumeHandle: "volume-zero", snapshotHandle: "zero", readyToUse: true, creationTime: "0" },
        { volumeHandle: "volume-date", snapshotHandle: "date", readyToUse: true, creationTime: "9".repeat(30) },
        { volumeHandle: "volume-infinite", snapshotHandle: "infinite", readyToUse: true, creationTime: "9".repeat(400) },
      ] } });
    await new SnapshotCommonController(store, registry, async () => {}, true).reconcile();
    const members = (await store.list(snapshots, "ns")).items;
    assert.equal(members.length, 3);
    assert.ok(members.every((member) => member.status?.creationTime === undefined));
    assert.equal((await store.get(groups, "ns", "daily"))?.status?.readyToUse, true);
  } finally { await store.close(); }
});

test("group snapshot deletion derives its content name when status is absent", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore();
  registerSnapshots(registry);
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const finalizer = "groupsnapshot.storage.kubernetes.io/volumegroupsnapshot-bound-protection";
  const finalize = async (resource: ResourceDefinition, object: KubernetesObject) => {
    const saved = await store.update(resource, object, object.metadata.resourceVersion);
    if (saved.metadata.deletionTimestamp !== undefined && (saved.metadata.finalizers?.length ?? 0) === 0) {
      await store.delete(resource, resource.namespaced ? saved.metadata.namespace : undefined, saved.metadata.name!, saved.metadata.resourceVersion);
    }
  };
  try {
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid", finalizers: [finalizer],
        deletionTimestamp: new Date().toISOString() } });
    await new SnapshotCommonController(store, registry, finalize, true).reconcile();
    assert.equal(await store.get(groups, "ns", "daily"), undefined);
  } finally { await store.close(); }
});

test("pre-provisioned dynamic group content rejects a conflicting requested class", async () => {
  const registry = new ResourceRegistry(), store = new ApiStore();
  registerSnapshots(registry);
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  try {
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "source", namespace: "ns", uid: "claim-uid", labels: { app: "web" },
    }, spec: { volumeName: "pv" }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
      spec: { claimRef: { name: "source", namespace: "ns", uid: "claim-uid" },
        csi: { driver: "example.csi.test", volumeHandle: "volume" } } });
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid" },
      spec: { volumeGroupSnapshotClassName: "requested", source: { selector: { matchLabels: { app: "web" } } } } });
    await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
      metadata: { name: "groupsnapcontent-group-uid" }, spec: { driver: "example.csi.test", deletionPolicy: "Retain",
        volumeGroupSnapshotRef: { name: "daily", namespace: "ns", uid: "group-uid" },
        volumeGroupSnapshotClassName: "existing", source: { volumeHandles: ["volume"] } } });
    await new SnapshotCommonController(store, registry, async () => {}, true).reconcile();
    assert.match(String(((await store.get(groups, "ns", "daily"))?.status?.error as Message).message),
      /does not match its VolumeGroupSnapshot source/);
  } finally { await store.close(); }
});

test("snapshot reconciliation retries conflicts from both snapshot APIs", async () => {
  const registry = new ResourceRegistry(), store = new ReconcileConflictStore();
  registerSnapshots(registry);
  const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const snapshots = registry.getByPlural("volumesnapshots", "snapshot.storage.k8s.io", "v1")!;
  try {
    await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
      metadata: { name: "daily", namespace: "ns", uid: "group-uid" }, spec: { source: { selector: {} } } });
    await store.create(snapshots, { apiVersion: snapshots.apiVersion, kind: snapshots.kind,
      metadata: { name: "static", namespace: "ns", uid: "snapshot-uid" },
      spec: { source: { volumeSnapshotContentName: "missing" } } });
    await new SnapshotCommonController(store, registry, async () => {}, true).reconcile();
    assert.deepEqual([...store.conflictedKinds].sort(), ["VolumeGroupSnapshot", "VolumeSnapshot"]);
  } finally { await store.close(); }
});

test("snapshot reconciliation rethrows unexpected API errors", async (context) => {
  for (const kind of ["VolumeGroupSnapshot", "VolumeSnapshot"]) await context.test(kind, async () => {
    const registry = new ResourceRegistry(), store = new ReconcileConflictStore();
    registerSnapshots(registry);
    store.failureReason = "Invalid";
    store.failureKinds = new Set([kind]);
    const groups = registry.getByPlural("volumegroupsnapshots", "groupsnapshot.storage.k8s.io", "v1beta2")!;
    const snapshots = registry.getByPlural("volumesnapshots", "snapshot.storage.k8s.io", "v1")!;
    try {
      await store.create(groups, { apiVersion: groups.apiVersion, kind: groups.kind,
        metadata: { name: "daily", namespace: "ns", uid: "group-uid" }, spec: { source: { selector: {} } } });
      await store.create(snapshots, { apiVersion: snapshots.apiVersion, kind: snapshots.kind,
        metadata: { name: "static", namespace: "ns", uid: "snapshot-uid" },
        spec: { source: { volumeSnapshotContentName: "missing" } } });
      await assert.rejects(new SnapshotCommonController(store, registry, async () => {}, true).reconcile(),
        /changed during reconciliation/);
      assert.deepEqual([...store.conflictedKinds], [kind]);
    } finally { await store.close(); }
  });
});

test("CSI group snapshot reconciliation skips list entries removed concurrently", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  registerSnapshots(registry);
  const contents = registry.getByPlural("volumegroupsnapshotcontents", "groupsnapshot.storage.k8s.io", "v1beta2")!;
  const driver = "example.csi.test";
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true }) as unknown as {
    groupClients: Map<string, object>;
    reconcileCsiVolumeGroupSnapshotContents(resource: ResourceDefinition, entries: KubernetesObject[], signal: AbortSignal): Promise<void>;
  };
  manager.groupClients.set(driver, {});
  try {
    const content = await store.create(contents, { apiVersion: contents.apiVersion, kind: contents.kind,
      metadata: { name: "removed" }, spec: { driver, deletionPolicy: "Retain", source: { volumeHandles: ["volume"] } } });
    await store.delete(contents, undefined, "removed", content.metadata.resourceVersion);
    await manager.reconcileCsiVolumeGroupSnapshotContents(contents, [content], new AbortController().signal);
    assert.equal(await store.get(contents, undefined, "removed"), undefined);
  } finally { await store.close(); }
});

test("group snapshot reconciliation requires its class API and driver service capability", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const manager = new CsiControllerManager(store, registry, { volumeGroupSnapshots: true }) as unknown as {
    identityClients: Map<string, object>;
    getVolumeGroupSnapshotClassForContent(content: KubernetesObject, required: boolean): Promise<KubernetesObject | undefined>;
    getGroupControllerCapabilities(driver: string, client: object, signal: AbortSignal): Promise<Set<string>>;
  };
  const signal = new AbortController().signal;
  try {
    await assert.rejects(manager.getVolumeGroupSnapshotClassForContent({
      apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotContent",
      metadata: { name: "dynamic" }, spec: {},
    }, true), /requires a VolumeGroupSnapshotClass/);
    await assert.rejects(manager.getVolumeGroupSnapshotClassForContent({
      apiVersion: "groupsnapshot.storage.k8s.io/v1beta2", kind: "VolumeGroupSnapshotContent",
      metadata: { name: "classed" }, spec: { volumeGroupSnapshotClassName: "fast" },
    }, true), /VolumeGroupSnapshotClass API is not registered/);

    const driver = "example.csi.test";
    const identity = { getPluginCapabilities: unary(() => ({ capabilities: [] })) };
    manager.identityClients.set(driver, identity);
    await assert.rejects(manager.getGroupControllerCapabilities(driver, {}, signal), /does not advertise GROUP_CONTROLLER_SERVICE/);
  } finally { await store.close(); }
});
