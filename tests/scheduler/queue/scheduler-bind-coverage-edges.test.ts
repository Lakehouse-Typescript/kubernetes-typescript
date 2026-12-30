import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import type { SchedulerProfile } from "../../../src/scheduler/scheduler-config.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreGetOptions } from "../../../src/storage/object-store.js";

interface BindCandidate {
  name: string;
  storageClaims: KubernetesObject[];
  staticBindings: Array<{ claim: KubernetesObject; volume: KubernetesObject }>;
  dynamicResourceClaims: unknown[];
  requested: Map<string, bigint>;
}

interface BindStorageState {
  claimsByKey: Map<string, KubernetesObject>;
  volumesByName: Map<string, KubernetesObject>;
  storageClassesByName: Map<string, KubernetesObject>;
  csiDriversByName: Map<string, KubernetesObject>;
  csiNodesByName: Map<string, KubernetesObject>;
  volumeAttachments: KubernetesObject[];
  capacities: KubernetesObject[];
  assumedVolumeClaims: Map<string, string>;
}

interface SchedulerInternals {
  volumeBindings: { close(): void };
  bind(
    pod: KubernetesObject,
    candidate: BindCandidate,
    usage: Map<string, Map<string, bigint>>,
    storageState: BindStorageState,
    dynamicResourceState: unknown,
    prepareOnly?: boolean,
  ): Promise<boolean>;
}

function pod(name: string, spec: Record<string, unknown> = { containers: [{ name: "app", image: "example" }] }): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" }, spec };
}

function candidate(name = "node"): BindCandidate {
  return { name, storageClaims: [], staticBindings: [], dynamicResourceClaims: [], requested: new Map<string, bigint>() };
}

function storageState(): BindStorageState {
  return {
    claimsByKey: new Map(), volumesByName: new Map(), storageClassesByName: new Map(),
    csiDriversByName: new Map(), csiNodesByName: new Map(), volumeAttachments: [], capacities: [],
    assumedVolumeClaims: new Map(),
  };
}

test("scheduler bind rejects missing, stale and ineligible Pod or node state", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as SchedulerInternals;
  const bind = (current: KubernetesObject, node = "node") => internal.bind(
    current, candidate(node), new Map(), storageState(), {}, true,
  );

  try {
    assert.equal(await bind({ apiVersion: "v1", kind: "Pod", metadata: { namespace: "default" } }), false);
    assert.equal(await bind(pod("missing")), false);

    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "no-spec", namespace: "default" } });
    assert.equal(await bind(pod("no-spec")), false);

    await store.create(pods, pod("assigned", { nodeName: "node", containers: [{ name: "app" }] }));
    assert.equal(await bind(pod("assigned")), false);

    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, pod("unhandled", { schedulerName: "other", containers: [{ name: "app" }] }));
    assert.equal(await bind(pod("unhandled")), false);

    await store.create(pods, pod("node-missing"));
    assert.equal(await bind(pod("node-missing"), "absent-node"), false);

    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "not-ready" },
      status: { conditions: [{ type: "Ready", status: "False" }] } });
    assert.equal(await bind(pod("not-ready"), "not-ready"), false);

    await store.create(pods, pod("ready"));
    assert.equal(await bind(pod("ready")), true);
  } finally {
    await store.close();
  }
});

test("scheduler bind returns when its registry no longer serves Nodes", async () => {
  class MissingNodeRegistry extends ResourceRegistry {
    override getByPlural(plural: string, group?: string, version?: string): ResourceDefinition | undefined {
      if (plural === "nodes") return undefined;
      return super.getByPlural(plural, group, version);
    }
  }
  const registry = new MissingNodeRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as SchedulerInternals;
  try {
    await store.create(pods, pod("unserved-node"));
    assert.equal(await internal.bind(pod("unserved-node"), candidate(), new Map(), storageState(), {}, true), false);
  } finally {
    await store.close();
  }
});

test("scheduler bind rejects volume plans when the PV registry is unavailable", async () => {
  class MissingVolumeRegistry extends ResourceRegistry {
    override getByPlural(plural: string, group?: string, version?: string): ResourceDefinition | undefined {
      if (plural === "persistentvolumes") return undefined;
      return super.getByPlural(plural, group, version);
    }
  }
  const registry = new MissingVolumeRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as SchedulerInternals;
  const podObject = pod("missing-pv-api");
  const state = storageState();
  state.storageClassesByName.set("local", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
    metadata: { name: "local" }, volumeBindingMode: "WaitForFirstConsumer" });

  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, podObject);
    const unbound = await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "unbound", namespace: "default" }, spec: { storageClassName: "local",
        accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
    const staticCandidate = candidate();
    staticCandidate.storageClaims = [unbound];
    staticCandidate.staticBindings = [{ claim: unbound,
      volume: { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" } } }];
    assert.equal(await internal.bind(podObject, staticCandidate, new Map(), state, {}, true), false);

    const bound = await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "bound", namespace: "default" }, spec: { storageClassName: "local", volumeName: "missing-disk",
        accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } },
      status: { phase: "Bound" } });
    await store.update(claims, { ...bound, metadata: { ...bound.metadata,
      annotations: { "pv.kubernetes.io/bind-completed": "yes" } } }, bound.metadata.resourceVersion);
    const boundCandidate = candidate();
    boundCandidate.storageClaims = [(await store.get(claims, "default", "bound"))!];
    assert.equal(await internal.bind(podObject, boundCandidate, new Map(), state, {}, true), false);
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});

test("scheduler bind builds a static claim reference when the PVC has no UID", async () => {
  class NoUidClaimStore extends MemoryObjectStore {
    override async get(resource: ResourceDefinition, namespace: string | undefined, name: string,
      options?: StoreGetOptions): Promise<KubernetesObject | undefined> {
      const object = await super.get(resource, namespace, name, options);
      if (resource.plural !== "persistentvolumeclaims" || object === undefined) return object;
      const metadata = { ...object.metadata };
      delete metadata.uid;
      return { ...object, metadata };
    }
  }
  const registry = new ResourceRegistry(), store = new NoUidClaimStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as SchedulerInternals;
  const podObject = pod("uidless-volume");
  const state = storageState();
  state.storageClassesByName.set("local", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
    metadata: { name: "local" }, volumeBindingMode: "WaitForFirstConsumer" });

  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, podObject);
    const storedClaim = await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "default" }, spec: { storageClassName: "local",
        accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
    const plannedClaim = { ...storedClaim, metadata: { ...storedClaim.metadata, uid: undefined } };
    const volume = await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "disk" }, spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"],
        capacity: { storage: "2Gi" } }, status: { phase: "Available" } });
    const item = candidate();
    item.storageClaims = [plannedClaim];
    item.staticBindings = [{ claim: plannedClaim, volume }];

    assert.equal(await internal.bind(podObject, item, new Map(), state, {}, true), false);
    const reserved = await store.get(volumes, undefined, "disk");
    assert.deepEqual(reserved?.spec?.claimRef, { apiVersion: "v1", kind: "PersistentVolumeClaim", name: "data",
      namespace: "default" });
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});

test("scheduler bind selects a node for delayed claims and rechecks existing selection", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as SchedulerInternals;
  const podObject = pod("claim-pod", { containers: [{ name: "app", image: "example" }],
    volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
  const storage = storageState();
  storage.storageClassesByName.set("delayed", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
    metadata: { name: "delayed" }, volumeBindingMode: "WaitForFirstConsumer" });
  const ephemeralPod = pod("ephemeral-pod", { containers: [{ name: "app", image: "example" }],
    volumes: [{ name: "scratch", ephemeral: { volumeClaimTemplate: { spec: { storageClassName: "delayed" } } } }] });
  ephemeralPod.metadata.uid = "ephemeral-pod-uid";
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, podObject);
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "data", namespace: "default", uid: "claim-uid",
    }, spec: { storageClassName: "delayed" } });

    const plannedClaim = (await store.get(claims, "default", "data"))!;
    const bindingCandidate = candidate();
    bindingCandidate.storageClaims = [plannedClaim];
    assert.equal(await internal.bind(podObject, bindingCandidate, new Map(), storage, {}, true), false);
    assert.equal((await store.get(claims, "default", "data"))?.metadata.annotations?.["volume.kubernetes.io/selected-node"], "node");

    const selectedClaim = (await store.get(claims, "default", "data"))!;
    const alreadySelected = candidate();
    alreadySelected.storageClaims = [selectedClaim];
    const selectedStorage = storageState();
    selectedStorage.storageClassesByName.set("delayed", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
      metadata: { name: "delayed" }, volumeBindingMode: "WaitForFirstConsumer" });
    assert.equal(await internal.bind(podObject, alreadySelected, new Map(), selectedStorage, {}, true), false);
    assert.equal(selectedStorage.claimsByKey.get("default/data")?.metadata.name, "data");

    const moved = { ...selectedClaim, metadata: { ...selectedClaim.metadata,
      annotations: { "volume.kubernetes.io/selected-node": "other-node" } } };
    await store.update(claims, moved, selectedClaim.metadata.resourceVersion);
    assert.equal(await internal.bind(podObject, alreadySelected, new Map(), selectedStorage, {}, true), false);

    const immediate = { ...moved, metadata: { ...moved.metadata, annotations: undefined },
      spec: { storageClassName: "immediate" } };
    const current = await store.get(claims, "default", "data");
    assert.ok(current);
    await store.update(claims, { ...immediate, metadata: { ...immediate.metadata, resourceVersion: current.metadata.resourceVersion } },
      current.metadata.resourceVersion);
    assert.equal(await internal.bind(podObject, alreadySelected, new Map(), storageState(), {}, true), false);

    await store.create(pods, ephemeralPod);
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "ephemeral-pod-scratch", namespace: "default", uid: "ephemeral-claim-uid",
    }, spec: { storageClassName: "delayed" } });
    const ephemeralClaim = (await store.get(claims, "default", "ephemeral-pod-scratch"))!;
    const ephemeralCandidate = candidate();
    ephemeralCandidate.storageClaims = [ephemeralClaim];
    const delayedStorage = storageState();
    delayedStorage.storageClassesByName.set("delayed", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
      metadata: { name: "delayed" }, volumeBindingMode: "WaitForFirstConsumer" });
    assert.equal(await internal.bind(ephemeralPod, ephemeralCandidate, new Map(), delayedStorage, {}, true), false);

    const ownedClaim = { ...ephemeralClaim, metadata: { ...ephemeralClaim.metadata,
      ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "ephemeral-pod", uid: "ephemeral-pod-uid", controller: true }] } };
    await store.update(claims, ownedClaim, ephemeralClaim.metadata.resourceVersion);
    assert.equal(await internal.bind(ephemeralPod, ephemeralCandidate, new Map(), delayedStorage, {}, true), false);
  } finally {
    await internal.bind(podObject, candidate(), new Map(), storageState(), {}, true);
    await internal.bind(ephemeralPod, candidate(), new Map(), storageState(), {}, true);
    internal.volumeBindings.close();
    await store.close();
  }
});

test("scheduler bind reconciles static and fully bound persistent volumes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as SchedulerInternals;
  const podObject = pod("static-volume");
  const state = storageState();
  state.storageClassesByName.set("local", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
    metadata: { name: "local" }, volumeBindingMode: "WaitForFirstConsumer" });

  const storedClaim = (name: string, uid = `${name}-uid`) => store.create(claims, {
    apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name, namespace: "default", uid },
    spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } },
  });
  const storedVolume = (name: string, claimRef?: Record<string, unknown>, phase = "Available") => store.create(volumes, {
    apiVersion: "v1", kind: "PersistentVolume", metadata: { name },
    spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], capacity: { storage: "2Gi" },
      ...(claimRef === undefined ? {} : { claimRef }) },
    status: { phase },
  });
  const bindClaim = (claim: KubernetesObject, volume: KubernetesObject, storage = state) => {
    const item = candidate();
    item.storageClaims = [claim];
    item.staticBindings = [{ claim, volume }];
    return internal.bind(podObject, item, new Map(), storage, {}, true);
  };

  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, podObject);

    const unbound = await storedClaim("unbound");
    const available = await storedVolume("available");
    assert.equal(await bindClaim(unbound, available), false);
    const reserved = await store.get(volumes, undefined, "available");
    assert.deepEqual(reserved?.spec?.claimRef, { apiVersion: "v1", kind: "PersistentVolumeClaim", name: "unbound",
      namespace: "default", uid: "unbound-uid" });
    assert.equal(reserved?.metadata.annotations?.["pv.kubernetes.io/bound-by-controller"], "yes");
    assert.equal(state.assumedVolumeClaims.get("available"), "default/unbound");

    const exact = await storedClaim("exact");
    const alreadyReserved = await storedVolume("already-reserved", { name: "exact", namespace: "default", uid: "exact-uid" });
    assert.equal(await bindClaim(exact, alreadyReserved), false);
    assert.equal((await store.get(volumes, undefined, "already-reserved"))?.metadata.resourceVersion,
      alreadyReserved.metadata.resourceVersion);

    const namedUnbound = await storedClaim("named-unbound");
    await store.update(claims, { ...namedUnbound, spec: { ...namedUnbound.spec, volumeName: "pinned" } },
      namedUnbound.metadata.resourceVersion);
    assert.equal(await bindClaim((await store.get(claims, "default", "named-unbound"))!,
      { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pinned" } }), false);

    const missingBound = await storedClaim("missing-bound");
    await store.update(claims, { ...missingBound,
      metadata: { ...missingBound.metadata, annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { ...missingBound.spec, volumeName: "not-present" }, status: { phase: "Bound" } },
    missingBound.metadata.resourceVersion);
    const missingBoundClaim = (await store.get(claims, "default", "missing-bound"))!;
    const missingBoundCandidate = candidate();
    missingBoundCandidate.storageClaims = [missingBoundClaim];
    assert.equal(await internal.bind(podObject, missingBoundCandidate, new Map(), state, {}, true), false);

    const affinityBound = await storedClaim("affinity-bound");
    await store.update(claims, { ...affinityBound,
      metadata: { ...affinityBound.metadata, annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { ...affinityBound.spec, volumeName: "affinity-disk" }, status: { phase: "Bound" } },
    affinityBound.metadata.resourceVersion);
    const boundAffinityVolume = await storedVolume("affinity-disk", {
      name: "affinity-bound", namespace: "default", uid: "affinity-bound-uid",
    }, "Bound");
    await store.update(volumes, { ...boundAffinityVolume, spec: { ...boundAffinityVolume.spec,
      nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [
        { key: "zone", operator: "In", values: ["east"] },
      ] }] } } } }, boundAffinityVolume.metadata.resourceVersion);
    const affinityBoundCandidate = candidate();
    affinityBoundCandidate.storageClaims = [(await store.get(claims, "default", "affinity-bound"))!];
    assert.equal(await internal.bind(podObject, affinityBoundCandidate, new Map(), state, {}, true), false);

    const unavailable = await storedClaim("unavailable");
    assert.equal(await bindClaim(unavailable, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "absent" } }), false);
    const unnamed = await storedClaim("unnamed-volume");
    assert.equal(await bindClaim(unnamed, { apiVersion: "v1", kind: "PersistentVolume", metadata: {} }), false);

    const claimedElsewhere = await storedClaim("elsewhere");
    const sharedVolume = await storedVolume("shared");
    const otherClaim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "other", namespace: "default" }, spec: { volumeName: "shared" } };
    const reservedByAnother = storageState();
    reservedByAnother.storageClassesByName = state.storageClassesByName;
    reservedByAnother.claimsByKey.set("default/other", otherClaim);
    assert.equal(await bindClaim(claimedElsewhere, sharedVolume, reservedByAnother), false);

    const completed = await storedClaim("completed");
    await store.update(claims, { ...completed,
      metadata: { ...completed.metadata, annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { ...completed.spec, volumeName: "completed-volume" }, status: { phase: "Bound" } }, completed.metadata.resourceVersion);
    await storedVolume("completed-volume", { name: "completed", namespace: "default", uid: "completed-uid" }, "Bound");
    const completedClaim = (await store.get(claims, "default", "completed"))!;
    const completedCandidate = candidate();
    completedCandidate.storageClaims = [completedClaim];
    assert.equal(await internal.bind(podObject, completedCandidate, new Map(), state, {}, true), true);
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});

test("scheduler bind commits an eligible Pod and records node usage", async () => {
  class FailingEventStore extends MemoryObjectStore {
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.kind === "Event") throw new Error("synthetic scheduler event write failure");
      return super.create(resource, object);
    }
  }
  const registry = new ResourceRegistry(), store = new FailingEventStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const reportedErrors: unknown[] = [];
  const scheduler = new DefaultScheduler(store, registry, { onError: (error) => reportedErrors.push(error) });
  const internal = scheduler as unknown as SchedulerInternals;
  const podObject = pod("committed", { containers: [{ name: "app", image: "example" }] });
  podObject.metadata.uid = "committed-uid";
  const usage = new Map<string, Map<string, bigint>>();
  const bindingCandidate = candidate();
  bindingCandidate.requested.set("cpu", 250n);

  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node", uid: "node-uid" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, podObject);

    assert.equal(await internal.bind(podObject, bindingCandidate, usage, storageState(), {}, false), true);
    assert.equal((await store.get(pods, "default", "committed"))?.spec?.nodeName, "node");
    assert.equal(usage.get("node")?.get("cpu"), 250n);

    const secondPod = pod("committed-again");
    secondPod.metadata.uid = "committed-again-uid";
    await store.create(pods, secondPod);
    const secondCandidate = candidate();
    secondCandidate.requested.set("cpu", 50n);
    assert.equal(await internal.bind(secondPod, secondCandidate, usage, storageState(), {}, false), true);
    assert.equal(usage.get("node")?.get("cpu"), 300n);
    assert.equal(reportedErrors.length, 2);
    assert.ok(reportedErrors.every((error) => error instanceof Error));
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});

test("scheduler bind uses the default namespace for an incomplete Pod identity", async () => {
  class DefaultNamespacePodStore extends MemoryObjectStore {
    override get(resource: ResourceDefinition, namespace: string | undefined, name: string,
      options?: StoreGetOptions): Promise<KubernetesObject | undefined> {
      return super.get(resource, resource.plural === "pods" && namespace === undefined ? "default" : namespace,
        name, options);
    }
  }
  const registry = new ResourceRegistry(), store = new DefaultNamespacePodStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as SchedulerInternals;
  const incoming = pod("namespace-fallback");
  delete incoming.metadata.namespace;
  const usage = new Map<string, Map<string, bigint>>();

  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    const stored = pod("namespace-fallback");
    stored.metadata.uid = "namespace-fallback-uid";
    await store.create(pods, stored);

    assert.equal(await internal.bind(incoming, candidate(), usage, storageState(), {}, false), true);
    assert.equal((await store.get(pods, "default", "namespace-fallback"))?.spec?.nodeName, "node");
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});

test("scheduler bind checks planned claim identity before selecting a node", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as SchedulerInternals;
  const podObject = pod("claim-guards");
  const run = (plannedClaim: KubernetesObject, state = storageState()) => {
    const item = candidate();
    item.storageClaims = [plannedClaim];
    return internal.bind(podObject, item, new Map(), state, {}, true);
  };
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, podObject);

    assert.equal(await run({ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "missing-namespace" } }), false);
    assert.equal(await run({ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "not-created", namespace: "default",
    } }), false);

    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "deleting", namespace: "default", uid: "deleting", deletionTimestamp: new Date().toISOString(),
    }, spec: { storageClassName: "slow" } });
    assert.equal(await run({ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "deleting", namespace: "default", uid: "deleting",
    } }), false);

    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "uid-change", namespace: "default", uid: "current",
    }, spec: { storageClassName: "slow" } });
    assert.equal(await run({ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "uid-change", namespace: "default", uid: "planned",
    } }), false);

    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "missing-spec", namespace: "default", uid: "missing-spec",
      annotations: { "volume.beta.kubernetes.io/storage-class": "slow" },
    } });
    const delayed = storageState();
    delayed.storageClassesByName.set("slow", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
      metadata: { name: "slow" }, volumeBindingMode: "WaitForFirstConsumer" });
    assert.equal(await run({ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "missing-spec", namespace: "default", uid: "missing-spec",
    } }, delayed), false);

    const profileMap = (scheduler as unknown as { profiles: Map<string, SchedulerProfile> }).profiles;
    const profile = profileMap.get("default-scheduler");
    assert.ok(profile?.plugins);
    profile.plugins = { ...profile.plugins,
      preBind: profile.plugins.preBind.filter((plugin) => plugin.name !== "VolumeBinding") };
    assert.equal(await run({ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "plugin-disabled", namespace: "default",
    } }), true);
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});
