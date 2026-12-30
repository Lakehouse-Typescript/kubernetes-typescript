import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resource = (plural: string, group = "") => registry.getByPlural(plural, group, "v1")!;
  const pods = resource("pods"), nodes = resource("nodes"), namespaces = resource("namespaces");
  const claims = resource("persistentvolumeclaims"), volumes = resource("persistentvolumes");
  const classes = resource("storageclasses", "storage.k8s.io"), drivers = resource("csidrivers", "storage.k8s.io");
  const capacities = resource("csistoragecapacities", "storage.k8s.io");
  const scheduler = new DefaultScheduler(store, registry) as unknown as {
    reconcile(): Promise<void>;
    volumeBindings: { close(): void };
  };
  const node = (name: string, zone: string) => store.create(nodes, { apiVersion: "v1", kind: "Node",
    metadata: { name, labels: { zone, "kubernetes.io/hostname": name } },
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  const pod = (name: string, spec: Record<string, unknown> = {}, namespace = "app", labels: Record<string, string> = {}) =>
    store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace, uid: name, labels },
      spec: { containers: [{ name: "app", image: "example" }], ...spec } });
  const getPod = (name: string, namespace = "app") => store.get(pods, namespace, name);
  const close = async () => { scheduler.volumeBindings.close(); await store.close(); };
  return { store, pods, nodes, namespaces, claims, volumes, classes, drivers, capacities, scheduler, node, pod, getPod, close };
}

test("scheduler selects a topology with sufficient CSI capacity before binding a Pod", async () => {
  const f = fixture();
  try {
    await f.node("east-node", "east"); await f.node("west-node", "west");
    await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
      provisioner: "example.csi.test", volumeBindingMode: "WaitForFirstConsumer",
      allowedTopologies: [{ matchLabelExpressions: [{ key: "zone", values: ["east"] }] }] });
    await f.store.create(f.drivers, { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver",
      metadata: { name: "example.csi.test" }, spec: { storageCapacity: true } });
    const capacity = (name: string, size: string) => f.store.create(f.capacities, { apiVersion: "storage.k8s.io/v1",
      kind: "CSIStorageCapacity", metadata: { name, namespace: "storage" }, storageClassName: "fast", capacity: size,
      nodeTopology: { matchLabels: { zone: name } } });
    const east = await capacity("east", "1Gi"); await capacity("west", "8Gi");
    const claim = await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "app", uid: "claim-uid" }, spec: { storageClassName: "fast",
        accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "2Gi" } } } });
    await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
    assert.equal((await f.store.get(f.claims, "app", "data"))?.metadata.annotations, undefined);
    await f.store.update(f.capacities, { ...east, capacity: "4Gi" }, east.metadata.resourceVersion);
    await f.scheduler.reconcile();
    const selected = await f.store.get(f.claims, "app", "data");
    assert.equal(selected?.metadata.annotations?.["volume.kubernetes.io/selected-node"], "east-node");
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
    await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
      spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"], capacity: { storage: "2Gi" },
        claimRef: { name: "data", namespace: "app", uid: "claim-uid" },
        nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] }] } } },
      status: { phase: "Bound" } });
    await f.store.update(f.claims, { ...selected!, metadata: { ...selected!.metadata,
      annotations: { ...selected!.metadata.annotations, "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { ...claim.spec, volumeName: "disk" }, status: { phase: "Bound" } }, selected!.metadata.resourceVersion);
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, "east-node");
  } finally { await f.close(); }
});

test("dynamic storage topology and CSI capacity selectors filter malformed requirements", async () => {
  const scenarios: Array<{
    name: string;
    allowedTopologies?: unknown;
    capacityNodeTopology?: unknown;
    omitCapacityNodeTopology?: boolean;
    matches: boolean;
  }> = [
    { name: "unconfigured", matches: true },
    { name: "null-list", allowedTopologies: null, matches: true },
    { name: "empty", allowedTopologies: [], matches: true },
    { name: "invalid-list", allowedTopologies: {}, matches: false },
    { name: "invalid-term", allowedTopologies: [null], matches: false },
    { name: "invalid-requirement", allowedTopologies: [{ matchLabelExpressions: [null] }], matches: false },
    { name: "empty-values", allowedTopologies: [{ matchLabelExpressions: [{ key: "zone", values: [] }] }], matches: false },
    { name: "missing-node-key", allowedTopologies: [{ matchLabelExpressions: [{ key: "rack", values: ["east"] }] }], matches: false },
    { name: "invalid-requirement-list", allowedTopologies: [{ matchLabelExpressions: "invalid" }], matches: true },
    { name: "matching-requirement", allowedTopologies: [{ matchLabelExpressions: [{ key: "zone", values: ["east"] }] }], matches: true },
    { name: "mismatched-requirement", allowedTopologies: [{ matchLabelExpressions: [{ key: "zone", values: ["west"] }] }], matches: false },
    { name: "capacity selector absent", omitCapacityNodeTopology: true, matches: false },
    { name: "capacity selector empty", capacityNodeTopology: {}, matches: true },
    { name: "capacity selector null", capacityNodeTopology: null, matches: false },
    { name: "capacity selector primitive", capacityNodeTopology: "zone=east", matches: false },
    { name: "capacity selector malformed match labels", capacityNodeTopology: { matchLabels: [] }, matches: false },
    { name: "capacity selector mismatches labels", capacityNodeTopology: { matchLabels: { zone: "west" } }, matches: false },
    { name: "capacity selector malformed expressions", capacityNodeTopology: { matchExpressions: "invalid" }, matches: false },
    { name: "capacity selector missing expression key", capacityNodeTopology: { matchExpressions: [{ operator: "In", values: ["east"] }] }, matches: false },
    { name: "capacity selector matches expression", capacityNodeTopology: { matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] }, matches: true },
    { name: "capacity selector rejects missing expression value", capacityNodeTopology: { matchExpressions: [{ key: "rack", operator: "Exists" }] }, matches: false },
  ];

  for (const scenario of scenarios) {
    const f = fixture();
    try {
      await f.node("east-node", "east");
      await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
        metadata: { name: "fast" }, provisioner: "example.csi.test", volumeBindingMode: "WaitForFirstConsumer",
        ...(scenario.allowedTopologies === undefined ? {} : { allowedTopologies: scenario.allowedTopologies }) });
      await f.store.create(f.drivers, { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver",
        metadata: { name: "example.csi.test" }, spec: { storageCapacity: true } });
      await f.store.create(f.capacities, { apiVersion: "storage.k8s.io/v1", kind: "CSIStorageCapacity",
        metadata: { name: "east", namespace: "storage" }, storageClassName: "fast", capacity: "2Gi",
        ...(scenario.omitCapacityNodeTopology ? {} : {
          nodeTopology: Object.hasOwn(scenario, "capacityNodeTopology")
            ? scenario.capacityNodeTopology
            : { matchLabels: { zone: "east" } },
        }) });
      await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
        metadata: { name: "data", namespace: "app", uid: "claim" }, spec: { storageClassName: "fast",
          accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
      await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });

      await f.scheduler.reconcile();

      assert.equal((await f.store.get(f.claims, "app", "data"))?.metadata.annotations?.["volume.kubernetes.io/selected-node"],
        scenario.matches ? "east-node" : undefined, scenario.name);
    } finally {
      await f.close();
    }
  }
});

test("scheduler rejects conflicting topology parameters on a migrated StorageClass", async () => {
  const f = fixture();
  try {
    await f.node("east-node", "east");
    await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
      metadata: { name: "legacy-fast" }, provisioner: "kubernetes.io/aws-ebs",
      volumeBindingMode: "WaitForFirstConsumer", parameters: { zone: "east", zones: "east,west" } });
    await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "app" }, spec: { storageClassName: "legacy-fast",
        resources: { requests: { storage: "1Gi" } } } });
    await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });

    await f.scheduler.reconcile();

    assert.equal((await f.store.get(f.claims, "app", "data"))?.metadata.annotations, undefined);
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
  } finally {
    await f.close();
  }
});

test("CSI storage capacity gates invalid requests and mismatched capacity records", async () => {
  const scenarios = [
    { name: "driver does not advertise capacity", driverStorageCapacity: false, request: "1Gi",
      capacityClassName: undefined, capacity: undefined, maximumVolumeSize: undefined, selectedNode: "east-node" },
    { name: "invalid requested size", driverStorageCapacity: true, request: "invalid-size",
      capacityClassName: "fast", capacity: "2Gi", maximumVolumeSize: undefined, selectedNode: undefined },
    { name: "capacity belongs to another StorageClass", driverStorageCapacity: true, request: "1Gi",
      capacityClassName: "other", capacity: "2Gi", maximumVolumeSize: undefined, selectedNode: undefined },
    { name: "capacity has an invalid size", driverStorageCapacity: true, request: "1Gi",
      capacityClassName: "fast", capacity: "invalid-size", maximumVolumeSize: undefined, selectedNode: undefined },
    { name: "maximum size is available while current capacity is malformed", driverStorageCapacity: true, request: "1Gi",
      capacityClassName: "fast", capacity: "invalid-size", maximumVolumeSize: "2Gi", selectedNode: "east-node" },
  ] as const;

  for (const scenario of scenarios) {
    const f = fixture();
    try {
      await f.node("east-node", "east");
      await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
        metadata: { name: "fast" }, provisioner: "example.csi.test", volumeBindingMode: "WaitForFirstConsumer" });
      await f.store.create(f.drivers, { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver",
        metadata: { name: "example.csi.test" }, spec: { storageCapacity: scenario.driverStorageCapacity } });
      if (scenario.capacityClassName !== undefined) {
        await f.store.create(f.capacities, { apiVersion: "storage.k8s.io/v1", kind: "CSIStorageCapacity",
          metadata: { name: "capacity", namespace: "storage" }, storageClassName: scenario.capacityClassName,
          capacity: scenario.capacity,
          ...(scenario.maximumVolumeSize === undefined ? {} : { maximumVolumeSize: scenario.maximumVolumeSize }),
          nodeTopology: { matchLabels: { zone: "east" } } });
      }
      await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
        metadata: { name: "data", namespace: "app" }, spec: { storageClassName: "fast",
          resources: { requests: { storage: scenario.request } } } });
      await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });

      await f.scheduler.reconcile();

      assert.equal((await f.store.get(f.claims, "app", "data"))?.metadata.annotations?.["volume.kubernetes.io/selected-node"],
        scenario.selectedNode, scenario.name);
      assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined, scenario.name);
    } finally {
      await f.close();
    }
  }
});

test("scheduler reserves matching static volumes and waits for the claim to bind", async () => {
  const f = fixture();
  try {
    await f.node("east-node", "east"); await f.node("west-node", "west");
    await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "local" },
      provisioner: "kubernetes.io/no-provisioner", volumeBindingMode: "WaitForFirstConsumer" });
    const claim = await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "app", uid: "claim-uid" }, spec: { storageClassName: "local",
        accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "2Gi" } } } });
    await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "east-disk" },
      spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], capacity: { storage: "3Gi" },
        nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [{ key: "zone", operator: "In", values: ["east"] }] }] } } },
      status: { phase: "Available" } });
    await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
    await f.scheduler.reconcile();
    const volume = await f.store.get(f.volumes, undefined, "east-disk");
    assert.equal((volume?.spec?.claimRef as { uid: string }).uid, "claim-uid");
    assert.equal(volume?.metadata.annotations?.["pv.kubernetes.io/bound-by-controller"], "yes");
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
    await f.store.update(f.claims, { ...claim, metadata: { ...claim.metadata,
      annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { ...claim.spec, volumeName: "east-disk" }, status: { phase: "Bound" } }, claim.metadata.resourceVersion);
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, "east-node");
  } finally { await f.close(); }
});

test("scheduler assigns distinct static volumes to each claim in a Pod", async () => {
  const f = fixture();
  const claim = (name: string, storage: string) => f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name, namespace: "app", uid: name }, spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"],
      resources: { requests: { storage } } } });
  const volume = (name: string, storage: string) => f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume",
    metadata: { name }, spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], capacity: { storage } },
    status: { phase: "Available" } });
  try {
    await f.node("node", "east");
    await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "local" },
      provisioner: "kubernetes.io/no-provisioner", volumeBindingMode: "WaitForFirstConsumer" });
    await claim("small", "1Gi"); await claim("large", "2Gi");
    await volume("large-disk", "3Gi");
    await f.pod("consumer", { volumes: ["large", "small"].map((name) => ({ name, persistentVolumeClaim: { claimName: name } })) });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
    assert.equal((await f.store.get(f.volumes, undefined, "large-disk"))?.spec?.claimRef, undefined);
    await volume("small-disk", "1Gi");
    await f.scheduler.reconcile();
    assert.equal(((await f.store.get(f.volumes, undefined, "small-disk"))?.spec?.claimRef as { name: string }).name, "small");
    assert.equal(((await f.store.get(f.volumes, undefined, "large-disk"))?.spec?.claimRef as { name: string }).name, "large");
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
  } finally { await f.close(); }
});

test("scheduler prefers a pre-bound volume over a smaller available volume", async () => {
  const f = fixture();
  try {
    await f.node("node", "east");
    await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "local" },
      provisioner: "kubernetes.io/no-provisioner", volumeBindingMode: "WaitForFirstConsumer" });
    const claim = await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "app", uid: "claim" }, spec: { storageClassName: "local",
        accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
    const volume = (name: string, storage: string, reserved = false) => f.store.create(f.volumes, {
      apiVersion: "v1", kind: "PersistentVolume", metadata: { name }, spec: { storageClassName: "local",
        accessModes: ["ReadWriteOnce"], capacity: { storage },
        ...(reserved ? { claimRef: { name: "data", namespace: "app", uid: "claim" } } : {}) }, status: { phase: "Available" },
    });
    await volume("small", "2Gi");
    await volume("reserved", "5Gi", true);
    await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
    await f.scheduler.reconcile();
    assert.equal((await f.store.get(f.volumes, undefined, "small"))?.spec?.claimRef, undefined);
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
    await f.store.update(f.claims, { ...claim, metadata: { ...claim.metadata, annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { ...claim.spec, volumeName: "reserved" }, status: { phase: "Bound" } }, claim.metadata.resourceVersion);
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, "node");
  } finally { await f.close(); }
});

test("scheduler chooses the smallest matching volume and uses names to break capacity ties", async () => {
  const scenarios = [
    { volumes: [["large", "3Gi"], ["small", "1Gi"]], selected: "small" },
    { volumes: [["a-small", "1Gi"], ["z-large", "3Gi"]], selected: "a-small" },
    { volumes: [["z-disk", "2Gi"], ["a-disk", "2Gi"]], selected: "a-disk" },
  ] as const;
  for (const scenario of scenarios) {
    const f = fixture();
    try {
      await f.node("node", "east");
      await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
        metadata: { name: "local" }, provisioner: "kubernetes.io/no-provisioner", volumeBindingMode: "WaitForFirstConsumer" });
      await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
        metadata: { name: "data", namespace: "app", uid: "claim" },
        spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
      for (const [name, storage] of scenario.volumes) {
        await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name },
          spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], capacity: { storage } },
          status: { phase: "Available" } });
      }
      await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });

      await f.scheduler.reconcile();

      const selected = await f.store.get(f.volumes, undefined, scenario.selected);
      assert.equal((selected?.spec?.claimRef as { uid: string } | undefined)?.uid, "claim", scenario.selected);
      for (const [name] of scenario.volumes) {
        if (name !== scenario.selected) assert.equal((await f.store.get(f.volumes, undefined, name))?.spec?.claimRef, undefined, name);
      }
    } finally { await f.close(); }
  }
});

test("scheduler waits for an ephemeral claim owned by the current Pod", async () => {
  const f = fixture();
  try {
    await f.node("node", "east");
    await f.pod("consumer", { volumes: [{ name: "scratch", ephemeral: { volumeClaimTemplate: {} } }] });
    const claim = await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "consumer-scratch", namespace: "app", uid: "claim", ownerReferences: [
        { apiVersion: "v1", kind: "Pod", name: "consumer", uid: "old", controller: true },
      ], annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { volumeName: "disk", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } },
      status: { phase: "Bound" } });
    await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
      spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"],
        claimRef: { name: "consumer-scratch", namespace: "app", uid: "claim" } }, status: { phase: "Bound" } });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
    const updated = structuredClone(claim);
    updated.metadata.ownerReferences![0]!.uid = "consumer";
    await f.store.update(f.claims, updated, claim.metadata.resourceVersion);
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, "node");
  } finally { await f.close(); }
});

test("scheduler waits for default storage class assignment before selecting a node", async () => {
  for (const defaultAnnotation of [
    "storageclass.kubernetes.io/is-default-class",
    "storageclass.beta.kubernetes.io/is-default-class",
  ]) {
    const f = fixture();
    try {
      await f.node("node", "east");
      await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast",
        annotations: { [defaultAnnotation]: "true" } },
        provisioner: "example.csi.test", volumeBindingMode: "WaitForFirstConsumer" });
      const claim = await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
        metadata: { name: "data", namespace: "app", uid: "claim" }, spec: { accessModes: ["ReadWriteOnce"],
          resources: { requests: { storage: "1Gi" } } } });
      await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
      await f.scheduler.reconcile();
      assert.equal((await f.store.get(f.claims, "app", "data"))?.metadata.annotations, undefined, defaultAnnotation);
      assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined, defaultAnnotation);
      await f.store.update(f.claims, { ...claim, spec: { ...claim.spec, storageClassName: "fast" } }, claim.metadata.resourceVersion);
      await f.scheduler.reconcile();
      assert.equal((await f.store.get(f.claims, "app", "data"))?.metadata.annotations?.["volume.kubernetes.io/selected-node"],
        "node", defaultAnnotation);
    } finally { await f.close(); }
  }
});

test("scheduler waits while a claim is deleting, incompletely pre-bound, or immediately provisioned", async () => {
  const cases = [
    {
      name: "deleting",
      bindingMode: "WaitForFirstConsumer",
      claimMetadata: { deletionTimestamp: "2026-12-22T00:00:00Z" },
      claimSpec: {},
    },
    {
      name: "incomplete-prebind",
      bindingMode: "WaitForFirstConsumer",
      claimMetadata: {},
      claimSpec: { volumeName: "not-yet-bound" },
    },
    {
      name: "immediate",
      bindingMode: "Immediate",
      claimMetadata: {},
      claimSpec: {},
    },
  ] as const;

  for (const scenario of cases) {
    const f = fixture();
    try {
      await f.node("node", "east");
      await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
        metadata: { name: "fast" }, provisioner: "example.csi.test", volumeBindingMode: scenario.bindingMode });
      await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
        metadata: { name: "data", namespace: "app", uid: scenario.name, ...scenario.claimMetadata },
        spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"],
          resources: { requests: { storage: "1Gi" } }, ...scenario.claimSpec } });
      await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });

      await f.scheduler.reconcile();
      assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined, scenario.name);
    } finally { await f.close(); }
  }
});

test("scheduler respects selected nodes and CSI maximum volume size", async () => {
  const f = fixture();
  try {
    await f.node("east-node", "east"); await f.node("west-node", "west");
    await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
      provisioner: "example.csi.test", volumeBindingMode: "WaitForFirstConsumer",
      allowedTopologies: [{ matchLabelExpressions: [{ key: "zone", values: ["east"] }] }] });
    await f.store.create(f.drivers, { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver",
      metadata: { name: "example.csi.test" }, spec: { storageCapacity: true } });
    const capacity = await f.store.create(f.capacities, { apiVersion: "storage.k8s.io/v1", kind: "CSIStorageCapacity",
      metadata: { name: "east", namespace: "storage" }, storageClassName: "fast", capacity: "10Gi", maximumVolumeSize: "1Gi",
      nodeTopology: { matchLabels: { zone: "east" } } });
    const claim = await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "data", namespace: "app", uid: "claim", annotations: { "volume.kubernetes.io/selected-node": "west-node" },
    }, spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "2Gi" } } } });
    await f.pod("consumer", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
    await f.store.update(f.claims, { ...claim, metadata: { ...claim.metadata,
      annotations: { "volume.kubernetes.io/selected-node": "east-node" } } }, claim.metadata.resourceVersion);
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("consumer"))?.spec?.nodeName, undefined);
    await f.store.update(f.capacities, { ...capacity, maximumVolumeSize: "3Gi" }, capacity.metadata.resourceVersion);
    await f.scheduler.reconcile();
    assert.equal((await f.store.get(f.claims, "app", "data"))?.metadata.annotations?.["volume.kubernetes.io/selected-node"], "east-node");
  } finally { await f.close(); }
});

test("a Pod waiting for its volume reserves node resources until it is removed", async () => {
  const f = fixture();
  try {
    await f.node("node", "east");
    await f.store.create(f.classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
      provisioner: "example.csi.test", volumeBindingMode: "WaitForFirstConsumer" });
    await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "app", uid: "claim" },
      spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
    const container = (cpu: string) => [{ name: "app", image: "app", resources: { requests: { cpu } } }];
    const waiting = await f.pod("first", { priority: 100, containers: container("3"),
      volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
    await f.pod("second", { priority: 10, containers: container("2") });
    await f.scheduler.reconcile();
    assert.equal((await f.store.get(f.claims, "app", "data"))?.metadata.annotations?.["volume.kubernetes.io/selected-node"], "node");
    assert.equal((await f.getPod("first"))?.spec?.nodeName, undefined);
    assert.equal((await f.getPod("second"))?.spec?.nodeName, undefined);
    await f.store.delete(f.pods, "app", "first", waiting.metadata.resourceVersion);
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("second"))?.spec?.nodeName, "node");
  } finally { await f.close(); }
});

test("scheduler evaluates cross-namespace affinity, anti-affinity and preferred placement", async () => {
  const f = fixture();
  const term = (app: string) => ({ topologyKey: "zone", labelSelector: { matchLabels: { app } },
    namespaceSelector: { matchLabels: { team: "backend" } }, matchLabelKeys: ["tenant"] });
  try {
    await f.node("east-node", "east"); await f.node("west-node", "west");
    for (const [name, team] of [["database", "backend"], ["app", "frontend"]] as const) {
      await f.store.create(f.namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name, labels: { team } } });
    }
    await f.pod("db", { nodeName: "east-node" }, "database", { app: "db", tenant: "one" });
    await f.pod("other-db", { nodeName: "west-node" }, "database", { app: "db", tenant: "two" });
    const affinity = (kind: string, required: boolean) => ({ [kind]: required
      ? { requiredDuringSchedulingIgnoredDuringExecution: [term("db")] }
      : { preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 80, podAffinityTerm: term("db") }] } });
    await f.pod("required", { affinity: affinity("podAffinity", true) }, "app", { tenant: "one" });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("required"))?.spec?.nodeName, "east-node");
    await f.pod("avoid", { affinity: affinity("podAntiAffinity", true) }, "app", { tenant: "one" });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("avoid"))?.spec?.nodeName, "west-node");
    await f.pod("preferred", { affinity: affinity("podAffinity", false) }, "app", { tenant: "one" });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("preferred"))?.spec?.nodeName, "east-node");
    const existingAnti: KubernetesObject = await f.pod("reserved", { nodeName: "east-node", affinity: { podAntiAffinity: {
      requiredDuringSchedulingIgnoredDuringExecution: [{ topologyKey: "zone", labelSelector: { matchLabels: { app: "isolated" } }, namespaces: ["app"] }],
    } } }, "database");
    assert.ok(existingAnti);
    await f.pod("isolated", {}, "app", { app: "isolated" });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("isolated"))?.spec?.nodeName, "west-node");
  } finally { await f.close(); }
});

test("scheduler affinity filters mismatch label keys and permits the first self-matching Pod", async () => {
  const f = fixture();
  try {
    await f.node("east-node", "east"); await f.node("west-node", "west");
    await f.pod("db-same-tenant", { nodeName: "east-node" }, "app", { app: "db", tenant: "one" });
    await f.pod("db-other-tenant", { nodeName: "west-node" }, "app", { app: "db", tenant: "two" });
    const mismatchTerm = { topologyKey: "zone", labelSelector: { matchLabels: { app: "db" } }, mismatchLabelKeys: ["tenant"] };
    await f.pod("mismatch", { affinity: { podAffinity: {
      requiredDuringSchedulingIgnoredDuringExecution: [mismatchTerm],
    } } }, "app", { app: "client", tenant: "one" });
    await f.pod("first-self-match", { affinity: { podAffinity: {
      requiredDuringSchedulingIgnoredDuringExecution: [{
        topologyKey: "zone", labelSelector: { matchLabels: { app: "first-self" } },
      }],
    } } }, "app", { app: "first-self" });
    await f.scheduler.reconcile();
    assert.equal((await f.getPod("mismatch"))?.spec?.nodeName, "west-node");
    assert.ok(["east-node", "west-node"].includes(String((await f.getPod("first-self-match"))?.spec?.nodeName)));
  } finally { await f.close(); }
});
