import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { PersistentVolumeController } from "../../../src/cluster/persistent-volume-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Fields = Record<string, unknown>;

const registry = new ResourceRegistry();
const resourceOf = ({ apiVersion, kind }: KubernetesObject) => registry.getByKind(kind, apiVersion.includes("/") ? apiVersion.split("/")[0] : "")!;
const volumes = registry.getByPlural("persistentvolumes")!, claims = registry.getByPlural("persistentvolumeclaims")!;
const classes = registry.getByPlural("storageclasses", "storage.k8s.io", "v1")!;
const boundByController = "pv.kubernetes.io/bound-by-controller", bindCompleted = "pv.kubernetes.io/bind-completed";
const provisionerKeys = ["volume.kubernetes.io/storage-provisioner", "volume.beta.kubernetes.io/storage-provisioner"];

class CountingStore extends MemoryObjectStore {
  gets = 0;
  updates = 0;
  override async get(...args: Parameters<MemoryObjectStore["get"]>) { this.gets++; return super.get(...args); }
  override async update(...args: Parameters<MemoryObjectStore["update"]>) { this.updates++; return super.update(...args); }
}

function volume(name: string, spec: Fields = {}, status: Fields = { phase: "Available" }): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolume", metadata: { name, uid: name + "-uid" }, spec: {
    storageClassName: "", capacity: { storage: "5Gi" }, accessModes: ["ReadWriteOnce"], persistentVolumeReclaimPolicy: "Retain", ...spec,
  }, status };
}

function claim(spec: Fields = {}, options: { annotations?: Record<string, string>; status?: Fields; name?: string } = {}): KubernetesObject {
  const name = options.name ?? "data";
  return { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name, namespace: "ns", uid: name + "-uid", annotations: options.annotations ?? {} },
    spec: { storageClassName: "", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "5Gi" } }, ...spec },
    status: options.status ?? { phase: "Pending" } };
}

function storageClass(name: string, fields: Fields = {}): KubernetesObject {
  return { apiVersion: classes.apiVersion, kind: classes.kind, metadata: { name }, provisioner: "example.com/disk", ...fields };
}

async function reconciled(objects: KubernetesObject[], inspect: (state: {
  store: CountingStore;
  sync: () => Promise<void>;
  volume: (name: string) => Promise<KubernetesObject>;
  claim: (name?: string) => Promise<KubernetesObject>;
}) => Promise<void>, cycles = 2): Promise<void> {
  const store = new CountingStore();
  const controller = new PersistentVolumeController(store, registry) as unknown as { reconcile(signal: AbortSignal): Promise<void> };
  const sync = () => controller.reconcile(new AbortController().signal);
  try {
    for (const object of objects) await store.create(resourceOf(object), object);
    for (let cycle = 0; cycle < cycles; cycle++) await sync();
    await inspect({ store, sync, volume: async (name) => (await store.get(volumes, undefined, name))!,
      claim: async (name = "data") => (await store.get(claims, "ns", name))! });
  } finally { await store.close(); }
}

const claimRef = { namespace: "ns", name: "data" };

test("a volume reserved for a claim binds without waiting for a consumer", async () => {
  const wait = storageClass("wait", { volumeBindingMode: "WaitForFirstConsumer" });
  await reconciled([wait, volume("free", { storageClassName: "wait" }), volume("reserved", { storageClassName: "wait", claimRef }),
    claim({ storageClassName: "wait" })], async (state) => {
    const bound = await state.claim();
    assert.equal(bound.spec?.volumeName, "reserved");
    assert.equal(bound.status?.phase, "Bound");
    assert.equal(bound.metadata.annotations?.[boundByController], "yes");
    assert.equal((await state.volume("reserved")).metadata.annotations?.[boundByController], undefined);
    assert.equal((await state.volume("free")).status?.phase, "Available");
  });
  await reconciled([wait, volume("free", { storageClassName: "wait" }), claim({ storageClassName: "wait" })], async (state) => {
    assert.equal((await state.claim()).spec?.volumeName, undefined);
    assert.equal(state.store.updates, 0);
  });
});

test("a claim that names its volume skips the selector, and a mutual reference skips every check", async () => {
  await reconciled([volume("disk"), claim({ volumeName: "disk", selector: { matchLabels: { tier: "gold" } } })], async (state) => {
    const bound = await state.claim();
    assert.equal(bound.status?.phase, "Bound");
    assert.equal(bound.metadata.annotations?.[boundByController], undefined);
    assert.equal((await state.volume("disk")).metadata.annotations?.[boundByController], "yes");
  });
  await reconciled([volume("disk", { claimRef, capacity: { storage: "1Gi" }, accessModes: ["ReadOnlyMany"] }),
    claim({ volumeName: "disk" })], async (state) => {
    const bound = await state.claim();
    assert.deepEqual([bound.status?.phase, bound.status?.capacity, bound.status?.accessModes], ["Bound", { storage: "1Gi" }, ["ReadOnlyMany"]]);
    assert.equal((await state.volume("disk")).metadata.annotations?.[boundByController], undefined);
  });
});

test("a named volume that does not fit leaves the claim Pending with an empty status", async () => {
  const stale = { phase: "Bound", capacity: { storage: "5Gi" }, accessModes: ["ReadWriteOnce"] };
  for (const spec of [{ capacity: { storage: "1Gi" } }, { storageClassName: "other" }, { volumeMode: "Block" },
    { accessModes: ["ReadOnlyMany"] }, { volumeAttributesClassName: "gold" }, { claimRef: { namespace: "ns", name: "other" } }]) {
    await reconciled([volume("disk", spec), claim({ volumeName: "disk" }, { status: stale })], async (state) => {
      assert.deepEqual((await state.claim()).status, { phase: "Pending" }, JSON.stringify(spec));
    });
  }
  await reconciled([claim({ volumeName: "missing" }, { status: stale })], async (state) => {
    assert.deepEqual((await state.claim()).status, { phase: "Pending" });
  });
});

test("a search prefers the fewest access modes, then the smallest volume", async () => {
  await reconciled([volume("shared", { accessModes: ["ReadWriteOnce", "ReadWriteMany"] }),
    volume("large", { capacity: { storage: "100Gi" } }), volume("medium", { capacity: { storage: "50Gi" } }), claim()], async (state) => {
    assert.equal((await state.claim()).spec?.volumeName, "medium");
  });
  await reconciled([volume("read-only", { accessModes: ["ReadOnlyMany"], claimRef }), claim()], async (state) => {
    assert.equal((await state.claim()).spec?.volumeName, undefined);
  });
});

test("a claim without a class matches a volume without one before it gets the default class", async () => {
  const defaultClass = storageClass("standard");
  defaultClass.metadata.annotations = { "storageclass.kubernetes.io/is-default-class": "true" };
  await reconciled([defaultClass, volume("disk"), claim({ storageClassName: undefined }), claim({ storageClassName: undefined }, { name: "late" })],
    async (state) => {
      assert.deepEqual([(await state.claim()).spec?.volumeName, (await state.claim()).spec?.storageClassName], ["disk", undefined]);
      assert.deepEqual([(await state.claim("late")).spec?.volumeName, (await state.claim("late")).spec?.storageClassName], [undefined, "standard"]);
    }, 3);
});

test("a bound claim is Lost while its volume is missing or taken, and recovers", async () => {
  const bound = (spec: Fields = {}) => claim({ volumeName: "disk", ...spec }, { annotations: { [bindCompleted]: "yes" },
    status: { phase: "Bound", capacity: { storage: "5Gi" }, accessModes: ["ReadWriteOnce"], currentVolumeAttributesClassName: "gold",
      conditions: [{ type: "Resizing", status: "True" }] } });
  const lost = { phase: "Lost", conditions: [{ type: "Resizing", status: "True" }] };
  await reconciled([bound()], async (state) => {
    assert.deepEqual((await state.claim()).status, lost);
    state.store.gets = 0;
    state.store.updates = 0;
    await state.sync();
    assert.deepEqual([state.store.gets, state.store.updates], [0, 0]);
    await state.store.create(volumes, volume("disk", { capacity: { storage: "1Gi" } }));
    await state.sync();
    assert.deepEqual([(await state.claim()).status?.phase, (await state.claim()).status?.capacity], ["Bound", { storage: "1Gi" }]);
    assert.equal(((await state.volume("disk")).spec?.claimRef as Fields).uid, "data-uid");
  });
  await reconciled([bound({ volumeName: undefined })], async (state) => assert.deepEqual((await state.claim()).status, lost));
  await reconciled([volume("disk", { claimRef: { namespace: "ns", name: "data", uid: "other-uid" } }, { phase: "Bound" }), bound()], async (state) => {
    assert.deepEqual((await state.claim()).status, lost);
  });
});

test("a claim is not Lost when its volume appears after the lists were taken", async () => {
  const store = new class extends MemoryObjectStore {
    hideVolumes = true;
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      const result = await super.list(...args);
      return args[0] === volumes && this.hideVolumes ? { ...result, items: [] } : result;
    }
  }();
  const controller = new PersistentVolumeController(store, registry) as unknown as { reconcile(signal: AbortSignal): Promise<void> };
  try {
    await store.create(volumes, volume("disk", { claimRef: { ...claimRef, uid: "data-uid" } }, { phase: "Bound" }));
    await store.create(claims, claim({ volumeName: "disk" }, { annotations: { [bindCompleted]: "yes" }, status: { phase: "Bound" } }));
    await controller.reconcile(new AbortController().signal);
    assert.equal((await store.get(claims, "ns", "data"))?.status?.phase, "Bound");
  } finally { await store.close(); }
});

test("an unmatched claim is marked for its provisioner once provisioning may start", async () => {
  const annotated = async (provisioner: string, fields: Fields, annotations: Record<string, string>, expected: string | undefined) =>
    reconciled([storageClass("fast", { provisioner, ...fields }), claim({ storageClassName: "fast" }, { annotations })], async (state) => {
      const current = (await state.claim()).metadata.annotations;
      assert.deepEqual(provisionerKeys.map((key) => current?.[key]), [expected, expected], provisioner);
      assert.equal(current?.["pv.kubernetes.io/migrated-to"], undefined);
      state.store.updates = 0;
      await state.sync();
      assert.equal(state.store.updates, 0);
    });
  const waiting = { volumeBindingMode: "WaitForFirstConsumer" };
  await annotated("example.com/disk", {}, {}, "example.com/disk");
  await annotated("example.com/disk", waiting, {}, undefined);
  await annotated("example.com/disk", waiting, { "volume.kubernetes.io/selected-node": "worker" }, "example.com/disk");
  await annotated("kubernetes.io/aws-ebs", {}, {}, "ebs.csi.aws.com");
  await annotated("kubernetes.io/no-provisioner", {}, {}, undefined);
});

test("a reserved volume only stops CSI provisioning when the claim can bind it", async () => {
  const driver = "example.csi.test", fast = storageClass("fast", { provisioner: driver, volumeBindingMode: "Immediate" });
  for (const [accessMode, expected] of [["ReadOnlyMany", 1], ["ReadWriteOnce", 0]] as const) {
    const store = new MemoryObjectStore(), errors: unknown[] = [];
    let created = 0;
    const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
      clients: Map<string, object>;
      provisionClaim(): Promise<void>;
      reconcileProvisioning(...args: unknown[]): Promise<void>;
    };
    manager.clients.set(driver, {});
    manager.provisionClaim = async () => { created++; };
    try {
      await store.create(volumes, volume("reserved", { storageClassName: "fast", claimRef, accessModes: [accessMode] }));
      const pending = await store.create(claims, claim({ storageClassName: "fast" }));
      await manager.reconcileProvisioning(claims, volumes, registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!,
        [pending], [fast], [], [], [], new AbortController().signal);
      assert.deepEqual(errors, []);
      assert.equal(created, expected, accessMode);
    } finally { await store.close(); }
  }
});
