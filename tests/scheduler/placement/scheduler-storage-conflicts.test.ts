import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Fields = Record<string, unknown>;

const registry = new ResourceRegistry();
const resourceOf = ({ apiVersion, kind }: KubernetesObject) => registry.getByKind(kind, apiVersion.includes("/") ? apiVersion.split("/")[0] : "")!;
const pods = registry.getByPlural("pods")!, volumes = registry.getByPlural("persistentvolumes")!;

function volume(name: string, spec: Fields = {}, metadata: Fields = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolume", metadata: { name, uid: name, ...metadata }, spec: { storageClassName: "fast",
    capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], csi: { driver: "example.csi.test", volumeHandle: name },
    claimRef: { namespace: "ns", name, uid: name }, ...spec }, status: { phase: "Bound" } };
}

function claim(name: string, spec: Fields = {}, status: Fields = { phase: "Bound" }): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name, namespace: "ns", uid: name,
    annotations: { "pv.kubernetes.io/bind-completed": "yes" } }, spec: { storageClassName: "fast", volumeName: name,
    accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } }, ...spec }, status };
}

function pod(name: string, spec: Fields, phase = "Pending"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name },
    spec: { schedulerName: "default-scheduler", containers: [{ name: "app", image: "app" }], ...spec }, status: { phase } };
}

const uses = (name: string): Fields => ({ volumes: [{ name: "data", persistentVolumeClaim: { claimName: name } }] });

async function scheduledNode(objects: KubernetesObject[], inspect?: (store: MemoryObjectStore) => Promise<void>): Promise<unknown> {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, registry) as unknown as { reconcile(): Promise<void>; volumeBindings: { close(): void } };
  try {
    await store.create(registry.getByPlural("nodes")!, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, status: {
      allocatable: { cpu: "4", memory: "8Gi", pods: "110" }, conditions: [{ type: "Ready", status: "True" }],
    } });
    for (const object of objects) await store.create(resourceOf(object), object);
    for (let cycle = 0; cycle < 2; cycle++) await scheduler.reconcile();
    await inspect?.(store);
    return (await store.get(pods, "ns", "next"))?.spec?.nodeName;
  } finally {
    scheduler.volumeBindings.close();
    await store.close();
  }
}

test("finished Pods release their claims, disks, attachment slots and host ports", async () => {
  const once = { accessModes: ["ReadWriteOncePod"] };
  const disk = { volumes: [{ name: "data", iscsi: { targetPortal: "192.0.2.1", iqn: "iqn.2016-04.example.com:disk", lun: 0 } }] };
  const port = { containers: [{ name: "app", image: "app", ports: [{ containerPort: 80, hostPort: 80 }] }] };
  const limits: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "worker" },
    spec: { drivers: [{ name: "example.csi.test", nodeID: "worker", allocatable: { count: 1 } }] } };
  const cases: Array<[string, KubernetesObject[], Fields, Fields]> = [
    ["ReadWriteOncePod claim", [volume("a", once), claim("a", once)], uses("a"), uses("a")],
    ["CSI volume limit", [limits, volume("a"), claim("a"), volume("b"), claim("b")], uses("a"), uses("b")],
    ["inline iSCSI disk", [], disk, disk],
    ["host port", [], port, port],
  ];
  for (const [name, objects, first, next] of cases) {
    for (const [phase, node] of [["Running", undefined], ["Succeeded", "worker"], ["Failed", "worker"]] as const) {
      assert.equal(await scheduledNode([...objects, pod("first", { ...first, nodeName: "worker" }, phase), pod("next", next)]), node,
        `${name} with a ${phase} Pod`);
    }
  }
});

test("a bound claim only needs its volume to exist and to be reachable from the node", async () => {
  const next = pod("next", uses("a"));
  const elsewhere = { nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [{ key: "zone", operator: "In", values: ["b"] }] }] } } };
  for (const [name, volumeObject, claimObject, node] of [
    ["growing claim", volume("a"), claim("a", { resources: { requests: { storage: "2Gi" } } }), "worker"],
    ["changed attributes class", volume("a", { volumeAttributesClassName: "silver" }), claim("a", { volumeAttributesClassName: "gold" }), "worker"],
    ["deleting volume", volume("a", {}, { deletionTimestamp: "2026-01-01T00:00:00Z", finalizers: ["kubernetes.io/pv-protection"] }), claim("a"), "worker"],
    ["volume in another zone", volume("a", elsewhere), claim("a"), undefined],
    ["Lost claim", volume("a"), claim("a", {}, { phase: "Lost" }), undefined],
  ] as const) assert.equal(await scheduledNode([volumeObject, claimObject, next]), node, name);
  assert.equal(await scheduledNode([claim("a"), next]), undefined);
});

test("a static binding marks only volumes that did not already name the claim", async () => {
  const wait: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
    provisioner: "kubernetes.io/no-provisioner", volumeBindingMode: "WaitForFirstConsumer" };
  const pending = claim("a", { volumeName: undefined }, { phase: "Pending" });
  delete pending.metadata.annotations;
  for (const [claimRef, annotation] of [[undefined, "yes"], [{ namespace: "ns", name: "a" }, undefined]] as const) {
    const available = { ...volume("a", { claimRef }), status: { phase: "Available" } };
    await scheduledNode([wait, available, pending, pod("next", uses("a"))], async (store) => {
      const updated = await store.get(volumes, undefined, "a");
      assert.equal((updated?.spec?.claimRef as Fields).uid, "a");
      assert.equal(updated?.metadata.annotations?.["pv.kubernetes.io/bound-by-controller"], annotation);
    });
  }
});
