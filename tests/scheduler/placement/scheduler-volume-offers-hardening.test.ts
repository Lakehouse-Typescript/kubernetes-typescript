import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface Snapshot { [part: string]: unknown }
interface Internals {
  reconcile(): Promise<void>;
  schedulePass(snapshot: Snapshot): Promise<void>;
  candidatesForPod(...args: unknown[]): Promise<Array<{ name: string; staticBindings: Array<{ volume: KubernetesObject }> }>>;
}

test("each node is offered the smallest free volume that it can reach", async () => {
  let state = 7;
  const pick = (limit: number): number => {
    state = Math.imul(state ^ state >>> 15, 0x2c1b3c6d) + 0x9e3779b9 | 0;
    return (state >>> 1) % limit;
  };
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const resource = (plural: string, group = "") => registry.getByPlural(plural, group, "v1")!;
  const host = "kubernetes.io/hostname", zone = "topology.kubernetes.io/zone";
  type Term = Record<string, string[]>;
  const volumes: Array<{ name: string; size: number; terms: Term[] | undefined; taken: boolean }> = [];
  for (let index = 0; index < 60; index++) {
    const term = (): Term => {
      const hosts = [String(pick(12)), String(pick(12))], zones = ["z" + pick(3)];
      return pick(3) === 0 ? { [zone]: zones } : pick(3) === 0 ? { [host]: hosts, [zone]: zones } : { [host]: hosts };
    };
    volumes.push({ name: "volume-" + index, size: 1 + pick(6), taken: pick(5) === 0,
      terms: pick(12) === 0 ? undefined : pick(4) === 0 ? [term(), term()] : [term()] });
  }
  try {
    await store.create(resource("storageclasses", "storage.k8s.io"), { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
      metadata: { name: "local" }, provisioner: "kubernetes.io/no-provisioner", volumeBindingMode: "WaitForFirstConsumer" });
    for (let index = 0; index < 12; index++) await store.create(resource("nodes"), { apiVersion: "v1", kind: "Node",
      metadata: { name: "node-" + index, labels: { [host]: String(index), [zone]: "z" + index % 3 } },
      status: { allocatable: { cpu: "10", memory: "8Gi", pods: "12" }, conditions: [{ type: "Ready", status: "True" }] } });
    for (const { name, size, terms, taken } of volumes) await store.create(resource("persistentvolumes"), { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name }, status: { phase: "Available" }, spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], capacity: { storage: size + "Gi" },
        local: { path: "/data" }, ...(taken ? { claimRef: { namespace: "default", name: "other", uid: "other" } } : {}),
        ...(terms === undefined ? {} : { nodeAffinity: { required: { nodeSelectorTerms: terms.map((term) => ({
          matchExpressions: Object.entries(term).map(([key, values]) => ({ key, operator: "In", values })) })) } } }) } });
    await store.create(resource("pods"), { apiVersion: "v1", kind: "Pod", metadata: { name: "marker", namespace: "default" },
      spec: { containers: [{ name: "app" }] } });
    for (let size = 1; size <= 6; size++) await store.create(resource("persistentvolumeclaims"), { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "claim-" + size, namespace: "default", uid: "claim-" + size },
      spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: size + "Gi" } } } });
    const scheduler = new DefaultScheduler(store, registry) as unknown as Internals;
    let snapshot: Snapshot = {};
    scheduler.schedulePass = async (value) => { snapshot = value; };
    await scheduler.reconcile();
    let offered = 0;
    for (let size = 1; size <= 6; size++) {
      const expected = new Map<string, string>();
      for (let index = 0; index < 12; index++) {
        const labels: Record<string, string> = { [host]: String(index), [zone]: "z" + index % 3 };
        const best = volumes.filter((volume) => !volume.taken && volume.size >= size && (volume.terms === undefined ||
          volume.terms.some((term) => Object.entries(term).every(([key, values]) => values.includes(labels[key]!)))))
          .sort((left, right) => left.size - right.size || left.name.localeCompare(right.name))[0];
        if (best !== undefined) expected.set("node-" + index, best.name);
      }
      const pod = { apiVersion: "v1", kind: "Pod", metadata: { name: "probe", namespace: "default", uid: "probe" }, spec: {
        containers: [{ name: "app" }], volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim-" + size } }] } };
      const candidates = await scheduler.candidatesForPod(pod, snapshot.pods, snapshot.nodes, snapshot.namespaces, snapshot.usage,
        snapshot.hostPorts, snapshot.storage, snapshot.dynamic, snapshot.selectors, true);
      const actual = new Map(candidates.map((candidate) => [candidate.name, candidate.staticBindings[0]!.volume.metadata.name!]));
      assert.deepEqual([...actual].sort(), [...expected].sort(), size + "Gi");
      offered += expected.size;
    }
    assert.ok(offered > 30, "only " + offered + " volumes were offered");
  } finally { await store.close(); }
});
