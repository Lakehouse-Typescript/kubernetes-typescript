import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface Snapshot {
  pods: KubernetesObject[]; nodes: KubernetesObject[]; namespaces: KubernetesObject[];
  usage: unknown; hostPorts: unknown; storage: unknown; dynamic: unknown; selectors: unknown;
}
interface Internals {
  reconcile(): Promise<void>;
  schedulePass(snapshot: Snapshot): Promise<void>;
  withoutPods(snapshot: Snapshot, removed: Set<string>): Snapshot;
  candidatesForPod(...args: unknown[]): Promise<Array<{ name: string }>>;
  findPreemptionCandidate(pod: KubernetesObject, snapshot: Snapshot, budgets: KubernetesObject[]): Promise<{ nodeName: string; victims: KubernetesObject[] } | undefined>;
}

function random(seed: number): (limit: number) => number {
  let state = seed;
  return (limit) => {
    state = Math.imul(state ^ state >>> 15, 0x2c1b3c6d) + 0x9e3779b9 | 0;
    return (state >>> 1) % limit;
  };
}

const priority = (pod: KubernetesObject): number => Number(pod.spec?.priority ?? 0);
const started = (pod: KubernetesObject): number => Date.parse(String(pod.status?.startTime));

// The definition of preemption: take every less important Pod away, then give back each one that the new Pod does not need gone.
async function bestByDefinition(scheduler: Internals, pod: KubernetesObject, snapshot: Snapshot): Promise<string | undefined> {
  const accepts = async (node: string, pods: KubernetesObject[]): Promise<boolean> => {
    const state = scheduler.withoutPods({ ...snapshot, pods }, new Set());
    return (await scheduler.candidatesForPod(pod, state.pods, state.nodes, state.namespaces, state.usage, state.hostPorts,
      state.storage, state.dynamic, state.selectors, true, new Set([node]))).length > 0;
  };
  const plain = (item: KubernetesObject): KubernetesObject => ({ ...item, status: { ...item.status, nominatedNodeName: undefined } });
  const options: Array<{ node: string; victims: KubernetesObject[] }> = [];
  for (const { metadata: { name = "" } } of snapshot.nodes) {
    const removed = new Set<string>();
    const fits = async (): Promise<boolean> => {
      const left = snapshot.pods.filter((item) => !removed.has(item.metadata.uid!));
      // Nominated Pods count as if they ran on the node, and the Pod must fit without them too.
      return await accepts(name, left.map((item) => item.status?.nominatedNodeName === name && priority(item) >= priority(pod)
        ? { ...plain(item), spec: { ...item.spec, nodeName: name } } : plain(item))) && accepts(name, left.map(plain));
    };
    const potential = snapshot.pods.filter((item) => item.spec?.nodeName === name && priority(item) < priority(pod))
      .sort((left, right) => priority(right) - priority(left) || started(left) - started(right));
    for (const victim of potential) removed.add(victim.metadata.uid!);
    if (potential.length === 0 || !await fits()) continue;
    for (const victim of potential) {
      removed.delete(victim.metadata.uid!);
      if (!await fits()) removed.add(victim.metadata.uid!);
    }
    const victims = potential.filter((victim) => removed.has(victim.metadata.uid!));
    if (victims.length > 0) options.push({ node: name, victims });
  }
  const key = ({ victims }: { victims: KubernetesObject[] }): number[] => {
    const highest = priority(victims[0]!);
    return [highest, victims.reduce((sum, victim) => sum + priority(victim) + 2 ** 31, 0), victims.length,
      -Math.min(...victims.filter((victim) => priority(victim) === highest).map(started))];
  };
  options.sort((left, right) => {
    const [first, second] = [key(left), key(right)], index = first.findIndex((value, position) => value !== second[position]);
    return index < 0 ? 0 : first[index]! - second[index]!;
  });
  return options[0] && describe(options[0].node, options[0].victims);
}

const describe = (node: string, victims: KubernetesObject[]): string => node + ": " + victims.map((victim) => victim.metadata.uid).join();

for (const seed of [11, 12, 13, 14]) test("preemption picks the node and the victims of the definition, seed " + seed, { timeout: 60_000 }, async () => {
  const pick = random(seed), store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const resource = (plural: string) => registry.getByPlural(plural, "", "v1")!;
  const zone = "topology.kubernetes.io/zone", host = "kubernetes.io/hostname", apps = ["web", "api"];
  const podFor = (id: number, name: string): KubernetesObject => {
    const spec: Record<string, unknown> = { priority: pick(5) * 10, containers: [{ name: "app", resources: { requests: { cpu: String(1 + pick(2)) } },
      ports: pick(4) === 0 ? [{ containerPort: 80, hostPort: 8000 + pick(2) }] : [] }] };
    const labels = { app: apps[pick(2)]! }, terms = [{ topologyKey: pick(3) === 0 ? zone : host, labelSelector: { matchLabels: { app: apps[pick(2)]! } } }];
    if (pick(14) === 0) spec.affinity = { podAntiAffinity: { requiredDuringSchedulingIgnoredDuringExecution: terms } };
    const volume = pick(6);
    if (volume === 0) spec.volumes = [{ name: "data", persistentVolumeClaim: { claimName: "claim-" + pick(3) } }];
    else if (volume === 1) spec.volumes = [{ name: "data", gcePersistentDisk: { pdName: "disk-" + pick(3) } }];
    return { apiVersion: "v1", kind: "Pod", metadata: { name, uid: name, namespace: "default", labels,
      ...(pick(8) === 0 ? { deletionTimestamp: "2026-01-02T00:00:00Z" } : {}) }, spec,
      status: { phase: "Running", startTime: new Date(Date.UTC(2026, 0, 1) + id * 1000).toISOString() } };
  };
  await store.create(resource("namespaces"), { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } });
  for (let index = 0; index < 3; index++) {
    await store.create(resource("persistentvolumes"), { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "volume-" + index },
      spec: { claimRef: { name: "claim-" + index, namespace: "default" }, hostPath: { path: "/x" } } });
    await store.create(resource("persistentvolumeclaims"), { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "claim-" + index, namespace: "default", uid: "claim-" + index, annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { volumeName: "volume-" + index, accessModes: ["ReadWriteOncePod"] }, status: { phase: "Bound" } });
  }
  for (let index = 0; index < 12; index++) await store.create(resource("nodes"), { apiVersion: "v1", kind: "Node",
    metadata: { name: "node-" + index, labels: { [host]: "node-" + index, [zone]: "zone-" + index % 3 } },
    status: { allocatable: { cpu: "10", memory: "8Gi", pods: "12" }, conditions: [{ type: "Ready", status: "True" }] } });
  // More than 128 Pods, so that the counts kept between Pods are used.
  for (let index = 0; index < 150; index++) {
    const item = podFor(index, "pod-" + String(index).padStart(3, "0"));
    if (index % 15 === 0) {
      item.status = { nominatedNodeName: "node-" + pick(12) };
      item.metadata.deletionTimestamp = undefined;
    } else item.spec!.nodeName = "node-" + index % 12;
    await store.create(resource("pods"), item);
  }
  const scheduler = new DefaultScheduler(store, registry) as unknown as Internals;
  let snapshot: Snapshot | undefined;
  scheduler.schedulePass = async (value) => { snapshot = value; };
  try {
    await scheduler.reconcile();
    assert.ok(snapshot);
    let found = 0;
    for (let index = 0; index < 24; index++) {
      const incoming = podFor(1_000 + index, "incoming-" + index);
      incoming.metadata.deletionTimestamp = undefined;
      incoming.spec!.priority = 15 + 10 * pick(4);
      (incoming.spec!.containers as Array<Record<string, unknown>>)[0]!.resources = { requests: { cpu: String(2 + pick(6)) } };
      const labelSelector = { matchLabels: { app: apps[pick(2)]! } };
      if (index % 3 === 0) incoming.spec!.topologySpreadConstraints = [
        { maxSkew: 1 + pick(3), topologyKey: pick(2) === 0 ? zone : host, whenUnsatisfiable: "DoNotSchedule", labelSelector }];
      if (index % 4 === 0) incoming.spec!.affinity = { [pick(2) === 0 ? "podAffinity" : "podAntiAffinity"]: {
        requiredDuringSchedulingIgnoredDuringExecution: [{ topologyKey: host, labelSelector }] } };
      const expected = await bestByDefinition(scheduler, incoming, snapshot);
      const actual = await scheduler.findPreemptionCandidate(incoming, snapshot, []);
      assert.equal(actual && describe(actual.nodeName, actual.victims), expected, "Pod " + index);
      if (expected !== undefined) found++;
    }
    assert.ok(found >= 8, "only " + found + " Pods could preempt");
  } finally { await store.close(); }
});

test("a node that only nominated Pods fill reports the plugin that rejects the Pod", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), pods = registry.getByPlural("pods")!;
  const scheduler = new DefaultScheduler(store, registry) as unknown as Internals;
  const pod = (name: string, importance: number, node?: string): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "default", uid: name }, spec: { priority: importance, schedulerName: node === undefined ? "default-scheduler" : "other",
      containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] }, status: node === undefined ? {} : { nominatedNodeName: node } });
  try {
    await store.create(registry.getByPlural("nodes")!, { apiVersion: "v1", kind: "Node", metadata: { name: "a" },
      status: { allocatable: { cpu: "1", memory: "1Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, pod("nominated", 10, "a"));
    await store.create(pods, pod("waiting", 1));
    await scheduler.reconcile();
    const conditions = (await store.get(pods, "default", "waiting"))?.status?.conditions as Array<Record<string, unknown>>;
    assert.match(String(conditions[0]?.message), /^0\/1 nodes are available: 1 Insufficient cpu/);
  } finally { await store.close(); }
});

test("a preempted Pod gets an event that names the Pod it made room for", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry(), pods = registry.getByPlural("pods")!;
  const scheduler = new DefaultScheduler(store, registry, { async onPreempt(_, __, victims) {
    for (const victim of victims) await store.delete(pods, victim.metadata.namespace, victim.metadata.name!);
  } }) as unknown as Internals;
  const pod = (name: string, importance: number, nodeName?: string): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "default", uid: name }, spec: { priority: importance, ...(nodeName === undefined ? {} : { nodeName }),
      containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] } });
  try {
    await store.create(registry.getByPlural("nodes")!, { apiVersion: "v1", kind: "Node", metadata: { name: "a" },
      status: { allocatable: { cpu: "1", memory: "1Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, pod("victim", 1, "a"));
    await store.create(pods, pod("important", 10));
    await scheduler.reconcile();
    const events = (await store.list(registry.getByPlural("events", "", "v1")!)).items;
    const event = events.find((item) => (item.involvedObject as Record<string, unknown>).name === "victim");
    assert.deepEqual([event?.type, event?.reason, event?.action, event?.message, (event?.related as Record<string, unknown> | undefined)?.name],
      ["Normal", "Preempted", "Preempting", "Preempted by pod important on node a", "important"]);
  } finally { await store.close(); }
});
