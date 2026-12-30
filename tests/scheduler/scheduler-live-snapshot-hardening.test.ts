import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { WatchedObjects } from "../../src/scheduler/watched-objects.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { StoreList, StoreListProjection, StoreUpdateOptions, WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";

type Vectors = Map<string, Map<string, bigint>>;
interface Snapshot {
  pods: KubernetesObject[]; nodes: KubernetesObject[]; namespaces: KubernetesObject[]; usage: Vectors;
  hostPorts: Map<string, unknown[]>; storage: unknown; dynamic: unknown; selectors: unknown;
}
interface Internals {
  live?: { busy: boolean; snapshot?: Snapshot; waiting: Map<string, KubernetesObject>; positions: Map<string, number>; bindings: Set<unknown> };
  liveSnapshot(live: unknown): Snapshot;
  reconcile(): Promise<void>;
  schedulePass(snapshot: Snapshot, ...rest: unknown[]): Promise<void>;
  scoringUsageFor(pods: KubernetesObject[]): Vectors;
  nominatedPodsByNode(pods: KubernetesObject[]): Map<string, KubernetesObject[]>;
  candidatesForPod(...args: unknown[]): Promise<Array<Record<string, unknown> & { name: string }>>;
  profiles: Map<string, { schedulerName: string }>;
}

const registry = new ResourceRegistry();
const resource = (plural: string, group = ""): ResourceDefinition => registry.getByPlural(plural, group, "v1")!;
const pods = resource("pods"), nodes = resource("nodes");

function freeze<Value>(value: Value): Value {
  if (typeof value === "object" && value !== null && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const child of Object.values(value)) freeze(child);
  }
  return value;
}

// Everything the scheduler receives is read-only, so a change to a shared object fails at once.
class FrozenStore extends MemoryObjectStore {
  lists: string[] = [];
  override async list(target: ResourceDefinition, namespace?: string, projection?: StoreListProjection): Promise<StoreList> {
    this.lists.push(target.plural);
    return super.list(target, namespace, projection);
  }
  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const lists = [...this.lists], subscription = await super.watch(options);
    this.lists = lists;
    freeze(subscription.initial);
    const { events } = subscription;
    return { ...subscription, events: { async *[Symbol.asyncIterator]() { for await (const event of events) yield freeze(event); } } };
  }

  // A binding can land after the list. Reapply the same sampled change to the latest Pod.
  async changePod(current: KubernetesObject, change: Partial<Pick<KubernetesObject, "metadata" | "status">>): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      const updated = { ...current, metadata: { ...current.metadata, ...change.metadata } };
      if (change.status) updated.status = { ...current.status, ...change.status };
      try {
        await this.update(pods, updated, current.metadata.resourceVersion);
        return;
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict" || attempt >= 3) throw error;
        const latest = await this.get(pods, current.metadata.namespace, current.metadata.name!);
        if (!latest || latest.metadata.uid !== current.metadata.uid) throw error;
        current = latest;
      }
    }
  }
}

function node(name: string, spec: Record<string, unknown> = {}, labels: Record<string, string> = {}, allocatable: Record<string, string> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name, labels: { "kubernetes.io/hostname": name, ...labels } }, spec,
    status: { allocatable: { cpu: "8", memory: "16Gi", pods: "110", ...allocatable }, conditions: [{ type: "Ready", status: "True" }] } };
}

function pod(name: string, spec: Record<string, unknown> = {}, metadata: Record<string, unknown> = {}, cpu = "1"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: "uid-" + name, ...metadata },
    spec: { containers: [{ name: "app", image: "app", resources: { requests: { cpu, memory: "64Mi" } } }], ...spec } };
}

async function until(condition: () => boolean | Promise<boolean>, message: string): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (!await condition()) {
    if (Date.now() > deadline) assert.fail(message);
    await new Promise<void>((resolve) => setTimeout(resolve, 5));
  }
}

async function withScheduler(
  store: MemoryObjectStore, work: (scheduler: Internals, errors: unknown[]) => Promise<void>, options: ConstructorParameters<typeof DefaultScheduler>[2] = {},
): Promise<void> {
  const stop = new AbortController(), errors: unknown[] = [];
  const scheduler = new DefaultScheduler(store, registry, { podInitialBackoffSeconds: 0.02, podMaxBackoffSeconds: 0.05,
    onError: (error) => errors.push(error), ...options });
  const running = scheduler.run(stop.signal);
  try {
    await work(scheduler as unknown as Internals, errors);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
}

function random(seed: number): (limit: number) => number {
  let state = seed;
  return (limit) => {
    state = Math.imul(state ^ state >>> 15, 0x2c1b3c6d) + 0x9e3779b9 | 0;
    return (state >>> 1) % limit;
  };
}

const numbers = (vectors: Vectors): unknown => [...vectors].map(([name, vector]) =>
  [name, [...vector].filter(([, amount]) => amount !== 0n).map(([key, amount]) => [key, String(amount)]).sort()] as const)
  .filter(([, vector]) => vector.length > 0).sort(([left], [right]) => left < right ? -1 : 1);

for (const seed of [1, 2, 3]) test("the watched snapshot equals a snapshot that is read again, seed " + seed, { timeout: 60_000 }, async () => {
  const pick = random(seed), store = new FrozenStore();
  const claims = resource("persistentvolumeclaims"), volumes = resource("persistentvolumes");
  const apps = ["web", "api", "db"], zones = ["east", "west", "north"];
  const nodeFor = (index: number): KubernetesObject => ({ ...node("node-" + String(index).padStart(2, "0"),
    pick(6) === 0 ? { taints: [{ key: "dedicated", value: "x", effect: pick(2) === 0 ? "NoSchedule" : "PreferNoSchedule" }] } : {},
    { "topology.kubernetes.io/zone": zones[pick(3)]!, disk: pick(2) === 0 ? "ssd" : "hdd" }) });
  const podFor = (index: number, assigned: boolean): KubernetesObject => {
    const app = apps[pick(3)]!, selector = { matchLabels: { app: apps[pick(3)]! } };
    const spec: Record<string, unknown> = assigned ? { nodeName: "node-" + String(pick(44)).padStart(2, "0") } : {};
    if (pick(3) === 0) spec.affinity = pick(2) === 0
      ? { podAntiAffinity: { preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 1 + pick(50),
        podAffinityTerm: { topologyKey: "topology.kubernetes.io/zone", labelSelector: selector } }] } }
      : { podAffinity: { preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 1 + pick(50),
        podAffinityTerm: { topologyKey: "kubernetes.io/hostname", labelSelector: selector } }] } };
    if (assigned && pick(8) === 0) spec.affinity = { podAntiAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [
      { topologyKey: "kubernetes.io/hostname", labelSelector: selector }] } };
    if (pick(5) === 0) spec.volumes = [{ name: "data", persistentVolumeClaim: { claimName: "claim-" + pick(4) } }];
    const item = pod("pod-" + index, spec, { namespace: pick(5) === 0 ? "other" : "default",
      labels: { app, revision: String(pick(2)) } }, pick(4) === 0 ? "250m" : "100m");
    if (pick(6) === 0) (item.spec!.containers as Array<Record<string, unknown>>)[0]!.ports = [{ containerPort: 80, hostPort: 8000 + pick(6) }];
    return item;
  };
  for (const name of ["default", "other"]) await store.create(resource("namespaces"), { apiVersion: "v1", kind: "Namespace",
    metadata: { name, labels: { team: name } } });
  await store.create(resource("services"), { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { selector: { app: "web" } } });
  for (let index = 0; index < 4; index++) {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "volume-" + index }, spec: {
      capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], claimRef: { name: "claim-" + index, namespace: "default" },
      csi: { driver: "example.com/csi", volumeHandle: "handle-" + index } } });
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim-" + index, namespace: "default",
      uid: "claim-" + index, annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { volumeName: "volume-" + index, accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } }, status: { phase: "Bound" } });
  }
  for (let index = 0; index < 40; index++) await store.create(nodes, nodeFor(index));
  let next = 0, found = 0;
  for (; next < 220; next++) await store.create(pods, podFor(next, true));

  await withScheduler(store, async (scheduler, errors) => {
    await until(() => scheduler.live?.snapshot !== undefined, "no snapshot");
    const fields = ["name", "score", "resourceScore", "preferredNodeAffinityScore", "intolerablePreferNoScheduleTaints", "topologySpreadScore",
      "interPodAffinityScore", "balancedAllocationScore", "volumeBindingScore"];
    const probes = (round: number): KubernetesObject[] => [
      pod("probe-plain", {}, { labels: { app: "web" } }),
      { ...podFor(90_000 + round, false) },
      pod("probe-spread", { topologySpreadConstraints: [
        { maxSkew: 1 + pick(3), topologyKey: "topology.kubernetes.io/zone", whenUnsatisfiable: "DoNotSchedule", labelSelector: { matchLabels: { app: "api" } },
          matchLabelKeys: ["revision"] },
        { maxSkew: 1, topologyKey: "kubernetes.io/hostname", whenUnsatisfiable: "ScheduleAnyway",
          labelSelector: { matchExpressions: [{ key: "app", operator: "In", values: ["web", "db"] }] } },
      ] }, { labels: { app: "api", revision: "1" } }),
      pod("probe-affinity", { nodeSelector: { disk: "ssd" }, affinity: {
        podAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [{ topologyKey: "topology.kubernetes.io/zone",
          labelSelector: { matchLabels: { app: "db" } }, namespaceSelector: { matchLabels: { team: "other" } } }] },
        podAntiAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [{ topologyKey: "kubernetes.io/hostname",
          labelSelector: { matchLabels: { app: "web" } } }] } } }, { labels: { app: "web" } }),
      pod("probe-ports", { containers: [{ name: "app", ports: [{ containerPort: 80, hostPort: 8001 }] }] }),
      pod("probe-volume", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim-1" } }] }),
    ];
    for (let round = 0; round < 12; round++) {
      for (let step = 0; step < 25; step++) {
        const existing = (await store.list(pods)).items, item = existing[pick(existing.length)]!;
        const choice = pick(10);
        if (choice < 3) await store.create(pods, podFor(next++, pick(3) > 0));
        else if (choice < 5) await store.delete(pods, item.metadata.namespace, item.metadata.name!);
        else if (choice === 5) await store.changePod(item, { status: { phase: pick(3) === 0 ? "Succeeded" : "Running" } });
        else if (choice === 6) await store.changePod(item, { metadata: { labels: { app: apps[pick(3)]!, revision: String(pick(2)) } } });
        else if (choice === 7) await store.changePod(item, { status: { conditions: [{ type: "Ready", status: "True", lastProbeTime: String(step) }] } });
        else if (choice === 8) await store.changePod(item, { metadata: { deletionTimestamp: "2026-01-01T00:00:00Z" } });
        else {
          const index = pick(44), name = "node-" + String(index).padStart(2, "0"), known = await store.get(nodes, undefined, name);
          if (known === undefined) await store.create(nodes, nodeFor(index));
          else if (pick(3) === 0) await store.delete(nodes, undefined, name);
          else await store.update(nodes, { ...known, metadata: { ...known.metadata, labels: nodeFor(index).metadata.labels } }, known.metadata.resourceVersion);
        }
      }
      // Wait until the bindings that these changes caused are over and reported.
      let quiet = 0;
      await until(async () => {
        const live = scheduler.live!, stored = (await store.list(pods)).items;
        const same = !live.busy && live.bindings.size === 0 && [...live.waiting.values()].every((waiting) => stored.some((item) =>
          item.metadata.uid === waiting.metadata.uid && item.metadata.resourceVersion === waiting.metadata.resourceVersion)) &&
          stored.filter((item) => item.spec?.nodeName === undefined && item.metadata.deletionTimestamp === undefined &&
            !["Succeeded", "Failed"].includes(String(item.status?.phase))).length === live.waiting.size;
        quiet = same ? quiet + 1 : 0;
        return quiet > 3;
      }, "the scheduler did not settle");

      const reader = new DefaultScheduler(store, registry) as unknown as Internals;
      let expected: Snapshot | undefined;
      reader.schedulePass = async (snapshot) => { expected = snapshot; };
      const marker = pod("marker", { schedulerName: "default-scheduler", nodeSelector: { none: "none" } });
      await reader.reconcile();
      if (expected === undefined) {
        await store.create(pods, marker);
        await until(() => scheduler.live!.waiting.has("default/marker") && !scheduler.live!.busy, "marker");
        await reader.reconcile();
      }
      const actual: Snapshot = scheduler.liveSnapshot(scheduler.live);
      assert.ok(expected);
      const names = (snapshot: Snapshot): string[] => snapshot.pods.map((item) => item.metadata.namespace + "/" + item.metadata.name).sort();
      assert.deepEqual(names(actual), names(expected));
      actual.pods.forEach((item, index) => assert.equal(scheduler.live!.positions.get(item.metadata.namespace + "/" + item.metadata.name), index));
      assert.deepEqual(actual.nodes.map((item) => item.metadata.name), expected.nodes.map((item) => item.metadata.name));
      const present = new Set(expected.nodes.map((item) => item.metadata.name));
      const onNodes = (vectors: Vectors): unknown => numbers(new Map([...vectors].filter(([name]) => present.has(name))));
      assert.deepEqual(onNodes(actual.usage), onNodes(expected.usage));
      assert.deepEqual(onNodes(scheduler.scoringUsageFor(actual.pods)), onNodes(reader.scoringUsageFor(expected.pods)));
      const ports = (snapshot: Snapshot): unknown => [...snapshot.hostPorts].filter(([, used]) => used.length > 0)
        .map(([name, used]) => [name, used.map((port) => JSON.stringify(port)).sort()]).sort();
      assert.deepEqual(ports(actual), ports(expected));
      const nominated = (owner: Internals, snapshot: Snapshot): unknown => [...owner.nominatedPodsByNode(snapshot.pods)]
        .map(([name, items]) => [name, items.map((item) => item.metadata.uid).sort()]).sort();
      assert.deepEqual(nominated(scheduler, actual), nominated(reader, expected));
      for (const probe of probes(round)) {
        const rejected = [new Map<string, number>(), new Map<string, number>()];
        const [left, right]: unknown[][] = await Promise.all([[scheduler, actual], [reader, expected]].map(async (entry, index) => {
          const [owner, snapshot] = entry as [Internals, Snapshot];
          return (await owner.candidatesForPod(probe, snapshot.pods, snapshot.nodes, snapshot.namespaces, snapshot.usage, snapshot.hostPorts,
            snapshot.storage, snapshot.dynamic, snapshot.selectors, true, undefined, new Set(), rejected[index]))
            .map((candidate) => fields.map((field) => candidate[field]));
        }));
        found += left!.length;
        assert.deepEqual(left, right, probe.metadata.name + " in round " + round);
        assert.deepEqual([...rejected[0]!].sort(), [...rejected[1]!].sort());
      }
      if (await store.get(pods, "default", "marker") !== undefined) await store.delete(pods, "default", "marker");
    }
    assert.ok(found > 500, "only " + found + " candidates were compared");
    assert.deepEqual(errors.map(String).filter((error) => !/not found|terminating|Conflict/i.test(error)), []);
  });
});

test("scheduling reads no list after its watches have started", { timeout: 20_000 }, async () => {
  const store = new FrozenStore();
  await store.create(nodes, node("a"));
  await withScheduler(store, async (scheduler) => {
    await until(() => scheduler.live?.snapshot !== undefined, "no snapshot");
    store.lists = [];
    for (let index = 0; index < 5; index++) await store.create(pods, pod("web-" + index));
    await store.create(pods, pod("large", {}, {}, "100"));
    await until(async () => (await store.get(pods, "default", "web-4"))?.spec?.nodeName === "a" &&
      (await store.get(pods, "default", "large"))?.status?.conditions !== undefined, "not scheduled");
    assert.deepEqual(store.lists, []);
  });
});

test("a binding under way holds its room and gives it back when it fails", { timeout: 20_000 }, async () => {
  let release: () => void = () => {};
  const gate = new Promise<void>((resolve) => { release = resolve; });
  class SlowBindings extends FrozenStore {
    writes: string[] = [];
    override async update(target: ResourceDefinition, object: KubernetesObject, version?: string, options?: StoreUpdateOptions): Promise<KubernetesObject> {
      if (options?.subresource === "binding") {
        this.writes.push(object.metadata.name + "@" + object.spec?.nodeName);
        if (object.metadata.name === "first" && this.writes.length === 1) {
          await gate;
          throw new Error("the connection was lost");
        }
      }
      return super.update(target, object, version);
    }
  }
  const store = new SlowBindings();
  await store.create(nodes, node("a", {}, {}, { cpu: "1" }));
  await store.create(pods, pod("first", { priority: 2 }));
  await store.create(pods, pod("second", { priority: 1 }));
  await store.create(pods, pod("third", { priority: 0 }, {}, "0"));
  await withScheduler(store, async (_, errors) => {
    try {
    // Neither the second Pod nor the third waits for the first binding.
    await until(async () => (await store.get(pods, "default", "third"))?.spec?.nodeName === "a", "the third Pod waited");
    await until(async () => (await store.get(pods, "default", "second"))?.status?.conditions !== undefined, "the second Pod waited");
    assert.equal((await store.get(pods, "default", "second"))?.spec?.nodeName, undefined);
    assert.deepEqual(store.writes, ["first@a", "third@a"]);
    release();
    await until(async () => (await store.list(pods)).items.filter((item) => item.spec?.nodeName === "a").length === 2, "the room was not used again");
    assert.match(errors.map((error) => error instanceof AggregateError ? error.errors.map(String).join() : String(error)).join(), /connection was lost/);
    } finally { release(); }
  });
});

test("a Pod with a higher priority goes before the rest of a long pass", { timeout: 20_000 }, async () => {
  class OrderedStore extends FrozenStore {
    order: string[] = [];
    override async update(target: ResourceDefinition, object: KubernetesObject, version?: string, options?: StoreUpdateOptions): Promise<KubernetesObject> {
      const result = await super.update(target, object, version);
      if (options?.subresource === "binding" && this.order.push(object.metadata.name!) === 5) await this.create(pods, pod("urgent", { priority: 100 }, {}, "0"));
      return result;
    }
  }
  const store = new OrderedStore();
  await store.create(nodes, node("a", {}, {}, { pods: "1000" }));
  for (let index = 0; index < 200; index++) await store.create(pods, pod("backlog-" + index, {}, {}, "0"));
  await withScheduler(store, async (_, errors) => {
    await until(() => store.order.length === 201, "not all Pods were bound");
    assert.ok(store.order.indexOf("urgent") < 60, "bound at " + store.order.indexOf("urgent"));
    assert.deepEqual(errors, []);
  });
});

test("a Pod that waits for its volume holds its room until it is deleted", { timeout: 20_000 }, async () => {
  const store = new FrozenStore();
  await store.create(nodes, node("a", {}, {}, { cpu: "1" }));
  await store.create(resource("storageclasses", "storage.k8s.io"), { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "late" },
    provisioner: "example.com/csi", volumeBindingMode: "WaitForFirstConsumer" });
  await store.create(resource("persistentvolumeclaims"), { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "data", namespace: "default", uid: "data" },
    spec: { storageClassName: "late", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
  await store.create(pods, pod("stateful", { priority: 1, volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] }));
  await store.create(pods, pod("other"));
  await withScheduler(store, async (_, errors) => {
    await until(async () => (await store.get(resource("persistentvolumeclaims"), "default", "data"))?.metadata.annotations
      ?.["volume.kubernetes.io/selected-node"] === "a", "no node was selected");
    await until(async () => (await store.get(pods, "default", "other"))?.status?.conditions !== undefined, "the other Pod was not tried");
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal((await store.get(pods, "default", "other"))?.spec?.nodeName, undefined);
    await store.delete(pods, "default", "stateful");
    await until(async () => (await store.get(pods, "default", "other"))?.spec?.nodeName === "a", "the room was not given back");
    assert.deepEqual(errors, []);
  });
});

test("an own write that the watch has overtaken does not bring an object back", () => {
  const seen: string[] = [];
  const objects = new WatchedObjects([pods], (_, previous, next, key) => {
    seen.push(key + ":" + (previous?.metadata.resourceVersion ?? "-") + ">" + (next?.metadata.resourceVersion ?? "-"));
  });
  const version = (resourceVersion: string): KubernetesObject => pod("web", {}, { resourceVersion });
  objects.seed(pods, [{ type: "ADDED", revision: "9", object: version("8") }]);
  objects.written(pods, version("10"));
  objects.record(pods, { type: "MODIFIED", revision: "10", object: version("10") });
  objects.flush();
  assert.deepEqual(seen, ["default/web:8>10"]);
  objects.record(pods, { type: "MODIFIED", revision: "11", object: version("11") });
  objects.record(pods, { type: "DELETED", revision: "12", object: version("11") });
  objects.written(pods, version("11"));
  objects.flush();
  assert.equal(objects.get(pods, "default/web"), undefined);
  assert.deepEqual(seen.slice(1), ["default/web:10>11", "default/web:11>-"]);
  // The next version has more digits.
  objects.record(pods, { type: "ADDED", revision: "99", object: version("99") });
  objects.written(pods, version("100"));
  objects.record(pods, { type: "MODIFIED", revision: "99", object: version("99") });
  objects.flush();
  assert.equal(objects.get(pods, "default/web")?.metadata.resourceVersion, "100");
});
