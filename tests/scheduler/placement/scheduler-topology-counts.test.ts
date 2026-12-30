import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import type { DynamicResourceAllocationState } from "../../../src/scheduler/dynamic-resource-allocation.js";
import type { VolumeSchedulingState } from "../../../src/scheduler/scheduler-volume-filters.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface SchedulerInternals {
  topologyPodCountCaches: WeakMap<KubernetesObject[], { entries: Map<string, unknown>; changes: unknown[] }> | undefined;
  defaultTopologySelectorCaches: WeakMap<object, Map<string, unknown>> | undefined;
  updatePodIndexes(pods: KubernetesObject[], previous: KubernetesObject | undefined, next: KubernetesObject): void;
  candidatesForPod(
    pod: KubernetesObject, pods: KubernetesObject[], nodes: KubernetesObject[], namespaces: KubernetesObject[],
    usage: Map<string, Map<string, bigint>>, ports: Map<string, never[]>, storage: VolumeSchedulingState & {
      capacities: KubernetesObject[]; assumedVolumeClaims: Map<string, string>;
    }, dynamic: DynamicResourceAllocationState, selectors: {
      services: KubernetesObject[]; replicationControllers: KubernetesObject[]; replicaSets: KubernetesObject[]; statefulSets: KubernetesObject[];
    }, allCandidates: boolean,
  ): Promise<Array<{ name: string; score: number; topologySpreadScore: number }>>;
}

test("topology counts follow Pod changes and agree with direct selection", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const cached = new DefaultScheduler(store, registry) as unknown as SchedulerInternals;
  const direct = new DefaultScheduler(store, registry) as unknown as SchedulerInternals;
  const directCaches = direct.topologyPodCountCaches;
  const directSelectorCaches = direct.defaultTopologySelectorCaches;
  const nodes: KubernetesObject[] = ["a", "b", "c", "d"].map((name, index) => ({
    apiVersion: "v1", kind: "Node",
    metadata: { name, labels: { "kubernetes.io/hostname": name, zone: index < 2 ? "east" : "west", pool: index === 3 ? "other" : "main" } },
    spec: { taints: index === 2 ? [{ key: "dedicated", value: "other", effect: "NoSchedule" }] : [] },
    status: { allocatable: { cpu: "100", memory: "100Gi", pods: "1000" }, conditions: [{ type: "Ready", status: "True" }] },
  }));
  const pods: KubernetesObject[] = Array.from({ length: 160 }, (_, index) => ({
    apiVersion: "v1", kind: "Pod",
    metadata: { name: "pod-" + index, namespace: index % 9 === 0 ? "other" : "default", uid: "pod-" + index,
      labels: { app: index % 3 === 0 ? "api" : "web", tenant: String(index % 2) },
      ...(index % 17 === 0 ? { deletionTimestamp: "2026-01-01T00:00:00Z" } : {}) },
    spec: { nodeName: ["a", "b", "c", "d", "missing"][index % 5] },
  }));
  const storage = { claimsByKey: new Map(), volumesByName: new Map(), storageClassesByName: new Map(),
    csiDriversByName: new Map(), csiNodesByName: new Map(), volumeAttachments: [], capacities: [], assumedVolumeClaims: new Map() };
  const dynamic: DynamicResourceAllocationState = { claimsByKey: new Map(), deviceClassesByName: new Map(),
    deviceClassesByExtendedResourceName: new Map(), devices: [], devicesById: new Map(), incompletePools: [], sharedCountersByPool: new Map() };
  const selectors: { services: KubernetesObject[]; replicationControllers: KubernetesObject[];
    replicaSets: KubernetesObject[]; statefulSets: KubernetesObject[] } = {
    services: Array.from({ length: 40 }, (_, index) => ({ apiVersion: "v1", kind: "Service",
      metadata: { name: "service-" + index, namespace: "default" },
      spec: { selector: index === 39 ? { app: "web" } : { app: "other-" + index } } })),
    replicationControllers: [], statefulSets: [],
    replicaSets: [{ apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name: "web", namespace: "default" },
      spec: { selector: { matchLabels: { tenant: "1" } } } }],
  };
  const constraint = (overrides: Record<string, unknown> = {}) => ({
    maxSkew: 2, topologyKey: "zone", whenUnsatisfiable: "ScheduleAnyway", labelSelector: { matchLabels: { app: "web" } },
    ...overrides,
  });
  const pending = (spec: Record<string, unknown>): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name: "pending", namespace: "default", uid: "pending", labels: { app: "web", tenant: "1" } },
    spec: { containers: [{ name: "app" }], ...spec },
  });
  const compare = async (item: KubernetesObject, resources = selectors) => {
    const run = async (scheduler: SchedulerInternals) => {
      if (scheduler === direct) {
        direct.topologyPodCountCaches = undefined;
        direct.defaultTopologySelectorCaches = undefined;
      }
      try {
        return (await scheduler.candidatesForPod(item, pods, nodes, [], new Map(), new Map(), storage, dynamic, resources, true))
          .map(({ name, score, topologySpreadScore }) => [name, score, topologySpreadScore]);
      } finally {
        if (scheduler === direct) {
          direct.topologyPodCountCaches = directCaches;
          direct.defaultTopologySelectorCaches = directSelectorCaches;
        }
      }
    };
    assert.deepEqual(await run(cached), await run(direct));
  };
  try {
    await compare(pending({}));
    assert.ok(cached.topologyPodCountCaches?.has(pods));
    assert.ok(cached.defaultTopologySelectorCaches?.has(selectors));
    const owned = pending({});
    owned.metadata.ownerReferences = [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true }];
    await compare(owned);
    await compare(owned, { ...selectors, replicaSets: [] });
    const other = pending({});
    other.metadata.labels = { app: "other-1", tenant: "0" };
    await compare(other);
    for (const spec of [
      { topologySpreadConstraints: [constraint({ whenUnsatisfiable: "DoNotSchedule", minDomains: 2 })] },
      { nodeSelector: { pool: "main" }, topologySpreadConstraints: [constraint({ nodeTaintsPolicy: "Honor" })] },
      { tolerations: [{ key: "dedicated", operator: "Exists" }], topologySpreadConstraints: [constraint({ nodeTaintsPolicy: "Honor" })] },
      { topologySpreadConstraints: [constraint({ labelSelector: { matchExpressions: [{ key: "app", operator: "In", values: ["web"] }] } })] },
      { topologySpreadConstraints: [constraint({ labelSelector: {}, matchLabelKeys: ["tenant"] })] },
      { topologySpreadConstraints: [constraint({ labelSelector: { matchLabels: { tenant: "1", app: "web" } } }),
        constraint({ labelSelector: { matchLabels: { app: "web", tenant: "1" } }, topologyKey: "kubernetes.io/hostname" })] },
    ]) await compare(pending(spec));

    for (let index = 0; index < 70; index++) {
      const previous = pods[index]!;
      const next: KubernetesObject = { ...previous, metadata: { ...previous.metadata, namespace: index % 4 === 0 ? "other" : "default",
        labels: { app: index % 2 === 0 ? "web" : "api", tenant: String(index % 3) },
        deletionTimestamp: index % 7 === 0 ? "2026-01-01T00:00:00Z" : undefined },
        spec: { ...previous.spec, nodeName: index % 6 === 0 ? undefined : ["d", "c", "b", "a"][index % 4] } };
      cached.updatePodIndexes(pods, previous, next);
      direct.updatePodIndexes(pods, previous, next);
      pods[index] = next;
      if (index % 5 === 0) await compare(pending({ topologySpreadConstraints: [constraint()] }));
    }
    await compare(pending({}));
    for (let index = 0; index < 20; index++) {
      await compare(pending({ topologySpreadConstraints: [constraint({ labelSelector: { matchLabels: { app: "web", revision: String(index) } } })] }));
    }
    await compare(pending({}));
    const added: KubernetesObject = { apiVersion: "v1", kind: "Pod",
      metadata: { name: "added", namespace: "default", labels: { app: "web" } }, spec: { nodeName: "a" } };
    cached.updatePodIndexes(pods, undefined, added);
    direct.updatePodIndexes(pods, undefined, added);
    pods.push(added);
    await compare(pending({}));
  } finally { await store.close(); }
});

test("hard topology candidates agree with domain counts across varied clusters", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry()) as unknown as SchedulerInternals;
  const storage = { claimsByKey: new Map(), volumesByName: new Map(), storageClassesByName: new Map(),
    csiDriversByName: new Map(), csiNodesByName: new Map(), volumeAttachments: [], capacities: [], assumedVolumeClaims: new Map() };
  const dynamic: DynamicResourceAllocationState = { claimsByKey: new Map(), deviceClassesByName: new Map(),
    deviceClassesByExtendedResourceName: new Map(), devices: [], devicesById: new Map(), incompletePools: [], sharedCountersByPool: new Map() };
  const resources = { services: [], replicationControllers: [], replicaSets: [], statefulSets: [] };
  let seed = 0x7c390bf1;
  const random = (limit: number) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return (seed >>> 8) % limit;
  };
  try {
    for (let trial = 0; trial < 100; trial++) {
      const nodeLabels = Array.from({ length: 3 + random(8) }, (_, index): Record<string, string> => ({
        "kubernetes.io/hostname": `node-${index}`, ...(random(5) ? { zone: `zone-${random(3)}` } : {}),
      }));
      const nodes: KubernetesObject[] = nodeLabels.map((labels, index) => ({ apiVersion: "v1", kind: "Node",
        metadata: { name: `node-${index}`, labels }, status: { allocatable: { cpu: "100", memory: "100Gi", pods: "1000" },
          conditions: [{ type: "Ready", status: "True" }] } }));
      const residents = Array.from({ length: random(160) }, () => ({ node: random(nodes.length + 1),
        app: random(2) ? "web" : "api", tenant: random(2) ? "one" : "two",
        namespace: random(4) ? "default" : "other", deleted: random(8) === 0 }));
      const pods: KubernetesObject[] = residents.map((resident, index) => ({ apiVersion: "v1", kind: "Pod",
        metadata: { name: `resident-${index}`, namespace: resident.namespace, labels: { app: resident.app, tenant: resident.tenant },
          ...(resident.deleted ? { deletionTimestamp: "2026-01-01T00:00:00Z" } : {}) },
        spec: resident.node < nodes.length ? { nodeName: `node-${resident.node}` } : {} }));
      const incomingLabels = { app: random(2) ? "web" : "api", tenant: random(2) ? "one" : "two" };
      const constraints = Array.from({ length: 1 + random(3) }, () => ({
        topologyKey: random(2) ? "zone" : "kubernetes.io/hostname", maxSkew: 1 + random(3), minDomains: 1 + random(4),
        whenUnsatisfiable: "DoNotSchedule", labelSelector: { matchLabels: random(2) ? { app: "web" } : { tenant: "one" } },
      }));
      const incoming: KubernetesObject = { apiVersion: "v1", kind: "Pod",
        metadata: { name: "incoming", namespace: "default", labels: incomingLabels },
        spec: { containers: [{ name: "app" }], topologySpreadConstraints: constraints } };
      const expected = nodeLabels.flatMap((labels, index) => constraints.every((constraint) => {
        const domain = labels[constraint.topologyKey];
        if (domain === undefined) return false;
        const counts = new Map<string, number>();
        // Upstream counts only nodes carrying every hard constraint topology key.
        const hasAllKeys = (other: Record<string, string> | undefined) =>
          other !== undefined && constraints.every((item) => other[item.topologyKey] !== undefined);
        for (const other of nodeLabels) {
          const value = other[constraint.topologyKey];
          if (value !== undefined && hasAllKeys(other)) counts.set(value, 0);
        }
        const [key, value] = Object.entries(constraint.labelSelector.matchLabels)[0]!;
        for (const resident of residents) {
          if (resident.deleted || resident.namespace !== "default" || resident[key as "app" | "tenant"] !== value) continue;
          if (!hasAllKeys(nodeLabels[resident.node])) continue;
          const residentDomain = nodeLabels[resident.node]?.[constraint.topologyKey];
          if (residentDomain !== undefined) counts.set(residentDomain, (counts.get(residentDomain) ?? 0) + 1);
        }
        // A Pod outside its own selector contributes selfMatchNum 0 but is still bound by the skew.
        const selfMatch = incomingLabels[key as "app" | "tenant"] === value ? 1 : 0;
        const minimum = counts.size < constraint.minDomains ? 0 : Math.min(...counts.values());
        return (counts.get(domain) ?? 0) + selfMatch - minimum <= constraint.maxSkew;
      }) ? [`node-${index}`] : []);
      const candidates = await scheduler.candidatesForPod(incoming, pods, nodes, [], new Map(), new Map(), storage, dynamic, resources, true);
      assert.deepEqual(candidates.map((candidate) => candidate.name).sort(), expected.sort(), `cluster ${trial}`);
    }
  } finally { await store.close(); }
});
