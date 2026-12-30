import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { OwnerReference } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { parseSchedulerConfiguration } from "../../../src/scheduler/scheduler-config.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const profiles = parseSchedulerConfiguration(JSON.stringify({
    apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration",
    profiles: [{ schedulerName: "default-scheduler", plugins: {
      score: { disabled: [{ name: "*" }], enabled: [{ name: "PodTopologySpread" }] },
    } }],
  }));
  const scheduler = new DefaultScheduler(store, registry, { profiles }) as unknown as {
    reconcile(): Promise<void>; volumeBindings: { close(): void };
  };
  const node = (name: string, zone?: string, pool = "selected", taints: unknown[] = []) => store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name, labels: {
      "kubernetes.io/hostname": name, pool, ...(zone === undefined ? {} : { "topology.kubernetes.io/zone": zone }),
    } }, spec: { taints }, status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" },
      conditions: [{ type: "Ready", status: "True" }] },
  });
  const pod = (name: string, spec: Record<string, unknown> = {}, labels: Record<string, string> = { app: "web" }, owner?: OwnerReference) =>
    store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name, labels,
      ...(owner === undefined ? {} : { ownerReferences: [owner] }) }, spec: { containers: [{ name: "app" }], ...spec } });
  const get = async (name: string) => (await store.get(pods, "ns", name))?.spec?.nodeName;
  const close = async () => { scheduler.volumeBindings.close(); await store.close(); };
  return { registry, store, scheduler, node, pod, get, close };
}

const zoneKey = "topology.kubernetes.io/zone";
const constraint = (overrides: Record<string, unknown> = {}) => ({
  maxSkew: 1, topologyKey: zoneKey, whenUnsatisfiable: "DoNotSchedule", labelSelector: { matchLabels: { app: "web" } }, ...overrides,
});

test("hard spread counts matching tenants and excludes nodes without the topology key", async () => {
  const f = fixture();
  try {
    await f.node("east", "east"); await f.node("west", "west"); await f.node("unlabeled");
    await f.pod("east-web", { nodeName: "east" }, { app: "web", tenant: "one" });
    await f.pod("west-other", { nodeName: "west" }, { app: "web", tenant: "two" });
    await f.pod("incoming", { topologySpreadConstraints: [constraint({ matchLabelKeys: ["tenant"] })] }, { app: "web", tenant: "one" });
    await f.scheduler.reconcile();
    assert.equal(await f.get("incoming"), "west");
  } finally { await f.close(); }
});

test("spread selectors handle empty requirements, expressions, and missing match keys", async () => {
  const cases: Array<{
    name: string;
    selector: Record<string, unknown>;
    matchLabelKeys?: string[];
    incomingLabels?: Record<string, string>;
    residentLabels?: Record<string, string>;
    expectedNode: string;
  }> = [
    { name: "empty selector", selector: {}, expectedNode: "east" },
    { name: "expression-only selector", selector: { matchExpressions: [{ key: "app", operator: "In", values: ["web"] }] },
      expectedNode: "west" },
    { name: "active match key", selector: {}, matchLabelKeys: ["tenant"],
      incomingLabels: { tenant: "one" }, residentLabels: { tenant: "one" }, expectedNode: "west" },
    { name: "missing match key", selector: {}, matchLabelKeys: ["tenant"], expectedNode: "east" },
  ];

  for (const scenario of cases) {
    const f = fixture();
    try {
      await f.node("east", "east");
      await f.node("west", "west");
      await f.pod("resident", { nodeName: "east" }, scenario.residentLabels ?? { app: "web" });
      await f.pod("incoming", {
        topologySpreadConstraints: [constraint({
          labelSelector: scenario.selector,
          ...(scenario.matchLabelKeys === undefined ? {} : { matchLabelKeys: scenario.matchLabelKeys }),
        })],
      }, scenario.incomingLabels ?? { app: "web" });
      await f.scheduler.reconcile();
      assert.equal(await f.get("incoming"), scenario.expectedNode, scenario.name);
    } finally { await f.close(); }
  }
});

test("spread domain counts honor node affinity and taint policies", async () => {
  for (const policy of ["affinity", "taints"] as const) {
    for (const honor of [true, false]) {
      const f = fixture();
      try {
        await f.node("east", "east"); await f.node("west", "west");
        await f.node("other", "other", policy === "affinity" ? "other" : "selected",
          policy === "taints" ? [{ key: "dedicated", value: "other", effect: "NoSchedule" }] : []);
        await f.pod("east-1", { nodeName: "east" }); await f.pod("east-2", { nodeName: "east" });
        await f.pod("west-1", { nodeName: "west" });
        const spread = constraint(policy === "affinity" ? { nodeAffinityPolicy: honor ? "Honor" : "Ignore" }
          : { nodeTaintsPolicy: honor ? "Honor" : "Ignore" });
        await f.pod("incoming", { nodeSelector: { pool: "selected" }, topologySpreadConstraints: [spread] });
        await f.scheduler.reconcile();
        assert.equal(await f.get("incoming"), honor ? "west" : undefined, `${policy}, honor=${honor}`);
      } finally { await f.close(); }
    }
  }
});

test("soft spread prefers the least populated topology and respects minimum domains", async () => {
  const f = fixture();
  try {
    await f.node("east", "east"); await f.node("west", "west"); await f.node("unlabeled");
    await f.pod("east-1", { nodeName: "east" }); await f.pod("east-2", { nodeName: "east" });
    await f.pod("soft", { topologySpreadConstraints: [constraint({ whenUnsatisfiable: "ScheduleAnyway" })] });
    await f.scheduler.reconcile();
    assert.equal(await f.get("soft"), "west");
    await f.pod("hard", { topologySpreadConstraints: [constraint({ minDomains: 3 })] });
    await f.scheduler.reconcile();
    assert.equal(await f.get("hard"), undefined);
  } finally { await f.close(); }
});

test("hard spread keeps the minimum across domains and checks missing topology keys", async () => {
  const f = fixture();
  try {
    await f.node("east", "east"); await f.node("west", "west");
    await f.node("north", "north"); await f.node("unlabeled");
    await f.pod("east-1", { nodeName: "east" }); await f.pod("east-2", { nodeName: "east" });
    await f.pod("west-1", { nodeName: "west" }); await f.pod("north-1", { nodeName: "north" });
    await f.pod("incoming", { topologySpreadConstraints: [constraint()] });
    await f.scheduler.reconcile();
    assert.ok(["west", "north"].includes(String(await f.get("incoming"))));
  } finally { await f.close(); }

  const unmatched = fixture();
  try {
    await unmatched.node("east", "east"); await unmatched.node("unlabeled");
    await unmatched.pod("resident", { nodeName: "east" });
    await unmatched.pod("incoming", { topologySpreadConstraints: [constraint()] }, { app: "other" });
    await unmatched.scheduler.reconcile();
    assert.equal(await unmatched.get("incoming"), "east");
  } finally { await unmatched.close(); }
});

test("default spread derives selectors from Services and workload owners", async () => {
  for (const ownerKind of ["Service", "ReplicationController", "ReplicaSet", "StatefulSet"] as const) {
    const f = fixture();
    try {
      await f.node("east", "east"); await f.node("west", "west");
      let owner: OwnerReference | undefined;
      if (ownerKind === "Service") {
        await f.store.create(f.registry.getByPlural("services")!, { apiVersion: "v1", kind: "Service",
          metadata: { name: "web", namespace: "ns" }, spec: { selector: { app: "web" } } });
      } else {
        const core = ownerKind === "ReplicationController", group = core ? "" : "apps", apiVersion = core ? "v1" : "apps/v1";
        const plural = ownerKind === "ReplicationController" ? "replicationcontrollers" : ownerKind.toLowerCase() + "s";
        const resource = f.registry.getByPlural(plural, group, "v1")!;
        await f.store.create(resource, { apiVersion, kind: ownerKind, metadata: { name: "web", namespace: "ns" },
          spec: { selector: core ? { app: "web" } : { matchLabels: { app: "web" } } } });
        owner = { apiVersion, kind: ownerKind, name: "web", uid: "web", controller: true };
      }
      await f.pod("existing", { nodeName: "east" });
      await f.pod("incoming", {}, { app: "web" }, owner);
      await f.scheduler.reconcile();
      assert.equal(await f.get("incoming"), "west", ownerKind);
    } finally { await f.close(); }
  }
});
