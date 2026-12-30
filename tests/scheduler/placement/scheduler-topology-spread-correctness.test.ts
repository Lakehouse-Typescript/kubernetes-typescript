import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { parseSchedulerConfiguration } from "../../../src/scheduler/scheduler-config.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const zoneKey = "topology.kubernetes.io/zone";
const hostnameKey = "kubernetes.io/hostname";
const rackKey = "example.com/rack";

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
  const node = (name: string, labels: Record<string, string>, taints: unknown[] = []) => store.create(nodes, {
    apiVersion: "v1", kind: "Node", metadata: { name, labels: { [hostnameKey]: name, ...labels } }, spec: { taints },
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] },
  });
  const pod = (name: string, spec: Record<string, unknown> = {}, labels: Record<string, string> = { app: "web" }) =>
    store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name, labels },
      spec: { containers: [{ name: "app" }], ...spec } });
  const get = async (name: string) => (await store.get(pods, "ns", name))?.spec?.nodeName;
  const close = async () => { scheduler.volumeBindings.close(); await store.close(); };
  return { scheduler, node, pod, get, close };
}

const spread = (topologyKey: string, whenUnsatisfiable = "DoNotSchedule") => ({
  maxSkew: 1, topologyKey, whenUnsatisfiable, labelSelector: { matchLabels: { app: "web" } },
});

test("hard spread still bounds skew when the incoming pod does not match its own selector", async () => {
  // Upstream Filter: skew = matchNum + selfMatchNum(0 here) - minMatchNum must stay <= maxSkew.
  for (const [residents, expected] of [[2, undefined], [1, "east"]] as const) {
    const f = fixture();
    try {
      await f.node("east", { [zoneKey]: "east" });
      // West is an eligible, empty domain (nodeTaintsPolicy defaults to Ignore) that the pod cannot use.
      await f.node("west", { [zoneKey]: "west" }, [{ key: "dedicated", value: "batch", effect: "NoSchedule" }]);
      for (let index = 0; index < residents; index++) await f.pod("east-" + index, { nodeName: "east" });
      await f.pod("incoming", { topologySpreadConstraints: [spread(zoneKey)] }, { app: "other" });
      await f.scheduler.reconcile();
      assert.equal(await f.get("incoming"), expected, `${residents} matching residents`);
    } finally { await f.close(); }
  }
});

test("hard spread ignores nodes that lack any hard constraint topology key", async () => {
  // Upstream calPreFilterState skips nodes failing nodeLabelsMatchSpreadConstraints, so the
  // zone-less node cannot become an empty hostname domain that pins the global minimum to zero.
  const f = fixture();
  try {
    await f.node("a", { [zoneKey]: "z1" });
    await f.node("b", { [zoneKey]: "z2" });
    await f.node("c", {});
    await f.pod("a-1", { nodeName: "a" });
    await f.pod("b-1", { nodeName: "b" });
    await f.pod("incoming", { topologySpreadConstraints: [spread(zoneKey), spread(hostnameKey)] });
    await f.scheduler.reconcile();
    assert.ok(["a", "b"].includes(String(await f.get("incoming"))));
  } finally { await f.close(); }
});

test("spread and required affinity need a real topology label even for object method names", async () => {
  for (const spec of [
    { topologySpreadConstraints: [spread("constructor")] },
    { affinity: { podAffinity: { requiredDuringSchedulingIgnoredDuringExecution: [
      { topologyKey: "constructor", labelSelector: { matchLabels: { app: "web" } } },
    ] } } },
  ]) {
    const f = fixture();
    try {
      await f.node("missing", {});
      await f.pod("incoming", spec);
      await f.scheduler.reconcile();
      assert.equal(await f.get("incoming"), undefined);
      await f.node("present", { constructor: "" });
      await f.scheduler.reconcile();
      assert.equal(await f.get("incoming"), "present");
    } finally { await f.close(); }
  }
});

test("soft spread ignores pods on nodes that lack any soft constraint topology key", async () => {
  // Upstream PreScore (requireAllTopologies for explicit constraints) does not count pods on
  // node c, which lacks the rack label, toward zone z1.
  const f = fixture();
  try {
    await f.node("a", { [zoneKey]: "z1", [rackKey]: "r1" });
    await f.node("b", { [zoneKey]: "z2", [rackKey]: "r2" });
    await f.node("c", { [zoneKey]: "z1" });
    for (const name of ["c-1", "c-2", "c-3"]) await f.pod(name, { nodeName: "c" });
    await f.pod("b-1", { nodeName: "b" });
    await f.pod("incoming", { topologySpreadConstraints: [
      spread(zoneKey, "ScheduleAnyway"), spread(rackKey, "ScheduleAnyway"),
    ] });
    await f.scheduler.reconcile();
    assert.equal(await f.get("incoming"), "a");
  } finally { await f.close(); }
});
