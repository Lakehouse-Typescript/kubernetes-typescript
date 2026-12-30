import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { defaultSchedulerProfile, parseSchedulerComponentConfiguration, parseSchedulerConfiguration } from "../../src/scheduler/scheduler-config.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";

function config(profiles: unknown[]): string {
  return JSON.stringify({ apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration", profiles });
}

async function until(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!await check()) {
    if (Date.now() > deadline) assert.fail("scheduler did not reach the expected state");
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
  }
}

test("scheduler profiles validate configuration and preserve explicit empty defaults", () => {
  const profiles = parseSchedulerConfiguration(config([
    { schedulerName: "default-scheduler" },
    { schedulerName: "packed", plugins: { score: { disabled: [{ name: "*" }], enabled: [{ name: "NodeResourcesFit", weight: 4 }] } },
      pluginConfig: [{ name: "NodeResourcesFit", args: { scoringStrategy: { type: "MostAllocated" } } },
        { name: "PodTopologySpread", args: { defaultingType: "List", defaultConstraints: [] } }] },
  ]));
  assert.equal(profiles[0]?.schedulerName, "default-scheduler");
  assert.equal(profiles[1]?.scoreWeights.NodeResourcesFit, 4);
  assert.equal(profiles[1]?.scoreWeights.NodeAffinity, 0);
  assert.equal(profiles[1]?.resourceScoring?.type, "MostAllocated");
  assert.deepEqual(profiles[1]?.defaultConstraints, []);
  assert.throws(() => parseSchedulerConfiguration(config([{ schedulerName: "same" }, { schedulerName: "same" }])), /unique/);
  assert.throws(() => parseSchedulerConfiguration(config([{}, { schedulerName: "other" }])), /schedulerName/);
  assert.throws(() => parseSchedulerConfiguration(config([{ plugins: { filter: { enabled: [{ name: "MissingPlugin" }] } } }])), /does not implement/);
  assert.throws(() => parseSchedulerConfiguration(config([{ pluginConfig: [{ name: "NodeResourcesFit", args: {
    scoringStrategy: { type: "RequestedToCapacityRatio", requestedToCapacityRatio: { shape: [
      { utilization: 80, score: 1 }, { utilization: 20, score: 2 },
    ] } },
  } }] }])), /increasing/);
  assert.throws(() => parseSchedulerConfiguration("apiVersion: x\napiVersion: y\n"), /invalid scheduler configuration/);
});

test("scheduler profile cycle validation rejects missing plugin dependencies", () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as {
    requirePluginCycleState(profile: ReturnType<typeof defaultSchedulerProfile>, pod: KubernetesObject): void;
    profileFor(pod: KubernetesObject): ReturnType<typeof defaultSchedulerProfile>;
  };
  const defaults = defaultSchedulerProfile();
  const remove = (point: keyof NonNullable<typeof defaults.plugins>, pluginName: string) => ({
    ...defaults,
    plugins: { ...defaults.plugins!, [point]: defaults.plugins![point].filter(({ name }) => name !== pluginName) },
  });
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
    spec: { containers: [{ name: "app" }] } };

  assert.throws(() => internal.requirePluginCycleState(remove("preFilter", "NodePorts"), pod),
    /NodePorts requires its PreFilter cycle state/);
  assert.throws(() => internal.requirePluginCycleState(remove("preScore", "TaintToleration"), pod),
    /TaintToleration requires its PreScore cycle state/);
  const featurePod: KubernetesObject = { ...pod, spec: { ...pod.spec, containers: [{ name: "app",
    restartPolicyRules: [{ action: "RestartAllContainers" }] }] } };
  assert.throws(() => internal.requirePluginCycleState(remove("preFilter", "NodeDeclaredFeatures"), featurePod),
    /NodeDeclaredFeatures requires its PreFilter cycle state/);
  assert.throws(() => internal.profileFor({ ...pod, spec: { schedulerName: "missing" } }), /unknown scheduler profile missing/);
  assert.throws(() => new DefaultScheduler(store, registry, {
    schedulerName: "named", profiles: [defaults],
  }), /schedulerName and profiles cannot be configured together/);
});

test("volume binding timeouts clear reservations, retry the Pod, and report expiry", async () => {
  const reported: unknown[] = [];
  const expired: Array<[string, number, boolean]> = [], released: string[] = [];
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry(), { onError: (error) => { reported.push(error); } });
  const internal = scheduler as unknown as {
    volumeBindings: { begin(pod: string, node: string, seconds: number): void; close(): void };
    volumeReservations: Map<string, unknown>;
    backoff?: {
      begin(pod: string): number; fail(pod: string, attempt: number, immediate: boolean): void;
      notify(resource: string, change: { object: KubernetesObject }): boolean;
    };
  };
  internal.backoff = { begin: (pod) => { assert.equal(pod, "default/web"); return 3; },
    fail: (pod, attempt, immediate) => { expired.push([pod, attempt, immediate]); },
    notify: (resource, change) => released.push(resource + " " + String(change.object.spec?.nodeName)) > 0 };
  internal.volumeReservations.set("default/web", { candidate: { name: "node" } });
  internal.volumeBindings.begin("default/web", "node-a", 0);
  try {
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
    assert.equal(internal.volumeReservations.has("default/web"), false);
    assert.deepEqual(expired, [["default/web", 3, true]]);
    assert.deepEqual(released, ["pods node"]);
    assert.equal(reported.length, 1);
    assert.match((reported[0] as Error).message, /volume binding timed out for Pod default\/web on node node-a/);
  } finally {
    internal.volumeBindings.close();
    await store.close();
  }
});

test("scheduler leader election accepts lease settings and validates durations", () => {
  const source = JSON.stringify({
    apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration",
    leaderElection: { leaderElect: true, resourceLock: "leases", resourceName: "scheduler-a",
      resourceNamespace: "system", leaseDuration: "1m30s", renewDeadline: "45s", retryPeriod: "1.5s" },
  });
  assert.deepEqual(parseSchedulerComponentConfiguration(source).leaderElection, {
    enabled: true, leaseName: "scheduler-a", namespace: "system", leaseDurationSeconds: 90,
    renewDeadlineMs: 45_000, retryPeriodMs: 1_500,
  });
  const invalid = (leaderElection: unknown) => JSON.stringify({
    apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration", leaderElection,
  });
  assert.throws(() => parseSchedulerComponentConfiguration(invalid({ leaseDuration: "1.5s" })), /whole number of seconds/);
  assert.throws(() => parseSchedulerComponentConfiguration(invalid({ retryPeriod: "soon" })), /duration/);
  assert.throws(() => parseSchedulerComponentConfiguration(invalid({ resourceLock: "endpoints" })), /leases/);
  assert.throws(() => parseSchedulerComponentConfiguration(JSON.stringify({
    apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration",
    podInitialBackoffSeconds: 20, podMaxBackoffSeconds: 10,
  })), /podMaxBackoffSeconds/);
});

test("a newly available node wakes a failed Pod after its backoff", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new MemoryObjectStore();
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "p", namespace: "default" },
    spec: { containers: [{ name: "app" }] } });
  const controller = new AbortController();
  const running = new DefaultScheduler(store, registry, { podInitialBackoffSeconds: 2 }).run(controller.signal);
  try {
    await until(async () => (await store.get(pods, "default", "p"))?.status?.conditions !== undefined);
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "n" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await new Promise<void>((resolve) => setTimeout(resolve, 50));
    assert.equal((await store.get(pods, "default", "p"))?.spec?.nodeName, undefined);
    await until(async () => (await store.get(pods, "default", "p"))?.spec?.nodeName === "n");
  } finally {
    controller.abort();
    await running;
  }
});

test("no Pod is judged before every watch has delivered its first state", async () => {
  let releaseNodeWatch: () => void = () => {};
  const gate = new Promise<void>((resolve) => { releaseNodeWatch = resolve; });
  class DelayedNodeWatchStore extends MemoryObjectStore {
    override async watch(options: WatchOptions): Promise<WatchSubscription> {
      if (options.resource.plural === "nodes") await gate;
      return super.watch(options);
    }
  }
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new DelayedNodeWatchStore();
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "p", namespace: "default" },
    spec: { containers: [{ name: "app" }] } });
  const controller = new AbortController();
  const running = new DefaultScheduler(store, registry).run(controller.signal);
  try {
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal((await store.get(pods, "default", "p"))?.status?.conditions, undefined);
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "n" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    releaseNodeWatch();
    await until(async () => (await store.get(pods, "default", "p"))?.spec?.nodeName === "n");
  } finally {
    releaseNodeWatch();
    controller.abort();
    await running;
  }
});

test("feasible-node sampling rotates across scheduling cycles", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new MemoryObjectStore();
  for (let index = 0; index < 105; index++) {
    const name = "node-" + String(index).padStart(3, "0");
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  }
  const profiles = parseSchedulerConfiguration(JSON.stringify({
    apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration", percentageOfNodesToScore: 1,
    profiles: [{ schedulerName: "default-scheduler", plugins: {
      score: { disabled: [{ name: "*" }], enabled: [{ name: "NodeAffinity" }] },
    } }],
  }));
  for (const name of ["first", "second"]) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" },
      spec: { containers: [{ name: "app" }], affinity: { nodeAffinity: {
        preferredDuringSchedulingIgnoredDuringExecution: [{ weight: 100, preference: {
          matchFields: [{ key: "metadata.name", operator: "In", values: ["node-104"] }],
        } }],
      } } } });
  }
  const controller = new AbortController();
  const running = new DefaultScheduler(store, registry, { profiles }).run(controller.signal);
  try {
    await until(async () => (await store.get(pods, "default", "second"))?.spec?.nodeName !== undefined);
    assert.notEqual((await store.get(pods, "default", "first"))?.spec?.nodeName, "node-104");
    assert.equal((await store.get(pods, "default", "second"))?.spec?.nodeName, "node-104");
  } finally {
    controller.abort();
    await running;
  }
  assert.throws(() => parseSchedulerConfiguration(JSON.stringify({
    apiVersion: "kubescheduler.config.k8s.io/v1", kind: "KubeSchedulerConfiguration", percentageOfNodesToScore: 101,
  })), /percentageOfNodesToScore/);
});

test("extended resource delegation is scoped to the selected profile", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new MemoryObjectStore();
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "a" },
    status: { allocatable: { cpu: "1", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  const profiles = parseSchedulerConfiguration(config([
    { schedulerName: "default-scheduler" },
    { schedulerName: "by-name", pluginConfig: [{ name: "NodeResourcesFit", args: { ignoredResources: ["example.com/gpu", "cpu"] } }] },
    { schedulerName: "by-group", pluginConfig: [{ name: "NodeResourcesFit", args: { ignoredResourceGroups: ["example.com"] } }] },
  ]));
  for (const [name, schedulerName, cpu] of [
    ["named", "by-name", "100m"], ["grouped", "by-group", "100m"],
    ["standard", "default-scheduler", "100m"], ["native", "by-name", "2"],
  ]) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" },
      spec: { schedulerName, containers: [{ name: "app", resources: {
        requests: { cpu, ...(name === "native" ? {} : { "example.com/gpu": "1" }) },
      } }] } });
  }
  const controller = new AbortController();
  const running = new DefaultScheduler(store, registry, { profiles }).run(controller.signal);
  try {
    await until(async () => (await store.get(pods, "default", "grouped"))?.spec?.nodeName !== undefined &&
      (await store.get(pods, "default", "named"))?.spec?.nodeName !== undefined);
    assert.equal((await store.get(pods, "default", "named"))?.spec?.nodeName, "a");
    assert.equal((await store.get(pods, "default", "standard"))?.spec?.nodeName, undefined);
    assert.equal((await store.get(pods, "default", "native"))?.spec?.nodeName, undefined);
    assert.throws(() => parseSchedulerConfiguration(config([{ pluginConfig: [
      { name: "NodeResourcesFit", args: { ignoredResourceGroups: ["example.com/gpu"] } },
    ] }])), /invalid resource name/);
  } finally {
    controller.abort();
    await running;
  }
});

test("image locality can drive placement through a configured score plugin", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new MemoryObjectStore();
  for (const name of ["cached", "empty"]) {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" },
        conditions: [{ type: "Ready", status: "True" }],
        images: name === "cached" ? [{ names: ["app:latest"], sizeBytes: 600 * 1024 * 1024 }] : [] } });
  }
  const profiles = parseSchedulerConfiguration(config([{ schedulerName: "default-scheduler",
    plugins: { score: { disabled: [{ name: "*" }], enabled: [{ name: "ImageLocality" }] } },
    pluginConfig: [{ name: "NodeResourcesBalancedAllocation", args: { resources: [{ name: "cpu" }] } }] }]));
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "p", namespace: "default" },
    spec: { containers: [{ name: "app", image: "app" }] } });
  const controller = new AbortController();
  const running = new DefaultScheduler(store, registry, { profiles }).run(controller.signal);
  try {
    await until(async () => (await store.get(pods, "default", "p"))?.spec?.nodeName !== undefined);
    assert.equal((await store.get(pods, "default", "p"))?.spec?.nodeName, "cached");
  } finally {
    controller.abort();
    await running;
  }
});

test("resource scoring accounts for default requests without reserving them for fit", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new MemoryObjectStore();
  for (const name of ["a", "b"]) {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  }
  for (let index = 0; index < 10; index++) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "empty-" + index, namespace: "default" },
      spec: { nodeName: "a", containers: [{ name: "app" }] } });
  }
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "requested", namespace: "default" },
    spec: { nodeName: "b", containers: [{ name: "app", resources: { requests: { cpu: "500m", memory: "1Gi" } } }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "pending", namespace: "default" },
    spec: { containers: [{ name: "app" }] } });
  const profiles = parseSchedulerConfiguration(config([{ schedulerName: "default-scheduler",
    plugins: { score: { disabled: [{ name: "*" }], enabled: [{ name: "NodeResourcesFit" }] } } }]));
  const controller = new AbortController();
  const running = new DefaultScheduler(store, registry, { profiles }).run(controller.signal);
  try {
    await until(async () => (await store.get(pods, "default", "pending"))?.spec?.nodeName !== undefined);
    assert.equal((await store.get(pods, "default", "pending"))?.spec?.nodeName, "b");
  } finally {
    controller.abort();
    await running;
  }
});

test("custom topology defaults and ratio scoring affect placement", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  const services = registry.getByPlural("services");
  assert.ok(pods);
  assert.ok(nodes);
  assert.ok(services);
  const store = new MemoryObjectStore();
  for (const [name, zone] of [["a", "one"], ["b", "two"]] as const) {
    await store.create(nodes, { apiVersion: "v1", kind: "Node",
      metadata: { name, labels: { "topology.kubernetes.io/zone": zone } },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  }
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { selector: { app: "web" } } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "existing", namespace: "default", labels: { app: "web" } },
    spec: { nodeName: "a", containers: [{ name: "app", resources: { requests: { cpu: "2" } } }] } });
  const profiles = parseSchedulerConfiguration(config([
    { schedulerName: "topology", pluginConfig: [{ name: "PodTopologySpread", args: {
      defaultingType: "List", defaultConstraints: [{ maxSkew: 1, topologyKey: "topology.kubernetes.io/zone", whenUnsatisfiable: "DoNotSchedule" }],
    } }] },
    { schedulerName: "ratio", plugins: { score: { disabled: [{ name: "*" }], enabled: [{ name: "NodeResourcesFit" }] } },
      pluginConfig: [{ name: "NodeResourcesFit", args: { scoringStrategy: {
        type: "RequestedToCapacityRatio", resources: [{ name: "cpu" }],
        requestedToCapacityRatio: { shape: [{ utilization: 0, score: 0 }, { utilization: 75, score: 10 }, { utilization: 100, score: 0 }] },
      } } }] },
  ]));
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "ratio", namespace: "default" },
    spec: { schedulerName: "ratio", containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] } });
  const controller = new AbortController();
  const running = new DefaultScheduler(store, registry, { profiles }).run(controller.signal);
  try {
    await until(async () => (await store.get(pods, "default", "ratio"))?.spec?.nodeName !== undefined);
    assert.equal((await store.get(pods, "default", "ratio"))?.spec?.nodeName, "a");
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "spread", namespace: "default", labels: { app: "web" } },
      spec: { schedulerName: "topology", containers: [{ name: "app" }] } });
    await until(async () => (await store.get(pods, "default", "spread"))?.spec?.nodeName !== undefined);
    assert.equal((await store.get(pods, "default", "spread"))?.spec?.nodeName, "b");
  } finally {
    controller.abort();
    await running;
  }
});

test("named profiles apply independent affinity and resource scoring in one scheduling queue", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods");
  const nodes = registry.getByPlural("nodes");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new MemoryObjectStore();
  for (const [name, pool] of [["a", "blue"], ["b", "blue"], ["c", "green"]] as const) {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name, labels: { pool } },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  }
  for (const [name, nodeName, cpu] of [["used-a", "a", "3"], ["used-b", "b", "1"]]) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" },
      spec: { nodeName, containers: [{ name: "app", resources: { requests: { cpu } } }] } });
  }
  const profiles = parseSchedulerConfiguration(config([
    { schedulerName: "packed", plugins: { score: { disabled: [{ name: "*" }], enabled: [{ name: "NodeResourcesFit" }] } },
      pluginConfig: [
        { name: "NodeResourcesFit", args: { scoringStrategy: { type: "MostAllocated", resources: [{ name: "cpu" }] } } },
        { name: "NodeAffinity", args: { addedAffinity: { requiredDuringSchedulingIgnoredDuringExecution: {
          nodeSelectorTerms: [{ matchExpressions: [{ key: "pool", operator: "In", values: ["blue"] }] }],
        } } } },
      ] },
    { schedulerName: "spread", plugins: { score: { disabled: [{ name: "*" }], enabled: [{ name: "NodeResourcesFit" }] } },
      pluginConfig: [
        { name: "NodeResourcesFit", args: { scoringStrategy: { type: "LeastAllocated", resources: [{ name: "cpu" }] } } },
        { name: "NodeAffinity", args: { addedAffinity: { requiredDuringSchedulingIgnoredDuringExecution: {
          nodeSelectorTerms: [{ matchExpressions: [{ key: "pool", operator: "In", values: ["blue"] }] }],
        } } } },
      ] },
  ]));
  for (const schedulerName of ["packed", "spread", "unhandled"]) {
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: schedulerName, namespace: "default" },
      spec: { schedulerName, containers: [{ name: "app", resources: { requests: { cpu: "100m" } } }] } });
  }
  const controller = new AbortController();
  const errors: unknown[] = [];
  const running = new DefaultScheduler(store, registry, { profiles, onError: (error) => errors.push(error) }).run(controller.signal);
  try {
    await until(async () => (await store.get(pods, "default", "spread"))?.spec?.nodeName !== undefined);
    assert.equal((await store.get(pods, "default", "packed"))?.spec?.nodeName, "a");
    assert.equal((await store.get(pods, "default", "spread"))?.spec?.nodeName, "b");
    assert.equal((await store.get(pods, "default", "unhandled"))?.spec?.nodeName, undefined);
    assert.deepEqual(errors, []);
  } finally {
    controller.abort();
    await running;
  }
});
