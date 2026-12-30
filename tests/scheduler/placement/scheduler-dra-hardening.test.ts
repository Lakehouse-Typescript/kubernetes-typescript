import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { DynamicResourceAllocator } from "../../../src/scheduler/dynamic-resource-allocation.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Value = Record<string, unknown>;
interface Result { request: string; pool: string; device: string; adminAccess?: boolean }

const registry = new ResourceRegistry();
const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
const claims = registry.getByPlural("resourceclaims", "resource.k8s.io", "v1")!;
const driver = "gpu.example.com";

function fixture() {
  const store = new MemoryObjectStore();
  const allocator = new DynamicResourceAllocator(store, registry);
  const node = (name: string, cpu = "4"): KubernetesObject => ({
    apiVersion: "v1", kind: "Node", metadata: { name, labels: { "kubernetes.io/hostname": name, zone: "z-" + name } },
    status: { allocatable: { cpu, memory: "8Gi", pods: "110" }, conditions: [{ type: "Ready", status: "True" }] },
  });
  const create = (plural: string, kind: string, name: string, spec: Value, extra: Value = {}) =>
    store.create(registry.getByPlural(plural, "resource.k8s.io", "v1")!, {
      apiVersion: "resource.k8s.io/v1", kind, spec, ...extra,
      metadata: { name, ...(plural === "resourceclaims" ? { namespace: "default", uid: name } : {}) },
    });
  const slice = (name: string, devices: Value[], spec: Value = {}, pool: Value = {}) => create("resourceslices", "ResourceSlice", name, {
    driver, pool: { name, generation: 1, resourceSliceCount: 1, ...pool }, allNodes: true, devices, ...spec,
  });
  const deviceClass = (name = "gpu", spec: Value = {}) => create("deviceclasses", "DeviceClass", name, spec);
  const claim = (name: string, exactly: Value = {}, devices: Value = {}) => create("resourceclaims", "ResourceClaim", name, {
    devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu", ...exactly } }], ...devices },
  });
  const allocated = async (name: string, results: Value[]) => {
    const object = await claim(name);
    object.status = { allocation: { devices: { results: results.map((result) => ({ request: "gpu", driver, ...result })) } } };
    await store.update(claims, object, object.metadata.resourceVersion);
  };
  const pod = (name: string, claimName = name, extra: Value = {}): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: "pod-" + name },
    spec: { containers: [{ name: "app", resources: { requests: { cpu: "1" } } }],
      resourceClaims: [{ name: "gpu", resourceClaimName: claimName }], ...extra },
    status: { phase: extra.nodeName === undefined ? "Pending" : "Running" },
  });
  const allocate = async (name: string, on = node("a")): Promise<Value | undefined> =>
    allocator.planForNode(pod(name), on, await allocator.listState())?.[0]?.allocation;
  const devices = async (name: string, on?: KubernetesObject): Promise<string[] | undefined> =>
    ((await allocate(name, on))?.devices as { results: Result[] } | undefined)?.results.map(({ pool, device }) => pool + "/" + device);
  return { store, allocator, node, create, slice, deviceClass, claim, allocated, pod, allocate, devices };
}

async function withFixture(run: (f: ReturnType<typeof fixture>) => Promise<void>): Promise<void> {
  const f = fixture();
  try { await run(f); } finally { await f.store.close(); }
}

test("device selectors see typed attributes, capacities and unknown domains", () => withFixture(async (f) => {
  await f.deviceClass();
  await f.slice("pool", [{ name: "d", attributes: {
    model: { string: "a100" }, count: { int: 8 }, on: { bool: true }, [driver + "/version"]: { version: "1.10.0" },
  }, capacity: { memory: { value: "40Gi" }, "other.example.com/links": { value: "2" } } }]);
  const attributes = `device.attributes["${driver}"]`, capacity = `device.capacity["${driver}"]`;
  const cases: Array<[string, boolean]> = [
    [`${attributes}.model == "a100"`, true],
    [`${attributes}.count >= 4 && ${attributes}.count == 8`, true],
    [`${attributes}.on`, true],
    [`${attributes}.version.isGreaterThan(semver("1.9.0"))`, true],
    [`${capacity}.memory.compareTo(quantity("10Gi")) > 0`, true],
    [`${capacity}.memory.isLessThan(quantity("40Gi"))`, false],
    ['device.capacity["other.example.com"].links == quantity("2")', true],
    ['!("model" in device.attributes["unknown.example.com"])', true],
    ['device.attributes["unknown.example.com"].model == "a100"', false],
  ];
  for (const [index, [expression, matches]] of cases.entries()) {
    await f.claim("claim-" + index, { selectors: [{ cel: { expression } }] });
    assert.equal(await f.allocate("claim-" + index) !== undefined, matches, expression);
  }
}));

test("a regular expression in a device selector runs in linear time", () => withFixture(async (f) => {
  await f.deviceClass();
  await f.slice("pool", [{ name: "d", attributes: { model: { string: "a".repeat(60) + "!" } } }]);
  await f.claim("claim", { selectors: [{ cel: { expression: `device.attributes["${driver}"].model.matches("^(a+)+$")` } }] });
  const started = performance.now();
  assert.equal(await f.allocate("claim"), undefined);
  assert.ok(performance.now() - started < 20_000);
}));

test("matching devices are found among many others", () => withFixture(async (f) => {
  await f.deviceClass();
  await f.slice("pool", Array.from({ length: 64 }, (_, index) => ({ name: "d" + index, attributes: { rack: { int: index % 8 } } })));
  const constraints = [{ matchAttribute: driver + "/rack" }];
  await f.claim("claim", { count: 8 }, { constraints });
  assert.deepEqual(await f.devices("claim"), [0, 8, 16, 24, 32, 40, 48, 56].map((index) => "pool/d" + index));
  await f.allocated("used", [{ pool: "pool", device: "d8" }]);
  assert.deepEqual((await f.devices("claim"))?.[1], "pool/d9");
  await f.claim("impossible", { count: 9 }, { constraints });
  assert.equal(await f.devices("impossible"), undefined);
}));

test("all devices means those of every pool of the node", () => withFixture(async (f) => {
  await f.deviceClass();
  const all = { allocationMode: "All" };
  await f.claim("claim", all);
  assert.equal(await f.devices("claim"), undefined);
  await f.slice("one", [{ name: "d0" }]);
  await f.slice("two", [{ name: "d0" }, { name: "d1" }], { allNodes: undefined, nodeName: "a" });
  await f.slice("elsewhere", [{ name: "d0" }], { allNodes: undefined, nodeName: "b" }, { resourceSliceCount: 2 });
  assert.deepEqual(await f.devices("claim"), ["one/d0", "two/d0", "two/d1"]);
  // Not all devices of node b are known yet.
  assert.equal(await f.devices("claim", f.node("b")), undefined);
  await f.slice("tainted", [{ name: "d0", taints: [{ key: "broken", effect: "NoSchedule" }] }], { allNodes: undefined, nodeName: "a" });
  assert.equal(await f.devices("claim"), undefined);
  await f.claim("tolerant", { ...all, tolerations: [{ operator: "Exists" }] });
  assert.equal((await f.devices("tolerant"))?.length, 4);
  await f.allocated("used", [{ pool: "one", device: "d0" }]);
  assert.equal(await f.devices("tolerant"), undefined);
}));

test("a claim gets no more devices than its status can hold", () => withFixture(async (f) => {
  await f.deviceClass();
  await f.slice("pool", Array.from({ length: 40 }, (_, index) => ({ name: "d" + index })));
  await f.claim("most", { count: 32 });
  await f.claim("too-many", { count: 33 });
  await f.claim("all", { allocationMode: "All" });
  assert.equal((await f.devices("most"))?.length, 32);
  assert.equal(await f.devices("too-many"), undefined);
  assert.equal(await f.devices("all"), undefined);
}));

test("an allocation is limited to the nodes that can use its devices", () => withFixture(async (f) => {
  await f.deviceClass();
  const zone = { key: "zone", operator: "In", values: ["z-a"] }, rank = { key: "missing", operator: "DoesNotExist" };
  await f.slice("everywhere", [{ name: "d" }]);
  await f.slice("rack/1", [{ name: "d" }], { allNodes: undefined, nodeSelector: { nodeSelectorTerms: [{ matchExpressions: [zone, rank] }] } });
  await f.slice("local", [{ name: "d" }], { allNodes: undefined, nodeName: "a" });
  await f.slice("moving", [{ name: "d", bindsToNode: true }]);
  const selector = async (name: string, exclude: string[]) => {
    await f.claim(name, { count: 4 - exclude.length });
    for (const pool of exclude) await f.allocated(name + "-" + pool.replace("/", "-"), [{ pool, device: "d" }]);
    const allocation = await f.allocate(name);
    assert.ok(allocation, name);
    for (const pool of exclude) await f.store.delete(claims, "default", name + "-" + pool.replace("/", "-"));
    return allocation.nodeSelector;
  };
  const onlyA = { nodeSelectorTerms: [{ matchFields: [{ key: "metadata.name", operator: "In", values: ["a"] }] }] };
  assert.equal(await selector("everywhere", ["local", "moving", "rack/1"]), undefined);
  assert.deepEqual(await selector("rack", ["local", "moving"]), { nodeSelectorTerms: [{ matchExpressions: [zone, rank] }] });
  assert.deepEqual(await selector("local", ["moving"]), onlyA);
  assert.deepEqual(await selector("moving", ["local", "rack/1"]), onlyA);
}));

test("an allocation carries the parameters of the class and the claim", () => withFixture(async (f) => {
  const opaque = (value: string) => ({ opaque: { driver, parameters: { value } } });
  await f.deviceClass("gpu", { config: [opaque("class")] });
  await f.deviceClass("large", { config: [opaque("large")], selectors: [{ cel: { expression: "false" } }] });
  await f.slice("pool", [{ name: "d" }]);
  await f.create("resourceclaims", "ResourceClaim", "claim", { devices: {
    requests: [{ name: "gpu", firstAvailable: [{ name: "large", deviceClassName: "large" }, { name: "small", deviceClassName: "gpu" }] }],
    config: [opaque("claim"), { requests: ["gpu/large"], ...opaque("unused") }, { requests: ["gpu/small"], ...opaque("small") }],
  } });
  assert.deepEqual(((await f.allocate("claim"))?.devices as Value).config, [
    { ...opaque("class"), source: "FromClass" },
    { ...opaque("claim"), source: "FromClaim" },
    { requests: ["gpu/small"], ...opaque("small"), source: "FromClaim" },
  ]);
}));

test("a pool that is used beyond its counters does not block other devices", () => withFixture(async (f) => {
  await f.deviceClass();
  const consumes = (value: string) => [{ counterSet: "set", counters: { memory: { value } } }];
  await f.slice("counters", [], { allNodes: undefined, nodeName: "a", devices: undefined, sharedCounters: [{ name: "set", counters: { memory: { value: "10" } } }] },
    { name: "partitions", resourceSliceCount: 2 });
  await f.slice("partitions", [
    { name: "big", consumesCounters: consumes("8") }, { name: "small", consumesCounters: consumes("4") }, { name: "tiny", consumesCounters: consumes("2") },
  ], {}, { resourceSliceCount: 2 });
  await f.allocated("big", [{ pool: "partitions", device: "big" }]);
  await f.claim("one");
  assert.deepEqual(await f.devices("one"), ["partitions/tiny"]);
  await f.claim("admin", { adminAccess: true, count: 3 });
  assert.equal((await f.devices("admin"))?.length, 3);
  await f.allocated("small", [{ pool: "partitions", device: "small" }, { pool: "gone", device: "gone" }]);
  assert.equal(await f.devices("one"), undefined);
  await f.slice("spare", [{ name: "d" }]);
  assert.deepEqual(await f.devices("one"), ["spare/d"]);
}));

test("node selectors of devices compare 64-bit integers", () => withFixture(async (f) => {
  await f.deviceClass();
  await f.slice("pool", [{ name: "d" }], { allNodes: undefined, nodeSelector: { nodeSelectorTerms: [{ matchExpressions: [
    { key: "rank", operator: "Gt", values: ["9007199254740992"] }] }] } });
  await f.claim("claim");
  const node = f.node("a");
  node.metadata.labels = { rank: "9007199254740993" };
  assert.ok(await f.allocate("claim", node));
  node.metadata.labels = { rank: "1e30" };
  assert.equal(await f.allocate("claim", node), undefined);
}));

interface Internals {
  reconcile(): Promise<void>;
  binder: { bind(namespace: string, name: string, node: string): Promise<unknown> };
  volumeBindings: { close(): void };
}

test("a failed binding gives the claim back, and another node may get it later", () => withFixture(async (f) => {
  await f.store.create(nodes, f.node("a"));
  await f.deviceClass();
  for (const name of ["a", "b"]) await f.slice(name, [{ name: "d" }], { allNodes: undefined, nodeName: name });
  await f.claim("claim");
  await f.store.create(pods, f.pod("web", "claim"));
  const scheduler = new DefaultScheduler(f.store, registry) as unknown as Internals;
  const bind = scheduler.binder.bind.bind(scheduler.binder);
  scheduler.binder.bind = async () => { throw new Error("binding failed"); };
  await assert.rejects(scheduler.reconcile());
  const status = async () => (await f.store.get(claims, "default", "claim"))?.status as Value | undefined;
  assert.deepEqual((await status())?.reservedFor, []);
  assert.ok((await status())?.allocation);

  scheduler.binder.bind = bind;
  await f.store.create(pods, f.pod("other", "claim", { nodeName: "a", resourceClaims: [], containers: [{ name: "app", resources: { requests: { cpu: "4" } } }] }));
  await f.store.create(nodes, f.node("b"));
  await scheduler.reconcile();
  assert.equal((await status())?.allocation, undefined);
  await scheduler.reconcile();
  scheduler.volumeBindings.close();
  assert.equal((await f.store.get(pods, "default", "web"))?.spec?.nodeName, "b");
  assert.deepEqual((await status())?.reservedFor, [{ resource: "pods", name: "web", uid: "pod-web" }]);
}));

test("an allocation protects its claim, and a claim that is being deleted gets none", () => withFixture(async (f) => {
  await f.deviceClass();
  await f.slice("pool", [{ name: "d" }, { name: "e" }]);
  await f.store.create(nodes, f.node("a"));
  const reserve = async (name: string) => {
    const claim = await f.claim(name), pod = f.pod(name);
    const state = await f.allocator.listState(), plans = await f.allocator.planForNode(pod, f.node("a"), state);
    return { claim, run: () => f.allocator.reserve(pod, plans!, state) };
  };
  const stored = async (name: string) => (await f.store.get(claims, "default", name))!;
  await (await reserve("kept")).run();
  assert.deepEqual((await stored("kept")).metadata.finalizers, ["resource.kubernetes.io/delete-protection"]);

  const { claim, run } = await reserve("deleted");
  await f.store.update(claims, { ...claim, metadata: { ...claim.metadata, finalizers: ["example.com/hold"],
    deletionTimestamp: new Date().toISOString() } }, claim.metadata.resourceVersion);
  await assert.rejects(run(), /deleted got deleted in the meantime/);
  assert.equal((await stored("deleted")).status?.allocation, undefined);
}));

test("a claim that another Pod uses keeps its allocation", () => withFixture(async (f) => {
  await f.store.create(nodes, f.node("a"));
  await f.store.create(nodes, f.node("b"));
  await f.deviceClass();
  await f.slice("a", [{ name: "d" }], { allNodes: undefined, nodeName: "a" });
  await f.claim("claim");
  await f.store.create(pods, f.pod("web", "claim"));
  const scheduler = new DefaultScheduler(f.store, registry) as unknown as Internals;
  await scheduler.reconcile();
  await f.store.create(pods, f.pod("second", "claim", { nodeSelector: { zone: "z-b" } }));
  await scheduler.reconcile();
  scheduler.volumeBindings.close();
  const status = (await f.store.get(claims, "default", "claim"))?.status;
  assert.ok(status?.allocation);
  assert.equal((status?.reservedFor as unknown[]).length, 1);
}));

test("a Pod waits until its devices are attached and leaves them when that fails", () => withFixture(async (f) => {
  await f.store.create(nodes, f.node("a"));
  await f.deviceClass();
  const conditions = { bindingConditions: ["Attached"], bindingFailureConditions: ["AttachFailed"], bindsToNode: true };
  await f.slice("fabric", [{ name: "d0", ...conditions }, { name: "d1", ...conditions }]);
  await f.claim("claim");
  await f.store.create(pods, f.pod("web", "claim"));
  const scheduler = new DefaultScheduler(f.store, registry) as unknown as Internals;
  const nodeName = async () => (await f.store.get(pods, "default", "web"))?.spec?.nodeName;
  const report = async (type: string) => {
    const claim = (await f.store.get(claims, "default", "claim"))!;
    const [result] = ((claim.status?.allocation as Value).devices as { results: Result[] }).results;
    claim.status = { ...claim.status, devices: [{ driver, pool: result?.pool, device: result?.device,
      conditions: [{ type, status: "True", reason: "Test", message: "", lastTransitionTime: "2026-01-01T00:00:00Z" }] }] };
    await f.store.update(claims, claim, claim.metadata.resourceVersion);
    return result?.device;
  };
  try {
    await scheduler.reconcile();
    assert.equal(await nodeName(), undefined);
    assert.equal(await report("AttachFailed"), "d0");
    await scheduler.reconcile();
    assert.equal((await f.store.get(claims, "default", "claim"))?.status?.allocation, undefined);
    await scheduler.reconcile();
    assert.equal(await nodeName(), undefined);
    await report("Attached");
    await scheduler.reconcile();
    assert.equal(await nodeName(), "a");
  } finally { scheduler.volumeBindings.close(); }
}));
