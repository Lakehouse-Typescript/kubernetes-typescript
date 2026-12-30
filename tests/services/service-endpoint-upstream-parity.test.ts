import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { record, records } from "../../src/api/json.js";
import { normalizeObject, ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { projectEndpointPod, projectEndpointPodChange } from "../../src/cluster/endpoint-pod.js";
import { EndpointSliceMirroringController } from "../../src/cluster/endpoint-slice-mirroring.js";
import { endpointKey, planEndpointSlices, recycleEndpointSlices, type EndpointSlicePlan } from "../../src/cluster/endpoint-slice-plan.js";
import { repackSubsets, truncateSubsets, type EndpointSubset } from "../../src/cluster/endpoint-subsets.js";
import { EndpointTopologyHints, topologyHintsEnabled } from "../../src/cluster/endpoint-topology-hints.js";
import { EndpointTriggerTimes } from "../../src/cluster/endpoint-trigger-time.js";
import { KubernetesServiceEndpoints } from "../../src/cluster/kubernetes-service-endpoints.js";
import { ServiceEndpointController } from "../../src/cluster/service-endpoint-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";

type Value = Record<string, unknown>;

const SLICE_MANAGER = "endpointslice-controller.k8s.io";
const TRIGGER_TIME = "endpoints.kubernetes.io/last-change-trigger-time";
const OVER_CAPACITY = "endpoints.kubernetes.io/over-capacity";

const registry = new ResourceRegistry();
const services = registry.getByPlural("services")!;
const pods = registry.getByPlural("pods")!;
const nodes = registry.getByPlural("nodes")!;
const endpoints = registry.getByPlural("endpoints")!;
const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
const events = registry.getByPlural("events")!;

// Record writes and allow tests to fail writes or interrupt watches.
class RecordingStore extends MemoryObjectStore {
  readonly writes: Array<{ verb: "create" | "update" | "delete"; plural: string; name: string }> = [];
  readonly subscriptions = new Map<string, WatchSubscription>();
  beforeWrite: (verb: string, resource: ResourceDefinition) => void = () => {};

  override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    this.beforeWrite("create", resource);
    const created = await super.create(resource, object);
    this.writes.push({ verb: "create", plural: resource.plural, name: object.metadata.name! });
    return created;
  }

  override async update(resource: ResourceDefinition, object: KubernetesObject, version?: string): Promise<KubernetesObject> {
    this.beforeWrite("update", resource);
    const updated = await super.update(resource, object, version);
    this.writes.push({ verb: "update", plural: resource.plural, name: object.metadata.name! });
    return updated;
  }

  override async delete(resource: ResourceDefinition, namespace: string | undefined, name: string, version?: string): Promise<KubernetesObject> {
    this.beforeWrite("delete", resource);
    const deleted = await super.delete(resource, namespace, name, version);
    this.writes.push({ verb: "delete", plural: resource.plural, name });
    return deleted;
  }

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const subscription = await super.watch(options);
    this.subscriptions.set(options.resource.plural, subscription);
    return subscription;
  }

  sliceWrites(): string[] {
    return this.writes.filter(({ plural }) => plural === "endpointslices").map(({ verb, name }) => `${verb} ${name}`);
  }
}

function service(name: string, spec: Value = {}, metadata: Value = {}): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Service",
    metadata: { name, namespace: "ns", uid: `${name}-uid`, creationTimestamp: "2026-01-01T00:00:00Z", ...metadata },
    spec: { selector: { app: name }, clusterIP: "10.96.0.1", ipFamilies: ["IPv4"], ports: [{ name: "http", port: 80 }], ...spec },
  };
}

function pod(app: string, name: string, ip: string, options: { ready?: boolean; node?: string; since?: string } = {}): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "ns", uid: `${name}-uid`, labels: { app } },
    spec: { nodeName: options.node ?? "node" },
    status: { phase: "Running", podIP: ip, podIPs: [{ ip }], conditions: [{ type: "Ready", status: options.ready === false ? "False" : "True",
      ...(options.since === undefined ? {} : { lastTransitionTime: options.since }) }] },
  };
}

function node(name: string, zone?: string, options: { ready?: boolean; cpu?: string; labels?: Record<string, string> } = {}): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Node",
    metadata: { name, uid: `${name}-uid`, labels: { ...(zone === undefined ? {} : { "topology.kubernetes.io/zone": zone }), ...options.labels } },
    status: { allocatable: { cpu: options.cpu ?? "4" }, conditions: [{ type: "Ready", status: options.ready === false ? "False" : "True" }] },
  };
}

function address(index: number): string {
  return `10.0.${Math.floor(index / 250)}.${index % 250 + 1}`;
}

function resourceFor(object: KubernetesObject): ResourceDefinition {
  return { Service: services, Pod: pods, Node: nodes, Endpoints: endpoints, EndpointSlice: slices }[object.kind]!;
}

async function withController(objects: KubernetesObject[], run: (context: {
  store: RecordingStore;
  errors: unknown[];
  wait<T>(description: string, read: () => Promise<T | undefined | false>): Promise<T>;
  sliceList(service: string): Promise<KubernetesObject[]>;
  settled(): Promise<void>;
}) => Promise<void>, store = new RecordingStore()): Promise<void> {
  const errors: unknown[] = [], stop = new AbortController();
  for (const object of objects) await store.create(resourceFor(object), object);
  store.writes.length = 0;
  const running = new ServiceEndpointController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  try {
    await run({
      store, errors,
      async wait(description, read) {
        const deadline = Date.now() + 5_000;
        for (;;) {
          const result = await read();
          if (result !== undefined && result !== false) return result;
          if (Date.now() > deadline) assert.fail(`${description}: ${JSON.stringify(store.writes.slice(-10))} ${errors.join()}`);
          await delay(5);
        }
      },
      async sliceList(name) {
        return (await store.list(slices, "ns")).items.filter((slice) => slice.metadata.labels?.["kubernetes.io/service-name"] === name);
      },
      async settled() {
        for (let count = -1; count !== store.writes.length;) {
          count = store.writes.length;
          await delay(50);
        }
      },
    });
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
}

function addresses(object: KubernetesObject | undefined, field = "addresses"): string[] {
  return records(object?.subsets).flatMap((subset) => records(subset[field]).map(({ ip }) => String(ip)));
}

function sliceAddresses(list: KubernetesObject[]): string[] {
  return list.flatMap((slice) => records(slice.endpoints).flatMap((endpoint) => endpoint.addresses as string[])).sort();
}

test("a terminating Service keeps its endpoints current without new slices", async () => {
  await withController([node("node"), service("web"), pod("web", "a", "10.0.0.1"), pod("web", "b", "10.0.0.2")],
    async ({ store, wait, sliceList, settled, errors }) => {
      await wait("initial slice", async () => (await sliceList("web")).length === 1);
      const current = await store.get(services, "ns", "web");
      await store.update(services, { ...current!, metadata: { ...current!.metadata, deletionTimestamp: "2026-01-02T00:00:00Z", finalizers: ["example.com/hold"] } });
      await settled();
      assert.deepEqual(sliceAddresses(await sliceList("web")), ["10.0.0.1", "10.0.0.2"]);

      await store.delete(pods, "ns", "b");
      await wait("Pod removal in Endpoints", async () => addresses(await store.get(endpoints, "ns", "web")).join() === "10.0.0.1");
      await wait("Pod removal in the slice", async () => sliceAddresses(await sliceList("web")).join() === "10.0.0.1");

      const [slice] = await sliceList("web");
      await store.delete(slices, "ns", slice!.metadata.name!);
      await settled();
      assert.deepEqual(await sliceList("web"), []);
      assert.deepEqual(errors, []);
    });
});

test("Endpoints of a deleted Service are removed whoever created them", async () => {
  const manual = (name: string, metadata: Value = {}): KubernetesObject => ({
    apiVersion: "v1", kind: "Endpoints", metadata: { name, namespace: "ns", ...metadata }, subsets: [{ addresses: [{ ip: "192.0.2.1" }], ports: [{ port: 80 }] }],
  });
  await withController([
    service("manual", { selector: undefined }), manual("manual"), service("other", { selector: undefined }), manual("other"),
    manual("leftover"), manual("election", { annotations: { "control-plane.alpha.kubernetes.io/leader": "{}" } }),
  ], async ({ store, wait, settled, errors }) => {
    await wait("cleanup of Endpoints without a Service", async () => await store.get(endpoints, "ns", "leftover") === undefined);
    await store.delete(services, "ns", "manual");
    await wait("cleanup after Service deletion", async () => await store.get(endpoints, "ns", "manual") === undefined);
    assert.ok(await store.get(endpoints, "ns", "other"));
    assert.ok(await store.get(endpoints, "ns", "election"));

    // Endpoints may be created shortly before their Service.
    await store.create(endpoints, manual("early"));
    await settled();
    assert.ok(await store.get(endpoints, "ns", "early"));
    assert.deepEqual(errors, []);
  });
});

test("Endpoints of a Service deleted while its watch was interrupted are removed", async () => {
  await withController([service("manual", { selector: undefined }), {
    apiVersion: "v1", kind: "Endpoints", metadata: { name: "manual", namespace: "ns" }, subsets: [],
  }], async ({ store, wait, settled }) => {
    await settled();
    assert.ok(await store.get(endpoints, "ns", "manual"));
    store.subscriptions.get("services")!.close();
    await store.delete(services, "ns", "manual");
    await wait("cleanup after the watch reconnects", async () => await store.get(endpoints, "ns", "manual") === undefined);
  });
});

test("Endpoints cleanup keeps the Endpoints of a Service that the watch has not reported yet", async () => {
  const store = new MemoryObjectStore();
  await store.create(services, service("web", { selector: undefined }));
  const endpoint = await store.create(endpoints, { apiVersion: "v1", kind: "Endpoints", metadata: { name: "web", namespace: "ns" }, subsets: [] });
  const empty = { get: () => undefined, all: () => new Map(), group: () => [] };
  const controller = new ServiceEndpointController(store, registry) as unknown as {
    reconcileService(signal: AbortSignal, key: string, indexes: unknown, podLabels: unknown): Promise<void>;
  };
  const indexes = { services: empty, pods: empty, nodes: empty, slices: empty, endpoints: { ...empty, get: () => endpoint } };
  await controller.reconcileService(new AbortController().signal, "ns/web", indexes, undefined);
  assert.ok(await store.get(endpoints, "ns", "web"));
  await store.delete(services, "ns", "web");
  await controller.reconcileService(new AbortController().signal, "ns/web", indexes, undefined);
  assert.equal(await store.get(endpoints, "ns", "web"), undefined);
});

test("a rejected Endpoints write does not hold back EndpointSlices", async () => {
  const store = new RecordingStore();
  store.beforeWrite = (verb, resource) => {
    if (verb === "create" && resource === endpoints) throw new ApiError("Forbidden", "exceeded quota: count/endpoints");
  };
  await withController([node("node"), service("web"), pod("web", "a", "10.0.0.1")], async ({ wait, sliceList, errors }) => {
    await wait("slice", async () => sliceAddresses(await sliceList("web")).join() === "10.0.0.1");
    await wait("reported error", async () => errors.length > 0);
    assert.match(String(errors[0]), /exceeded quota/);
  }, store);
});

test("a rejected EndpointSlice write does not hold back the other writes", async () => {
  const store = new RecordingStore();
  let rejected = 0;
  store.beforeWrite = (verb, resource) => {
    if (verb === "create" && resource === slices && rejected++ === 0) throw new ApiError("InternalError", "webhook unavailable");
  };
  await withController([node("node"), service("web"), ...Array.from({ length: 150 }, (_, index) => pod("web", `pod-${index}`, address(index)))],
    async ({ wait, sliceList, errors }) => {
      await wait("retry", async () => sliceAddresses(await sliceList("web")).length === 150);
      assert.deepEqual((await sliceList("web")).map((slice) => records(slice.endpoints).length).sort(), [100, 50].sort());
      assert.equal(errors.length, 1);
      assert.match(String(errors[0]), /webhook unavailable/);
    }, store);
});

test("Endpoints keep at most 1,000 addresses and mark the truncation", async () => {
  const ready = Array.from({ length: 900 }, (_, index) => pod("web", `ready-${index}`, address(index)));
  const notReady = Array.from({ length: 300 }, (_, index) => pod("web", `waiting-${index}`, address(1_000 + index), { ready: false }));
  await withController([node("node"), service("web"), ...ready, ...notReady], async ({ store, wait, sliceList, settled, errors }) => {
    const truncated = await wait("Endpoints", () => store.get(endpoints, "ns", "web"));
    assert.equal(addresses(truncated).length, 900);
    assert.equal(addresses(truncated, "notReadyAddresses").length, 100);
    assert.equal(truncated.metadata.annotations?.[OVER_CAPACITY], "truncated");
    await wait("slices", async () => sliceAddresses(await sliceList("web")).length === 1_200);

    // A repeated sync compares truncated subsets and writes nothing.
    await settled();
    const writes = store.writes.length;
    const current = await store.get(services, "ns", "web");
    await store.update(services, { ...current!, metadata: { ...current!.metadata, annotations: { example: "changed" } } });
    await settled();
    assert.equal(store.writes.length, writes + 1);

    for (const { metadata } of notReady.slice(0, 200)) await store.delete(pods, "ns", metadata.name!);
    const complete = await wait("Endpoints within the capacity", async () => {
      const value = await store.get(endpoints, "ns", "web");
      return value?.metadata.annotations?.[OVER_CAPACITY] === undefined && value;
    });
    assert.equal(addresses(complete).length + addresses(complete, "notReadyAddresses").length, 1_000);
    assert.deepEqual(errors, []);
  });
});

test("truncation divides the capacity over subsets and prefers ready addresses", () => {
  const values = (count: number): Value[] => Array.from({ length: count }, (_, index) => ({ ip: address(index) }));
  const sizes = (counts: Array<[number, number]>, capacity: number): { truncated: boolean; sizes: number[][] } => {
    const subsets: EndpointSubset[] = counts.map(([ready, notReady]) => ({ addresses: values(ready), notReadyAddresses: values(notReady), ports: [] }));
    const truncated = truncateSubsets(subsets, capacity);
    return { truncated, sizes: subsets.map((subset) => [subset.addresses.length, subset.notReadyAddresses.length]) };
  };
  assert.deepEqual(sizes([[6, 4]], 10), { truncated: false, sizes: [[6, 4]] });
  assert.deepEqual(sizes([[6, 5]], 10), { truncated: true, sizes: [[6, 4]] });
  assert.deepEqual(sizes([[10, 5]], 10), { truncated: true, sizes: [[10, 0]] });
  assert.deepEqual(sizes([[8, 3], [4, 3]], 10), { truncated: true, sizes: [[7, 0], [3, 0]] });
  assert.deepEqual(sizes([[2, 6], [2, 6]], 10), { truncated: true, sizes: [[2, 3], [2, 3]] });
});

test("Service ports with the same addresses share one Endpoints subset", async () => {
  await withController([node("node"), service("web", { ports: [{ name: "http", port: 80 }, { name: "admin", port: 90 }] }),
    pod("web", "a", "10.0.0.10"), pod("web", "b", "10.0.0.9"), pod("web", "c", "10.0.0.8", { ready: false })],
  async ({ store, wait }) => {
    const { subsets } = await wait("Endpoints", () => store.get(endpoints, "ns", "web"));
    assert.equal(records(subsets).length, 1);
    const [subset] = records(subsets);
    assert.deepEqual(records(subset!.ports).map(({ name }) => name), ["admin", "http"]);
    assert.deepEqual(records(subset!.addresses).map(({ ip }) => ip), ["10.0.0.10", "10.0.0.9"]);
    assert.deepEqual(records(subset!.notReadyAddresses).map(({ ip }) => ip), ["10.0.0.8"]);
    assert.deepEqual(records(subset!.addresses)[0]!.targetRef, { kind: "Pod", namespace: "ns", name: "a", uid: "a-uid" });
  });
});

test("ports with different addresses keep separate subsets", () => {
  const subset = (port: number, ready: string[], notReady: string[] = []): Value => ({
    addresses: ready.map((ip) => ({ ip })), notReadyAddresses: notReady.map((ip) => ({ ip })), ports: [{ port }],
  });
  assert.equal(repackSubsets([subset(80, ["10.0.0.1"]), subset(81, ["10.0.0.2"])]).length, 2);
  assert.equal(repackSubsets([subset(80, ["10.0.0.1"]), subset(81, [], ["10.0.0.1"])]).length, 2);
  // An address that is both ready and not ready for one port counts as not ready.
  assert.deepEqual(repackSubsets([subset(80, ["10.0.0.1"]), subset(80, [], ["10.0.0.1"])])
    .map(({ addresses }) => addresses.map(({ ready }) => ready)), [[false]]);
});

test("adding a Pod updates one slice and leaves the other endpoints in place", async () => {
  await withController([node("node"), service("web"),
    ...Array.from({ length: 150 }, (_, index) => pod("web", `pod-${String(index).padStart(3, "0")}`, address(index)))],
  async ({ store, wait, sliceList, settled, errors }) => {
    await wait("initial slices", async () => sliceAddresses(await sliceList("web")).length === 150);
    await settled();
    const before = await sliceList("web");
    assert.deepEqual(before.map((slice) => records(slice.endpoints).length).sort((a, b) => a - b), [50, 100]);

    store.writes.length = 0;
    await store.create(pods, pod("web", "aaa", "10.0.9.9"));
    await wait("added Pod", async () => sliceAddresses(await sliceList("web")).includes("10.0.9.9"));
    await settled();
    const small = before.find((slice) => records(slice.endpoints).length === 50)!;
    assert.deepEqual(store.sliceWrites(), [`update ${small.metadata.name}`]);
    const full = before.find((slice) => slice !== small)!;
    assert.deepEqual(await store.get(slices, "ns", full.metadata.name!), full);
    assert.deepEqual(errors, []);
  });
});

function planned(count: number, prefix = "10.0"): Value[] {
  return Array.from({ length: count }, (_, index) => {
    const ip = `${prefix}.${Math.floor(index / 250)}.${index % 250 + 1}`;
    return { addresses: [ip], conditions: { ready: true }, targetRef: { kind: "Pod", namespace: "ns", name: `pod-${ip}` } };
  });
}

const placeholder: KubernetesObject = {
  apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", addressType: "IPv4", ports: [], endpoints: [],
  metadata: { namespace: "ns", labels: { "kubernetes.io/service-name": "web" },
    ownerReferences: [{ apiVersion: "v1", kind: "Service", name: "web", uid: "web-uid" }] },
};

function existingSlice(name: string, held: Value[], options: { ports?: Value[]; labels?: Record<string, string>; owner?: string } = {}): KubernetesObject {
  return {
    ...structuredClone(placeholder), ports: options.ports ?? [{ name: "http", protocol: "TCP", port: 80 }], endpoints: held,
    metadata: { ...structuredClone(placeholder.metadata), name, uid: `${name}-uid`, resourceVersion: "7", ...(options.labels === undefined ? {} : { labels: options.labels }),
      ownerReferences: [{ apiVersion: "v1", kind: "Service", name: "web", uid: options.owner ?? "web-uid" }] },
  };
}

function plan(existing: KubernetesObject[], wanted: Value[], options: { ports?: Value[]; ignoreHints?: boolean } = {}): EndpointSlicePlan {
  return planEndpointSlices({ existing, placeholder, maximum: 100, ignoreHints: options.ignoreHints ?? false,
    groups: wanted.length === 0 ? [] : [{ ports: options.ports ?? [{ name: "http", protocol: "TCP", port: 80 }], endpoints: wanted }] });
}

function summary({ create, update, remove, unchanged }: EndpointSlicePlan): Value {
  const size = (slice: KubernetesObject): string => `${slice.metadata.name ?? "new"}:${records(slice.endpoints).length}`;
  return { create: create.map(size), update: update.map(size), remove: remove.map(size), unchanged: unchanged.map(size) };
}

test("slice packing fills updated slices first and then the closest fit", () => {
  const all = planned(200);
  const unchanged = plan([existingSlice("a", all.slice(0, 80)), existingSlice("b", all.slice(80, 140))], all.slice(0, 140));
  assert.deepEqual(summary(unchanged), { create: [], update: [], remove: [], unchanged: ["a:80", "b:60"] });

  // Ten new endpoints fit both slices. The fuller one is chosen.
  assert.deepEqual(summary(plan([existingSlice("a", all.slice(0, 80)), existingSlice("b", all.slice(80, 140))], all.slice(0, 150))),
    { create: [], update: ["a:90"], remove: [], unchanged: ["b:60"] });
  // Thirty new endpoints only fit the emptier slice.
  assert.deepEqual(summary(plan([existingSlice("a", all.slice(0, 80)), existingSlice("b", all.slice(80, 140))], all.slice(0, 170))),
    { create: [], update: ["b:90"], remove: [], unchanged: ["a:80"] });
  // A slice that changes anyway takes the new endpoints, even if another one fits better.
  assert.deepEqual(summary(plan([existingSlice("a", all.slice(0, 80)), existingSlice("b", all.slice(80, 140))], [...all.slice(0, 139), ...all.slice(140, 150)])),
    { create: [], update: ["b:69"], remove: [], unchanged: ["a:80"] });
  // Existing slices are not merged and new endpoints that fit nowhere get a new slice.
  assert.deepEqual(summary(plan([existingSlice("a", all.slice(0, 80)), existingSlice("b", all.slice(80, 140))], all.slice(0, 190))),
    { create: ["new:50"], update: [], remove: [], unchanged: ["a:80", "b:60"] });
});

test("slice packing keeps endpoints in place and never mutates existing slices", () => {
  const all = planned(3);
  const slice = existingSlice("a", structuredClone(all));
  const before = structuredClone(slice);
  const changed = structuredClone(all);
  changed[1]!.conditions = { ready: false };
  const result = plan([slice], changed);
  assert.deepEqual(result.update.map((updated) => records(updated.endpoints).map(endpointKey)), [all.map(endpointKey)]);
  assert.deepEqual(records(result.update[0]!.endpoints)[1]!.conditions, { ready: false });
  assert.equal(result.update[0]!.metadata.resourceVersion, "7");
  assert.deepEqual(slice, before);
});

test("slice packing deletes unusable slices and recycles owned ones", () => {
  const old = planned(5), replacement = planned(5, "10.9");
  const emptied = plan([existingSlice("a", old)], replacement);
  assert.deepEqual(summary(emptied), { create: ["new:5"], update: [], remove: ["a:5"], unchanged: [] });
  recycleEndpointSlices(emptied, placeholder);
  assert.deepEqual(summary(emptied), { create: [], update: ["a:5"], remove: [], unchanged: [] });
  assert.equal(emptied.update[0]!.metadata.uid, "a-uid");
  assert.equal(emptied.update[0]!.metadata.resourceVersion, "7");
  assert.deepEqual(records(emptied.update[0]!.endpoints), replacement);

  const changedPorts = plan([existingSlice("a", old, { ports: [{ name: "http", protocol: "TCP", port: 81 }] })], old);
  recycleEndpointSlices(changedPorts, placeholder);
  assert.deepEqual(summary(changedPorts), { create: [], update: ["a:5"], remove: [], unchanged: [] });
  assert.deepEqual(changedPorts.update[0]!.ports, [{ name: "http", protocol: "TCP", port: 80 }]);

  const foreign = plan([existingSlice("a", old, { owner: "previous-uid" })], old);
  recycleEndpointSlices(foreign, placeholder);
  assert.deepEqual(summary(foreign), { create: ["new:5"], update: [], remove: ["a:5"], unchanged: [] });

  const relabelled = plan([existingSlice("a", old, { labels: { old: "label" } })], old);
  assert.deepEqual(summary(relabelled), { create: [], update: ["a:5"], remove: [], unchanged: [] });
  assert.deepEqual(relabelled.update[0]!.metadata.labels, placeholder.metadata.labels);
});

test("a Service without endpoints keeps one placeholder slice", () => {
  assert.deepEqual(summary(plan([], [])), { create: ["new:0"], update: [], remove: [], unchanged: [] });
  const current = existingSlice("a", [], { ports: [] });
  assert.deepEqual(summary(plan([current], [])), { create: [], update: [], remove: [], unchanged: ["a:0"] });
  const emptied = plan([existingSlice("a", planned(1))], []);
  recycleEndpointSlices(emptied, placeholder);
  assert.deepEqual(summary(emptied), { create: [], update: ["a:0"], remove: [], unchanged: [] });
  assert.deepEqual(emptied.update[0]!.ports, []);
});

test("a Service that loses its selector keeps its slices", async () => {
  for (const change of [{ selector: undefined }, { type: "ExternalName", externalName: "example.com" }]) {
    await withController([node("node"), service("web"), pod("web", "a", "10.0.0.1")], async ({ store, wait, sliceList, settled, errors }) => {
      await wait("initial slice", async () => sliceAddresses(await sliceList("web")).length === 1);
      await settled();
      const before = await sliceList("web");
      const current = await store.get(services, "ns", "web");
      await store.update(services, { ...current!, spec: { ...current!.spec, ...change } });
      await settled();
      assert.deepEqual(await sliceList("web"), before);
      assert.deepEqual(addresses(await store.get(endpoints, "ns", "web")), ["10.0.0.1"]);
      assert.deepEqual(errors, []);
    });
  }
});

test("Endpoints carry all Service labels", async () => {
  const labels = { app: "web", "kubernetes.io/service-name": "custom", "service.kubernetes.io/headless": "custom" };
  await withController([service("web", {}, { labels }), service("headless", { clusterIP: "None" }, { labels })], async ({ store, wait }) => {
    assert.deepEqual((await wait("Endpoints", () => store.get(endpoints, "ns", "web"))).metadata.labels, {
      app: "web", "kubernetes.io/service-name": "custom", "endpoints.kubernetes.io/managed-by": "endpoint-controller",
    });
    assert.deepEqual((await wait("headless Endpoints", () => store.get(endpoints, "ns", "headless"))).metadata.labels, {
      app: "web", "kubernetes.io/service-name": "custom", "service.kubernetes.io/headless": "", "endpoints.kubernetes.io/managed-by": "endpoint-controller",
    });
  });
});

test("the kubernetes Service has no mirrored slice", async () => {
  const store = new MemoryObjectStore(), stop = new AbortController(), errors: unknown[] = [];
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "kubernetes", namespace: "default", uid: "service-uid" }, spec: { clusterIP: "10.96.0.1" } });
  // Endpoints written by an earlier version were mirrored.
  await store.create(endpoints, { apiVersion: "v1", kind: "Endpoints", metadata: { name: "kubernetes", namespace: "default", uid: "endpoints-uid" },
    subsets: [{ addresses: [{ ip: "127.0.0.1" }], ports: [{ name: "https", port: 6443, protocol: "TCP" }] }] });
  const mirroring = new EndpointSliceMirroringController(store, registry, async (resource, slice) => {
    await store.delete(resource, slice.metadata.namespace, slice.metadata.name!, slice.metadata.resourceVersion);
  }, (error) => errors.push(error)).run(stop.signal);
  const managers = async (): Promise<unknown[]> =>
    (await store.list(slices, "default")).items.map((slice) => slice.metadata.labels?.["endpointslice.kubernetes.io/managed-by"]);
  const until = async (expected: string): Promise<void> => {
    for (const deadline = Date.now() + 5_000; (await managers()).join() !== expected; await delay(5)) {
      if (Date.now() > deadline) assert.fail(`${await managers()} instead of ${expected}`);
    }
  };
  const apiServer = new KubernetesServiceEndpoints(store, registry, "127.0.0.1", 6443);
  try {
    await until("endpointslicemirroring-controller.k8s.io");
    await apiServer.start();
    await until("kube-apiserver");
    await delay(50);
    assert.deepEqual(await managers(), ["kube-apiserver"]);
    assert.deepEqual(errors, []);
  } finally {
    await apiServer.close();
    stop.abort();
    await mirroring;
    await store.close();
  }
});

test("the trigger time is the earliest change since the previous sync", () => {
  const tracker = new EndpointTriggerTimes(), web = service("web");
  const since = (name: string, time: string): KubernetesObject => pod("web", name, "10.0.0.1", { since: time });
  assert.equal(tracker.observe("ns/web", web, [since("a", "2026-01-01T00:01:00Z")]), "2026-01-01T00:00:00Z");
  assert.equal(tracker.observe("ns/web", web, [since("a", "2026-01-01T00:01:00Z")]), undefined);
  assert.equal(tracker.observe("ns/web", web, [since("a", "2026-01-01T00:03:00Z"), since("b", "2026-01-01T00:02:00Z")]), "2026-01-01T00:02:00Z");
  assert.equal(tracker.observe("ns/web", web, [since("a", "2026-01-01T00:03:00Z")]), undefined);
  assert.equal(tracker.observe("ns/web", service("web", {}, { creationTimestamp: "2026-01-01T00:04:00.123Z" }), []), "2026-01-01T00:04:00Z");
  tracker.delete("ns/web");
  assert.equal(tracker.observe("ns/web", web, []), "2026-01-01T00:00:00Z");
});

test("written endpoints carry the trigger time", async () => {
  await withController([node("node"), service("web"), pod("web", "a", "10.0.0.1", { since: "2026-01-01T00:01:00Z" })],
    async ({ store, wait, sliceList, settled, errors }) => {
      const times = async (): Promise<unknown[]> => [await store.get(endpoints, "ns", "web"), ...await sliceList("web")]
        .map((object) => object?.metadata.annotations?.[TRIGGER_TIME]);
      await wait("initial endpoints", async () => (await times()).join() === "2026-01-01T00:00:00Z,2026-01-01T00:00:00Z");
      await store.create(pods, pod("web", "b", "10.0.0.2", { since: "2026-01-01T00:02:00Z" }));
      await wait("trigger time of a Pod", async () => (await times()).join() === "2026-01-01T00:02:00Z,2026-01-01T00:02:00Z");

      // A sync that changes nothing else keeps the annotation. A change without a trigger time clears it.
      await settled();
      const writes = store.writes.length;
      const current = await store.get(pods, "ns", "b");
      await store.update(pods, { ...current!, status: pod("web", "b", "10.0.0.2", { since: "2026-01-01T00:03:00Z" }).status });
      await settled();
      assert.equal(store.writes.length, writes + 1);
      await store.delete(pods, "ns", "b");
      await wait("cleared trigger time", async () => (await times()).every((time) => time === undefined));
      assert.deepEqual(errors, []);
    });
});

test("the Pod projection keeps the Ready transition time", () => {
  const before = pod("web", "a", "10.0.0.1", { ready: false, since: "2026-01-01T00:00:00Z" });
  const after = pod("web", "a", "10.0.0.1", { ready: false, since: "2026-01-01T00:01:00Z" });
  assert.deepEqual(record(projectEndpointPod(before).status)?.conditions, [{ type: "Ready", status: "False", lastTransitionTime: "2026-01-01T00:00:00Z" }]);
  assert.ok(projectEndpointPodChange({ type: "MODIFIED", object: after, previous: before, revision: "2" }));
  assert.equal(projectEndpointPodChange({ type: "MODIFIED", object: structuredClone(before), previous: before, revision: "2" }), undefined);
});

function hintPlan(create: Value[][], update: Value[][] = [], unchanged: Value[][] = []): EndpointSlicePlan {
  const slice = (list: Value[]): KubernetesObject => ({ ...structuredClone(placeholder), endpoints: list });
  return { create: create.map(slice), update: update.map(slice), unchanged: unchanged.map(slice), remove: [] };
}

function zoned(zone: string | undefined, options: { ready?: boolean; hint?: string } = {}): Value {
  return {
    addresses: ["10.0.0.1"], conditions: { ready: options.ready ?? true }, ...(zone === undefined ? {} : { zone }),
    ...(options.hint === undefined ? {} : { hints: { forZones: [{ name: options.hint }] } }),
  };
}

function hintsOf(list: KubernetesObject[]): string[][] {
  return list.map((slice) => records(slice.endpoints).map((endpoint) => records(record(endpoint.hints)?.forZones).map(({ name }) => name).join() || "-"));
}

function zoneNodes(cpu: Record<string, string>): KubernetesObject[] {
  return Object.entries(cpu).map(([zone, value]) => node(`node-${zone}`, zone, { cpu: value }));
}

test("topology hints follow the upstream allocation examples", () => {
  const cases: Array<{ name: string; cpu: Record<string, string>; create: Value[][]; update?: Value[][]; created: string[][]; updated?: string[][]; event: RegExp }> = [
    { name: "no node information", cpu: {}, create: [[zoned("a")]], created: [["-"]], event: /^Insufficient Node information: .*, addressType: IPv4$/ },
    { name: "a single zone", cpu: { a: "4" }, create: [[zoned("a"), zoned("a")]], created: [["-", "-"]], event: /^Insufficient Node information/ },
    { name: "fewer endpoints than zones", cpu: { a: "3", b: "4", c: "3" }, create: [[zoned("a"), zoned("b")]], created: [["-", "-"]],
      event: /^Insufficient number of endpoints \(2 endpoints, 3 zones\), addressType: IPv4$/ },
    { name: "two endpoints for two zones", cpu: { a: "4500m", b: "5500m" }, create: [[zoned("a"), zoned("b")]], created: [["a", "b"]],
      event: /^Topology Aware Hints has been enabled, addressType: IPv4$/ },
    { name: "endpoints that are not ready", cpu: { a: "4500m", b: "5500m" },
      create: [[zoned("a"), zoned("b"), zoned("b", { ready: false }), { addresses: ["10.0.0.9"], zone: "b" }]], created: [["a", "b", "-", "-"]], event: /enabled/ },
    { name: "one endpoint moves to a zone that lacks endpoints", cpu: { a: "3500m", b: "3500m", c: "3" },
      create: [[zoned("a"), zoned("b")], [zoned("c"), zoned("c"), zoned("a")]], update: [[zoned("a"), zoned("a")], [zoned("b"), zoned("c"), zoned("a")]],
      created: [["b", "b"], ["c", "c", "a"]], updated: [["a", "a"], ["b", "c", "a"]], event: /enabled/ },
    { name: "minimums above the number of endpoints", cpu: { a: "10", b: "1", c: "1" }, create: [[zoned("a"), zoned("b"), zoned("c")]], created: [["-", "-", "-"]],
      event: /^Unable to allocate minimum required endpoints to each zone without exceeding overload threshold \(3 endpoints, 3 zones\)/ },
    { name: "an endpoint without a zone", cpu: { a: "4", b: "4" }, create: [[zoned("a"), zoned("b"), zoned("b"), zoned(undefined)]], created: [["-", "-", "-", "-"]],
      event: /^One or more endpoints do not have a zone specified/ },
  ];
  for (const { name, cpu, create, update, created, updated, event } of cases) {
    const plan = hintPlan(create, update);
    const reported = new EndpointTopologyHints().assign("ns/web", "IPv4", plan, zoneNodes(cpu));
    assert.deepEqual(hintsOf(plan.create), created, name);
    assert.deepEqual(hintsOf(plan.update), updated ?? [], name);
    assert.match(reported?.message ?? "", event, name);
    assert.equal(reported?.reason, /enabled/.test(event.source) ? "TopologyAwareHintsEnabled" : "TopologyAwareHintsDisabled", name);
    assert.equal(reported?.type, /enabled/.test(event.source) ? "Normal" : "Warning", name);
  }
});

test("topology hints rewrite an unchanged slice only when its hints no longer fit", () => {
  const cpu = zoneNodes({ a: "4", b: "4" });
  const balanced = [zoned("a", { hint: "a" }), zoned("b", { hint: "b" })];
  const kept = hintPlan([], [], [balanced]);
  const hints = new EndpointTopologyHints();
  assert.equal(hints.assign("ns/web", "IPv4", kept, cpu)?.reason, "TopologyAwareHintsEnabled");
  assert.deepEqual([kept.update.length, kept.unchanged.length], [0, 1]);
  assert.equal(hints.assign("ns/web", "IPv4", hintPlan([], [], [balanced]), cpu), undefined);

  for (const stale of [
    [zoned("a", { hint: "a" }), zoned("b")],
    [zoned("a", { hint: "a" }), zoned("b", { hint: "removed" })],
    [zoned("a", { hint: "a" }), zoned("b", { hint: "a" }), zoned("b", { hint: "a" }), zoned("b", { hint: "a" })],
  ]) {
    const original = structuredClone(stale), rewritten = hintPlan([], [], [stale]);
    new EndpointTopologyHints().assign("ns/web", "IPv4", rewritten, cpu);
    assert.deepEqual([rewritten.update.length, rewritten.unchanged.length], [1, 0]);
    assert.ok(hintsOf(rewritten.update)[0]!.every((zone) => zone === "a" || zone === "b"));
    assert.deepEqual(stale, original);
  }
});

test("topology hints ignore unsuitable nodes and report overloaded Services", () => {
  const web = [zoned("a"), zoned("a"), zoned("b"), zoned("b")];
  const ignored = [node("control", undefined, { labels: { "node-role.kubernetes.io/control-plane": "" } }), node("down", undefined, { ready: false })];
  const hints = new EndpointTopologyHints(), plan = hintPlan([web]);
  hints.assign("ns/web", "IPv4", plan, [...zoneNodes({ a: "4", b: "4" }), ...ignored]);
  assert.deepEqual(hintsOf(plan.create), [["a", "a", "b", "b"]]);

  for (const unusable of [node("no-zone"), node("no-cpu", "a", { cpu: "0" })]) {
    const disabled = hintPlan([structuredClone(web)]);
    assert.match(new EndpointTopologyHints().assign("ns/web", "IPv4", disabled, [...zoneNodes({ a: "4", b: "4" }), unusable])!.message, /Insufficient Node/);
    assert.deepEqual(hintsOf(disabled.create), [["-", "-", "-", "-"]]);
  }

  assert.deepEqual(hints.overloadedServices(zoneNodes({ a: "4", b: "4" })), []);
  hints.invalidateNodes();
  assert.deepEqual(hints.overloadedServices(zoneNodes({ a: "4", b: "40" })), ["ns/web"]);
  hints.invalidateNodes();
  assert.deepEqual(hints.overloadedServices(zoneNodes({ a: "4", b: "4", c: "4" })), ["ns/web"]);
  hints.invalidateNodes();
  assert.deepEqual(hints.overloadedServices(zoneNodes({ a: "4" })), ["ns/web"]);
  assert.equal(hints.remove("ns/web", "IPv4")?.message, "Topology Aware Hints has been disabled, addressType: IPv4");
  assert.equal(hints.remove("ns/web", "IPv4"), undefined);
  assert.deepEqual(hints.overloadedServices(zoneNodes({ a: "4" })), []);
});

test("the topology mode annotation selects topology hints", () => {
  const enabled = (annotations: Record<string, string> | undefined): boolean => topologyHintsEnabled(service("web", {}, { annotations }));
  const mode = "service.kubernetes.io/topology-mode", deprecated = "service.kubernetes.io/topology-aware-hints";
  const cases: Array<[Record<string, string> | undefined, boolean]> = [
    [undefined, false], [{}, false], [{ [mode]: "Auto" }, true], [{ [mode]: "auto" }, true], [{ [mode]: "AUTO" }, false],
    [{ [mode]: "Disabled" }, false], [{ [deprecated]: "auto" }, true], [{ [deprecated]: "Disabled", [mode]: "Auto" }, false],
  ];
  for (const [annotations, expected] of cases) assert.equal(enabled(annotations), expected, JSON.stringify(annotations));
});

test("topology mode Auto publishes hints and follows node changes", async () => {
  const annotations = { "service.kubernetes.io/topology-mode": "Auto" };
  await withController([node("node-a", "a"), node("node-b", "b"), service("web", { trafficDistribution: "PreferSameNode" }, { annotations }),
    ...["a", "b"].flatMap((zone) => [1, 2, 3].map((index) => pod("web", `${zone}-${index}`, `10.0.${zone === "a" ? 1 : 2}.${index}`, { node: `node-${zone}` })))],
  async ({ store, wait, sliceList, settled, errors }) => {
    const zones = async (): Promise<string> => (await sliceList("web")).flatMap((slice) => records(slice.endpoints).map((endpoint) =>
      `${endpoint.zone}:${records(record(endpoint.hints)?.forZones).map(({ name }) => name).join("+")}${record(endpoint.hints)?.forNodes === undefined ? "" : "!"}`)).sort().join();
    const reasons = async (): Promise<string[]> => (await store.list(events, "ns")).items.map((event) => String(event.reason)).sort();
    await wait("own zone hints", async () => await zones() === "a:a,a:a,a:a,b:b,b:b,b:b");
    await wait("enabled event", async () => (await reasons()).join() === "TopologyAwareHintsEnabled");

    // Without a second ready zone the hints would overload the remaining one.
    await store.update(nodes, node("node-b", "b", { ready: false }));
    await wait("removed hints", async () => await zones() === "a:,a:,a:,b:,b:,b:");
    await wait("disabled event", async () => (await reasons()).join() === "TopologyAwareHintsDisabled,TopologyAwareHintsEnabled");

    // The Service is not tracked without hints. Its next sync restores them, like upstream.
    await store.update(nodes, node("node-b", "b"));
    await store.create(pods, pod("web", "a-4", "10.0.1.4", { node: "node-a" }));
    await store.create(pods, pod("web", "b-4", "10.0.2.4", { node: "node-b" }));
    await wait("restored hints", async () => await zones() === "a:a,a:a,a:a,a:a,b:b,b:b,b:b,b:b");

    const current = await store.get(services, "ns", "web");
    await store.update(services, { ...current!, metadata: { ...current!.metadata, annotations: {} } });
    await wait("traffic distribution hints", async () => await zones() === "a:a!,a:a!,a:a!,a:a!,b:b!,b:b!,b:b!,b:b!");
    await settled();
    assert.deepEqual(errors, []);
  });
});

test("API defaults fill in endpoint port names and protocols", () => {
  const normalize = (resource: ResourceDefinition, value: Value): KubernetesObject => normalizeObject(value, resource, "ns");
  const endpoint = normalize(endpoints, { apiVersion: "v1", kind: "Endpoints", metadata: { name: "web" },
    subsets: [{ addresses: [{ ip: "192.0.2.1" }], ports: [{ port: 80 }, { name: "dns", port: 53, protocol: "UDP" }] }] });
  assert.deepEqual(records(endpoint.subsets)[0]!.ports, [{ port: 80, protocol: "TCP" }, { name: "dns", port: 53, protocol: "UDP" }]);
  const slice = normalize(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "web" }, addressType: "IPv4",
    endpoints: [], ports: [{ port: 80 }, { name: "dns", port: 53, protocol: "UDP" }] });
  assert.deepEqual(slice.ports, [{ port: 80, name: "", protocol: "TCP" }, { name: "dns", port: 53, protocol: "UDP" }]);
  assert.doesNotThrow(() => normalize(slices, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "web" }, addressType: "IPv4", endpoints: [] }));
});

test("new slices take the first free name", async () => {
  await withController([node("node"), service("web"), ...Array.from({ length: 250 }, (_, index) => pod("web", `pod-${index}`, address(index)))],
    async ({ store, wait, sliceList, settled, errors }) => {
      await wait("initial slices", async () => sliceAddresses(await sliceList("web")).length === 250);
      await settled();
      const before = await sliceList("web");
      assert.equal(before.length, 3);
      // The controller no longer owns a relabelled slice and must not reuse its name.
      const [relabelled] = before;
      const labels = { ...relabelled!.metadata.labels, "endpointslice.kubernetes.io/managed-by": "someone-else" };
      await store.update(slices, { ...relabelled!, metadata: { ...relabelled!.metadata, labels } });
      const managed = async (): Promise<KubernetesObject[]> =>
        (await sliceList("web")).filter((slice) => slice.metadata.labels?.["endpointslice.kubernetes.io/managed-by"] === SLICE_MANAGER);
      await wait("replacement", async () => sliceAddresses(await managed()).length === 250);
      await settled();
      assert.equal((await sliceList("web")).length, 4);
      assert.equal((await managed()).some((slice) => slice.metadata.name === relabelled!.metadata.name), false);

      // A deleted slice gets the same name again.
      const [deleted] = await managed();
      await store.delete(slices, "ns", deleted!.metadata.name!);
      await wait("recreated slice", async () => sliceAddresses(await managed()).length === 250);
      const recreated = await store.get(slices, "ns", deleted!.metadata.name!);
      assert.ok(recreated);
      assert.notEqual(recreated.metadata.uid, deleted!.metadata.uid);
      assert.deepEqual(errors, []);
    });
});

test("existing slices are adopted in place", async () => {
  const slice: KubernetesObject = {
    apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", addressType: "IPv4", ports: [{ name: "http", protocol: "TCP", port: 80 }],
    metadata: { name: "eps-0123456789abcdef0123456789abcdef", namespace: "ns", uid: "slice-uid",
      labels: { "kubernetes.io/service-name": "web", "endpointslice.kubernetes.io/managed-by": SLICE_MANAGER },
      ownerReferences: [{ apiVersion: "v1", kind: "Service", name: "web", uid: "web-uid", controller: true, blockOwnerDeletion: true }] },
    endpoints: [{ addresses: ["10.0.0.1"], conditions: { ready: true, serving: true, terminating: false }, nodeName: "node",
      targetRef: { apiVersion: "v1", kind: "Pod", namespace: "ns", name: "a", uid: "a-uid" } }],
  };
  await withController([node("node"), service("web"), pod("web", "a", "10.0.0.1"), pod("web", "b", "10.0.0.2"), slice],
    async ({ store, wait, sliceList, settled }) => {
      await wait("both Pods", async () => sliceAddresses(await sliceList("web")).length === 2);
      await settled();
      assert.deepEqual(store.sliceWrites(), [`update ${slice.metadata.name}`]);
      assert.equal((await sliceList("web"))[0]!.metadata.uid, "slice-uid");
    });
});
