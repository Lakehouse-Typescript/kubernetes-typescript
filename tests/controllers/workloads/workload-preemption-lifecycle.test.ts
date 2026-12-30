import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function pod(name: string, priority: number, nodeName?: string, group?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name, finalizers: ["example.com/hold"] },
    spec: { priority, terminationGracePeriodSeconds: 0, containers: [{ name: "app", image: "app" }],
      ...(nodeName === undefined ? {} : { nodeName }), ...(group === undefined ? {} : { schedulingGroup: { podGroupName: group } }) },
    status: { phase: "Running" } };
}

test("workload preemption retains incomplete disruption units and marks complete ones", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, genericWorkload: true,
    podGroupPreemptionPolicy: true, shutdownGracePeriodMs: 0 });
  try {
    await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: "workers", namespace: "default", uid: "workers" },
      spec: { priority: 10, disruptionMode: { all: {} }, schedulingPolicy: { gang: { minCount: 2 } } } });
    const first = await store.create(pods, pod("first", 10, "n1", "workers"));
    const second = await store.create(pods, pod("second", 10, "n2", "workers"));
    const incoming = await store.create(pods, pod("incoming", 100));
    await server.preemptWorkloadPods(incoming, [first], "n1");
    assert.equal((await store.get(pods, "default", "first"))?.metadata.deletionTimestamp, undefined);
    assert.equal((await store.get(pods, "default", "incoming"))?.status?.nominatedNodeName, "n1");
    await server.preemptWorkloadPods(incoming, [first, second], "n1");
    for (const name of ["first", "second"]) {
      const deleting = (await store.get(pods, "default", name))!;
      assert.ok(deleting.metadata.deletionTimestamp);
      assert.ok((deleting.status?.conditions as Array<{ reason: string }>).some((item) => item.reason === "PreemptionByScheduler"));
    }
    const group = (await store.get(groups, "default", "workers"))!;
    assert.ok((group.status?.conditions as Array<{ type: string }>).some((item) => item.type === "DisruptionTarget"));
  } finally { await server.close(); await store.close(); }
});

test("workload preemption handles orphaned groups, malformed victims, and existing conditions", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, genericWorkload: true,
    podGroupPreemptionPolicy: true, shutdownGracePeriodMs: 0 });
  const group = (name: string, withDisruptionTarget = false): KubernetesObject => ({
    apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
    metadata: { name, namespace: "default", uid: name, generation: 7 },
    spec: { priority: 10, disruptionMode: { all: {} }, schedulingPolicy: { gang: { minCount: 1 } } },
    ...(withDisruptionTarget ? { status: { conditions: [{ type: "DisruptionTarget", status: "True", reason: "PreemptionByScheduler" }] } } : {}),
  });
  try {
    await store.create(groups, group("already-disrupted", true));
    await store.create(groups, group("fresh"));
    const existingVictim = await store.create(pods, pod("existing-victim", 10, "n1", "already-disrupted"));
    const freshVictim = await store.create(pods, pod("fresh-victim", 10, "n1", "fresh"));
    const orphanedVictim = await store.create(pods, pod("orphaned-victim", 10, "n1", "missing-group"));
    const incoming = await store.create(pods, pod("incoming", 100));
    const missingName: KubernetesObject = {
      apiVersion: "v1", kind: "Pod", metadata: { namespace: "default", uid: "missing-name" },
      spec: { nodeName: "n1", schedulingGroup: { podGroupName: "missing-group" } },
    };

    await server.preemptWorkloadPods(incoming, [existingVictim, freshVictim, orphanedVictim, missingName], "n1");

    for (const name of ["existing-victim", "fresh-victim", "orphaned-victim"]) {
      assert.ok((await store.get(pods, "default", name))?.metadata.deletionTimestamp);
    }
    const alreadyDisrupted = (await store.get(groups, "default", "already-disrupted"))!;
    assert.deepEqual(alreadyDisrupted.status?.conditions, [{
      type: "DisruptionTarget", status: "True", reason: "PreemptionByScheduler",
    }]);
    const fresh = (await store.get(groups, "default", "fresh"))!;
    assert.ok((fresh.status?.conditions as Array<{ reason: string; observedGeneration?: number }>).some((condition) =>
      condition.reason === "PreemptionByScheduler" && condition.observedGeneration === 7));
  } finally { await server.close(); await store.close(); }
});

test("workload preemption marks composite disruption units", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const composites = registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, genericWorkload: true,
    compositePodGroup: true, podGroupPreemptionPolicy: true, shutdownGracePeriodMs: 0 });
  try {
    const rootGroup = await store.create(composites, { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup",
      metadata: { name: "root", namespace: "default", uid: "root", generation: 4 },
      spec: { priority: 5, disruptionMode: { all: {} }, schedulingPolicy: { basic: {} } } });
    await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: "leaf", namespace: "default", uid: "leaf" },
      spec: { priority: 10, parentCompositePodGroupName: "root", schedulingPolicy: { gang: { minCount: 1 } } } });
    const victim = await store.create(pods, pod("leaf-victim", 10, "n1", "leaf"));
    const incoming = await store.create(pods, pod("incoming", 100));

    await server.preemptWorkloadPods(incoming, [victim], "n1");

    assert.ok((await store.get(pods, "default", "leaf-victim"))?.metadata.deletionTimestamp);
    const root = (await store.get(composites, "default", "root"))!;
    assert.ok((root.status?.conditions as Array<{ reason: string; observedGeneration?: number }>).some((condition) =>
      condition.reason === "PreemptionByScheduler" && condition.observedGeneration === 4));

    await server.preemptWorkloadPods(rootGroup, [], "n1");
    const neverPreempt = await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: "never-preempt", namespace: "default", uid: "never-preempt" },
      spec: { preemptionPolicy: "Never" } });
    await server.preemptWorkloadPods(neverPreempt, [], "n1");
  } finally { await server.close(); await store.close(); }
});

test("workload preemption skips group identities replaced during cleanup", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, genericWorkload: true,
    podGroupPreemptionPolicy: true, shutdownGracePeriodMs: 0 });
  const originalGet = store.get.bind(store);
  let staleGroupReads = 0;
  try {
    await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: "workers", namespace: "default", uid: "workers" },
      spec: { priority: 10, disruptionMode: { all: {} }, schedulingPolicy: { gang: { minCount: 1 } } } });
    const victim = await store.create(pods, pod("victim", 10, "n1", "workers"));
    const incoming = await store.create(pods, pod("incoming", 100));
    Object.assign(store, { async get(resource: ResourceDefinition, namespace: string | undefined, name: string) {
      const current = await originalGet(resource, namespace, name);
      if (resource === groups && current !== undefined) {
        staleGroupReads++;
        return { ...current, metadata: { ...current.metadata, uid: "replaced" } };
      }
      return current;
    } });

    await server.preemptWorkloadPods(incoming, [victim]);

    assert.ok((await originalGet(pods, "default", "victim"))?.metadata.deletionTimestamp);
    assert.equal(staleGroupReads, 1);
    assert.equal((await originalGet(groups, "default", "workers"))?.status?.conditions, undefined);
  } finally { await server.close(); await store.close(); }
});

test("workload preemption skips malformed groups returned by storage", async () => {
  const pods = { plural: "pods" }, groups = { plural: "podgroups" }, composites = { plural: "compositepodgroups" };
  const preemptor: KubernetesObject = { apiVersion: "v1", kind: "Pod",
    metadata: { name: "incoming", namespace: "default", uid: "incoming" } };
  const resources = new Map([["pods", pods], ["podgroups", groups], ["compositepodgroups", composites]]);
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    registry: { getByPlural(plural: string) { return resources.get(plural); } },
    store: {
      async get() { return preemptor; },
      async list(resource: { plural: string }) {
        return resource === pods ? { items: [] } : { items: [{ apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup", metadata: {} }] };
      },
    },
  }) as unknown as { preemptWorkloadPods(current: KubernetesObject, victims: KubernetesObject[]): Promise<void> };

  await server.preemptWorkloadPods(preemptor, []);
});

test("resize preemption checks the current Pod and node before selecting victims", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, resizePreemption: true, shutdownGracePeriodMs: 0 });
  try {
    const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "n1" },
      spec: { podPreemptionPolicy: { disableResizePreemption: ["example.com/controller"] } } });
    const incomingPod = pod("incoming", 100, "n1");
    incomingPod.status = { phase: "Running", conditions: [{ type: "PodResizePending", status: "True", reason: "Deferred" }] };
    const incoming = await store.create(pods, incomingPod);
    const victim = await store.create(pods, pod("victim", 10, "n1"));
    const other = await store.create(pods, pod("other", 1, "n2"));
    const higher = await store.create(pods, pod("higher", 200, "n1"));
    await server.preemptResizePods(incoming, "n1", [victim, other, higher]);
    assert.equal((await store.get(pods, "default", "victim"))?.metadata.deletionTimestamp, undefined);
    await store.update(nodes, { ...node, spec: {} }, node.metadata.resourceVersion);
    await server.preemptResizePods({ ...incoming, metadata: { ...incoming.metadata, uid: "stale" } }, "n1", [victim]);
    await server.preemptResizePods(incoming, "n2", [victim]);
    await server.preemptResizePods(incoming, "n1", [{ ...victim, metadata: { ...victim.metadata, uid: "stale" } }]);
    assert.equal((await store.get(pods, "default", "victim"))?.metadata.deletionTimestamp, undefined);
    await server.preemptResizePods(incoming, "n1", [victim, other, higher]);
    assert.ok((await store.get(pods, "default", "victim"))?.metadata.deletionTimestamp);
    assert.equal((await store.get(pods, "default", "other"))?.metadata.deletionTimestamp, undefined);
    assert.equal((await store.get(pods, "default", "higher"))?.metadata.deletionTimestamp, undefined);
    assert.equal((await store.get(pods, "default", "incoming"))?.status?.nominatedNodeName, undefined);
  } finally { await server.close(); await store.close(); }
});

test("resize preemption keeps cross-node disruption units together", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, genericWorkload: true,
    podGroupPreemptionPolicy: true, resizePreemption: true, shutdownGracePeriodMs: 0 });
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "n1" } });
    for (const name of ["workers", "other"]) {
      await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
        metadata: { name, namespace: "default", uid: name },
        spec: { priority: 10, disruptionMode: { all: {} }, schedulingPolicy: { gang: { minCount: 1 } } } });
    }
    const incomingPod = pod("incoming", 100, "n1", "incoming-group");
    incomingPod.status = { phase: "Running", conditions: [{ type: "PodResizePending", status: "True", reason: "Deferred" }] };
    const incoming = await store.create(pods, incomingPod);
    const onNode = await store.create(pods, pod("on-node", 10, "n1", "workers"));
    const sibling = await store.create(pods, pod("sibling", 10, "n2", "workers"));
    const unrelated = await store.create(pods, pod("unrelated", 10, "n2", "other"));

    await server.preemptResizePods(incoming, "n1", [onNode, sibling, unrelated]);

    assert.ok((await store.get(pods, "default", "on-node"))?.metadata.deletionTimestamp);
    assert.ok((await store.get(pods, "default", "sibling"))?.metadata.deletionTimestamp);
    assert.equal((await store.get(pods, "default", "unrelated"))?.metadata.deletionTimestamp, undefined);
  } finally { await server.close(); await store.close(); }
});

test("workload preemption ignores unavailable resources and stale preemptor identities", async () => {
  const podsResource = { plural: "pods" };
  const groupsResource = { plural: "podgroups" };
  let reads = 0;
  const makeServer = (resources: Record<string, object | undefined>) => Object.assign(Object.create(KubeApiServer.prototype) as object, {
    registry: { getByPlural(plural: string) { return resources[plural]; } },
    store: {
      async get() { reads++; return undefined; },
      async list() { assert.fail("preemption should return before listing resources"); },
    },
  }) as unknown as { preemptWorkloadPods(preemptor: KubernetesObject, victims: KubernetesObject[], nodeName?: string): Promise<void> };
  const preemptor: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "incoming", namespace: "ns", uid: "incoming" } };

  await makeServer({}).preemptWorkloadPods(preemptor, []);
  await makeServer({ pods: podsResource }).preemptWorkloadPods(preemptor, []);
  await makeServer({ pods: podsResource, podgroups: groupsResource }).preemptWorkloadPods({
    apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup", metadata: { name: "work", namespace: "ns" },
  }, []);
  await makeServer({ pods: podsResource, podgroups: groupsResource }).preemptWorkloadPods({
    apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns" },
  }, []);
  await makeServer({ pods: podsResource, podgroups: groupsResource }).preemptWorkloadPods(preemptor, []);

  assert.equal(reads, 1);

  const nodesResource = { plural: "nodes" };
  const resizePreemptor: KubernetesObject = { apiVersion: "v1", kind: "Pod",
    metadata: { name: "resize", namespace: "ns", uid: "resize" }, spec: { nodeName: "n1" },
    status: { conditions: [{ type: "PodResizePending", status: "True", reason: "Deferred" }] } };
  const deferredServer = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    resizePreemption: true,
    registry: { getByPlural(plural: string) { return plural === "pods" ? podsResource : plural === "nodes" ? nodesResource : undefined; } },
    store: {
      async get(resource: { plural: string }) { return resource.plural === "pods" ? resizePreemptor : { metadata: { name: "n1" } }; },
      async list(resource: { plural: string }) { assert.equal(resource, podsResource); return { items: [] }; },
    },
  }) as unknown as { preemptWorkloadPods(current: KubernetesObject, victims: KubernetesObject[], nodeName: string, deferredResize: boolean): Promise<void> };
  await deferredServer.preemptWorkloadPods(resizePreemptor, [], "n1", true);
});
