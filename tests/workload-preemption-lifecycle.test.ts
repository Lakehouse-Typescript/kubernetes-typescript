import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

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
});
