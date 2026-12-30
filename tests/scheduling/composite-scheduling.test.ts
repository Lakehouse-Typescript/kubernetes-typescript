import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

async function waitUntil(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!await check()) {
    if (Date.now() > deadline) assert.fail("scheduler did not reach the expected state");
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
  }
}

test("nested gangs commit together inside the parent topology domain", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const composites = registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3")!;
  const node = (name: string, zone: string, rack: string): KubernetesObject => ({ apiVersion: "v1", kind: "Node",
    metadata: { name, labels: { "example.com/zone": zone, "example.com/rack": rack } },
    status: { allocatable: { cpu: "1", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
  const ref = (templateName: string) => ({ workloadName: "workload", templateName });
  const composite = (name: string, parent?: string): KubernetesObject => ({ apiVersion: "scheduling.k8s.io/v1alpha3",
    kind: "CompositePodGroup", metadata: { name, namespace: "default", uid: name }, spec: {
      workloadRef: ref(name), schedulingPolicy: { gang: { minGroupCount: parent === undefined ? 2 : 1 } },
      ...(parent === undefined ? { schedulingConstraints: { topology: [{ key: "example.com/zone" }] } } :
        { parentCompositePodGroupName: parent }),
    } });
  const leaf = (name: string, parent: string): KubernetesObject => ({ apiVersion: "scheduling.k8s.io/v1beta1",
    kind: "PodGroup", metadata: { name, namespace: "default", uid: name }, spec: {
      workloadRef: ref(name), parentCompositePodGroupName: parent, schedulingPolicy: { gang: { minCount: 2 } },
      schedulingConstraints: { topology: [{ key: "example.com/rack" }] },
    } });
  const pod = (name: string, group: string): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "default", uid: name }, spec: { schedulingGroup: { podGroupName: group },
      containers: [{ name: "worker", image: "worker", resources: { requests: { cpu: "1" } } }] } });
  for (const item of [node("a1", "a", "a"), node("a2", "a", "a"), node("b1", "b", "b1"), node("b2", "b", "b1")]) {
    await store.create(nodes, item);
  }
  await store.create(composites, composite("root"));
  await store.create(composites, composite("nested", "root"));
  await store.create(groups, leaf("first", "nested"));
  await store.create(groups, leaf("second", "root"));
  for (const group of ["first", "second"]) for (const index of [1, 2]) await store.create(pods, pod(group + index, group));
  const controller = new AbortController(), errors: unknown[] = [];
  const running = new DefaultScheduler(store, registry, { genericWorkload: true, compositePodGroup: true,
    topologyAwareWorkloadScheduling: true, onError: (error) => errors.push(error) }).run(controller.signal);
  try {
    await new Promise<void>((resolve) => setTimeout(resolve, 100));
    for (const name of ["first1", "first2", "second1", "second2"]) {
      assert.equal((await store.get(pods, "default", name))?.spec?.nodeName, undefined);
    }
    await store.create(nodes, node("b3", "b", "b2"));
    await store.create(nodes, node("b4", "b", "b2"));
    await waitUntil(async () => (await store.get(pods, "default", "second2"))?.spec?.nodeName !== undefined);
    const names = await Promise.all(["first1", "first2", "second1", "second2"].map(async (name) =>
      (await store.get(pods, "default", name))?.spec?.nodeName));
    assert.deepEqual(names.sort(), ["b1", "b2", "b3", "b4"]);
    assert.deepEqual(errors, []);
  } finally { controller.abort(); await running; }
});

test("composite API validates templates, priority and immutable fields", async () => {
  const server = new KubeApiServer({ runtimeConfig: "scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true", host: "127.0.0.1", port: 0, bearerToken: "admin-token",
    genericWorkload: true, compositePodGroup: true });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/apis/scheduling.k8s.io/v1alpha3/namespaces/default/";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const post = (path: string, object: unknown) => fetch(base + path, { method: "POST", headers, body: JSON.stringify(object) });
  try {
    const object = { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup", metadata: { name: "root" },
      spec: { workloadRef: { workloadName: "workload", templateName: "root" }, schedulingPolicy: { gang: { minGroupCount: 2 } } } };
    const invalid = await post("compositepodgroups", { ...object, spec: { schedulingPolicy: { gang: { minGroupCount: 0 } } } });
    assert.equal(invalid.status, 422, await invalid.text());
    const created = await post("compositepodgroups", object);
    const result = await created.json() as KubernetesObject;
    assert.equal(created.status, 201, JSON.stringify(result));
    assert.equal(result.spec?.priority, 0);
    const patch = (body: unknown) => fetch(base + "compositepodgroups/root", { method: "PATCH",
      headers: { ...headers, "content-type": "application/merge-patch+json" }, body: JSON.stringify(body) });
    const resize = await patch({ spec: { schedulingPolicy: { gang: { minGroupCount: 3 } } } });
    assert.equal(resize.status, 200, await resize.text());
    const change = await patch({ spec: { parentCompositePodGroupName: "other" } });
    assert.equal(change.status, 422, await change.text());
    const invalidTemplate = await post("workloads", { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "Workload",
      metadata: { name: "bad" }, spec: { compositePodGroupTemplates: [{ name: "root", schedulingPolicy: { gang: { minGroupCount: 1 } },
        podGroupTemplates: [{ name: "leaf", schedulingPolicy: { basic: {} } }] }] } });
    assert.equal(invalidTemplate.status, 422, await invalidTemplate.text());
    const workload = await post("workloads", { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "Workload",
      metadata: { name: "valid" }, spec: { compositePodGroupTemplates: [{ name: "root", schedulingPolicy: { gang: { minGroupCount: 1 } },
        podGroupTemplates: [{ name: "leaf", schedulingPolicy: { gang: { minCount: 2 } } }] }] } });
    assert.equal(workload.status, 201, await workload.text());
    const patchWorkload = (body: unknown) => fetch(base + "workloads/valid", { method: "PATCH",
      headers: { ...headers, "content-type": "application/merge-patch+json" }, body: JSON.stringify(body) });
    const resizeWorkload = await patchWorkload({ spec: { compositePodGroupTemplates: [{ name: "root", schedulingPolicy: { gang: { minGroupCount: 2 } },
      podGroupTemplates: [{ name: "leaf", schedulingPolicy: { gang: { minCount: 3 } } }] }] } });
    assert.equal(resizeWorkload.status, 200, await resizeWorkload.text());
    const renamed = await patchWorkload({ spec: { compositePodGroupTemplates: [{ name: "renamed", schedulingPolicy: { gang: { minGroupCount: 2 } },
      podGroupTemplates: [{ name: "leaf", schedulingPolicy: { gang: { minCount: 3 } } }] }] } });
    assert.equal(renamed.status, 422, await renamed.text());
  } finally { await server.close(); await server.store.close?.(); }
});

test("composite preemption evicts the entire protected subtree", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const composites = registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3")!;
  const server = new KubeApiServer({ runtimeConfig: "scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true", host: "127.0.0.1", port: 0, store, genericWorkload: true, compositePodGroup: true });
  await server.listen();
  for (const name of ["n1", "n2"]) await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name },
    status: { allocatable: { cpu: "1", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
  const ref = (name: string) => ({ workloadName: "workload-" + name, templateName: name });
  for (const [name, priority, all] of [["low", 10, true], ["high", 20, false]] as const) {
    await store.create(composites, { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup",
      metadata: { name, namespace: "default", uid: name }, spec: { priority, workloadRef: ref(name),
        schedulingPolicy: { gang: { minGroupCount: 1 } }, ...(all ? { disruptionMode: { all: {} } } : {}) } });
    await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: name + "-leaf", namespace: "default", uid: name + "-leaf" }, spec: { priority, workloadRef: ref(name),
        parentCompositePodGroupName: name, schedulingPolicy: { gang: { minCount: 2 } },
        ...(all ? { disruptionMode: { all: {} } } : {}) } });
    for (const index of [1, 2]) {
      const podName = name + index;
      await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: podName, namespace: "default", uid: podName },
        spec: { priority, schedulingGroup: { podGroupName: name + "-leaf" }, terminationGracePeriodSeconds: 0,
          ...(all ? { nodeName: "n" + index } : {}),
          containers: [{ name: "worker", image: "worker", resources: { requests: { cpu: "1" } } }] } });
    }
  }
  const controller = new AbortController(), errors: unknown[] = [], evictions: string[][] = [];
  const running = new DefaultScheduler(store, registry, { genericWorkload: true, compositePodGroup: true,
    onError: (error) => errors.push(error), onPreemptWorkload: async (preemptor, victims, nodeName) => {
      evictions.push(victims.map((victim) => String(victim.metadata.name)).sort());
      await server.preemptWorkloadPods(preemptor, victims, nodeName);
    } }).run(controller.signal);
  try {
    await waitUntil(async () => (await store.get(pods, "default", "high2"))?.spec?.nodeName !== undefined);
    assert.deepEqual(evictions[0], ["low1", "low2"]);
    assert.equal(await store.get(pods, "default", "low1"), undefined);
    const low = await store.get(composites, "default", "low");
    assert.ok((low?.status?.conditions as Array<{ type: string }> | undefined)?.some((condition) => condition.type === "DisruptionTarget"));
    assert.deepEqual(errors, []);
  } finally { controller.abort(); await running; await server.close(); await server.store.close?.(); }
});
