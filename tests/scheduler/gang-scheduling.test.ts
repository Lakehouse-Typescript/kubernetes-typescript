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

test("gang placement waits for both quorum and sufficient capacity", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const node = (name: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Node", metadata: { name },
    status: { allocatable: { cpu: "1", memory: "1Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] },
  });
  const pod = (name: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
    spec: { schedulingGroup: { podGroupName: "training" }, containers: [
      { name: "worker", image: "worker", resources: { requests: { cpu: "1" } } },
    ] },
  });
  await store.create(nodes, node("node-1"));
  await store.create(pods, pod("worker-1"));
  await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
    metadata: { name: "training", namespace: "default", uid: "group" },
    spec: { schedulingPolicy: { gang: { minCount: 2 } } } });
  const controller = new AbortController(), errors: unknown[] = [];
  const running = new DefaultScheduler(store, registry, { genericWorkload: true, onError: (error) => errors.push(error) }).run(controller.signal);
  const condition = async () => {
    const group = await store.get(groups, "default", "training");
    return (group?.status?.conditions as Array<{ status: string; reason: string }> | undefined)?.[0];
  };
  try {
    await store.create(pods, pod("worker-2"));
    await waitUntil(async () => (await condition())?.reason === "Unschedulable");
    assert.equal((await store.get(pods, "default", "worker-1"))?.spec?.nodeName, undefined);
    assert.equal((await store.get(pods, "default", "worker-2"))?.spec?.nodeName, undefined);
    await store.create(nodes, node("node-2"));
    await waitUntil(async () => (await condition())?.status === "True");
    const first = (await store.get(pods, "default", "worker-1"))?.spec?.nodeName;
    const second = (await store.get(pods, "default", "worker-2"))?.spec?.nodeName;
    assert.ok(first && second && first !== second);
    assert.deepEqual(errors, []);
    const group = (await store.get(groups, "default", "training"))!;
    await store.update(groups, { ...group, spec: { schedulingPolicy: { gang: { minCount: 3 } } } }, group.metadata.resourceVersion);
    await store.create(pods, pod("worker-3"));
    await store.create(nodes, node("node-3"));
    await waitUntil(async () => (await store.get(pods, "default", "worker-3"))?.spec?.nodeName === "node-3");
    assert.equal((await condition())?.status, "True");
  } finally {
    controller.abort();
    await running;
  }
});

test("workload API gating and PodGroup updates follow the feature setting", async () => {
  for (const enabled of [false, true]) {
    const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token", genericWorkload: enabled,
      runtimeConfig: "scheduling.k8s.io/v1beta1=true" });
    await server.listen();
    const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
    const base = "http://127.0.0.1:" + port;
    const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
    const path = "/apis/scheduling.k8s.io/v1beta1/namespaces/default/podgroups";
    const post = (url: string, body: unknown) => fetch(base + url, { method: "POST", headers, body: JSON.stringify(body) });
    try {
      const discovery = await fetch(base + path, { headers });
      assert.equal(discovery.status, enabled ? 200 : 404);
      const pod = await post("/api/v1/namespaces/default/pods", {
        apiVersion: "v1", kind: "Pod", metadata: { name: "worker" },
        spec: { schedulingGroup: { podGroupName: "training" }, containers: [{ name: "worker", image: "worker" }] },
      });
      const podObject = await pod.json() as KubernetesObject;
      assert.equal(pod.status, 201, JSON.stringify(podObject));
      assert.deepEqual(podObject.spec?.schedulingGroup, enabled ? { podGroupName: "training" } : undefined);
      if (!enabled) continue;
      const manifest = { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
        metadata: { name: "training" }, spec: { schedulingPolicy: { gang: { minCount: 2 } } } };
      const invalid = await post(path, { ...manifest, metadata: { name: "invalid" },
        spec: { schedulingPolicy: { gang: { minCount: 0 } } } });
      assert.equal(invalid.status, 422, await invalid.text());
      const created = await post(path, manifest);
      assert.equal(created.status, 201, await created.text());
      const patch = (body: unknown) => fetch(base + path + "/training", { method: "PATCH",
        headers: { ...headers, "content-type": "application/merge-patch+json" }, body: JSON.stringify(body) });
      const resize = await patch({ spec: { schedulingPolicy: { gang: { minCount: 3 } } } });
      assert.equal(resize.status, 200, await resize.text());
      const change = await patch({ spec: { schedulingPolicy: { gang: null, basic: {} } } });
      assert.equal(change.status, 422, await change.text());
    } finally {
      await server.close();
      await server.store.close?.();
    }
  }
});

test("workload preemption evicts complete lower-priority groups across nodes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, genericWorkload: true });
  await server.listen();
  for (const name of ["node-1", "node-2"]) {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name },
      status: { allocatable: { cpu: "1", memory: "1Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
  }
  for (const [name, priority, all] of [["low", 10, true], ["high", 20, false]] as const) {
    await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name, namespace: "default", uid: name },
      spec: { priority, schedulingPolicy: { gang: { minCount: 2 } }, ...(all ? { disruptionMode: { all: {} } } : {}) } });
  }
  const pod = (name: string, group: string, nodeName?: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
    spec: { schedulingGroup: { podGroupName: group }, priority: group === "low" ? 10 : 20, terminationGracePeriodSeconds: 0,
      ...(nodeName === undefined ? {} : { nodeName }), containers: [
        { name: "worker", image: "worker", resources: { requests: { cpu: "1" } } },
      ] },
  });
  await store.create(pods, pod("low-1", "low", "node-1"));
  await store.create(pods, pod("low-2", "low", "node-2"));
  await store.create(pods, pod("high-1", "high"));
  await store.create(pods, pod("high-2", "high"));
  const controller = new AbortController(), evictions: string[][] = [], errors: unknown[] = [];
  const running = new DefaultScheduler(store, registry, { genericWorkload: true,
    onError: (error) => errors.push(error),
    onPreemptWorkload: async (preemptor, victims, nodeName) => {
      evictions.push(victims.map((victim) => String(victim.metadata.name)).sort());
      await server.preemptWorkloadPods(preemptor, victims, nodeName);
    },
  }).run(controller.signal);
  try {
    await waitUntil(async () => typeof (await store.get(pods, "default", "high-1"))?.spec?.nodeName === "string" &&
      typeof (await store.get(pods, "default", "high-2"))?.spec?.nodeName === "string");
    assert.deepEqual(evictions[0], ["low-1", "low-2"]);
    assert.equal(await store.get(pods, "default", "low-1"), undefined);
    assert.equal(await store.get(pods, "default", "low-2"), undefined);
    assert.deepEqual(errors, []);
  } finally {
    controller.abort();
    await running;
    await server.close();
    await server.store.close?.();
  }
});
