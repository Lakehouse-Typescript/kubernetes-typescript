import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function waitUntil(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!await check()) {
    if (Date.now() > deadline) assert.fail("scheduler did not reach the expected state");
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
  }
}

test("topology gangs select one feasible domain and retain it when scaled", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const node = (name: string, zone?: string): KubernetesObject => ({ apiVersion: "v1", kind: "Node",
    metadata: { name, labels: zone === undefined ? {} : { "example.com/zone": zone } },
    status: { allocatable: { cpu: "1", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
  const pod = (name: string): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "default", uid: name }, spec: { schedulingGroup: { podGroupName: "workers" },
      containers: [{ name: "worker", image: "worker", resources: { requests: { cpu: "1" } } }] } });
  for (const item of [node("a1", "a"), node("b1", "b"), node("unlabeled")]) await store.create(nodes, item);
  await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
    metadata: { name: "workers", namespace: "default", uid: "workers" }, spec: {
      schedulingPolicy: { gang: { minCount: 2 } }, schedulingConstraints: { topology: [{ key: "example.com/zone" }] },
    } });
  for (const name of ["p1", "p2"]) await store.create(pods, pod(name));
  const controller = new AbortController(), errors: unknown[] = [];
  const running = new DefaultScheduler(store, registry, { genericWorkload: true, topologyAwareWorkloadScheduling: true,
    onError: (error) => errors.push(error) }).run(controller.signal);
  try {
    await waitUntil(async () => (await store.get(groups, "default", "workers"))?.status?.conditions !== undefined);
    assert.equal((await store.get(pods, "default", "p1"))?.spec?.nodeName, undefined);
    await store.create(nodes, node("b2", "b"));
    await waitUntil(async () => (await store.get(pods, "default", "p2"))?.spec?.nodeName !== undefined);
    const assigned = await Promise.all(["p1", "p2"].map((name) => store.get(pods, "default", name)));
    assert.deepEqual(assigned.map((item) => item?.spec?.nodeName).sort(), ["b1", "b2"]);
    await store.create(pods, pod("p3"));
    await store.create(nodes, node("a2", "a"));
    await new Promise<void>((resolve) => setTimeout(resolve, 100));
    assert.equal((await store.get(pods, "default", "p3"))?.spec?.nodeName, undefined);
    await store.create(nodes, node("b3", "b"));
    await waitUntil(async () => (await store.get(pods, "default", "p3"))?.spec?.nodeName === "b3");
    assert.deepEqual(errors, []);
  } finally { controller.abort(); await running; }
});

test("topology and composite fields follow their feature gates", async () => {
  for (const enabled of [false, true]) {
    const server = new KubeApiServer({ runtimeConfig: "scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true", host: "127.0.0.1", port: 0, bearerToken: "admin-token", genericWorkload: true,
      compositePodGroup: enabled, topologyAwareWorkloadScheduling: enabled });
    await server.listen();
    const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
    const base = "http://127.0.0.1:" + port + "/apis/scheduling.k8s.io/v1alpha3/namespaces/default/";
    const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
    try {
      assert.equal((await fetch(base + "compositepodgroups", { headers })).status, enabled ? 200 : 404);
      const response = await fetch(base + "podgroups", { method: "POST", headers, body: JSON.stringify({
        apiVersion: "scheduling.k8s.io/v1alpha3", kind: "PodGroup", metadata: { name: "workers" },
        spec: { schedulingPolicy: { basic: {} }, schedulingConstraints: { topology: [{ key: "example.com/zone" }] } },
      }) });
      const result = await response.json() as KubernetesObject;
      assert.equal(response.status, 201, JSON.stringify(result));
      assert.equal(result.spec?.schedulingConstraints !== undefined, enabled);
    } finally { await server.close(); await server.store.close?.(); }
  }
});
