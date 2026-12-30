import assert from "node:assert/strict";
import test from "node:test";
import { compositePodGroupProtectionFinalizer, podGroupProtectionFinalizer } from "../../../src/api/finalizers.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { WorkloadProtectionController } from "../../../src/cluster/workload-protection-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

async function waitUntil(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!await check()) {
    if (Date.now() > deadline) assert.fail("controller did not reach the expected state");
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
  }
}

test("group deletion waits for active pods and composite children", async () => {
  const server = new KubeApiServer({ runtimeConfig: "scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true", host: "127.0.0.1", port: 0, bearerToken: "admin-token",
    genericWorkload: true, compositePodGroup: true });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const api = "/apis/scheduling.k8s.io/v1alpha3/namespaces/default/";
  const post = (path: string, body: unknown) => fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
  const remove = (path: string) => fetch(base + path, { method: "DELETE", headers, body: "{}" });
  const controller = new AbortController();
  const running = new WorkloadProtectionController(server.controllerStore, server.registry,
    (resource, object) => server.updateObjectFromGarbageCollector(resource, object)).run(controller.signal);
  try {
    const root = await post(api + "compositepodgroups", { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup",
      metadata: { name: "root" }, spec: { workloadRef: { workloadName: "w", templateName: "root" }, schedulingPolicy: { basic: {} } } });
    const rootObject = await root.json() as KubernetesObject;
    assert.equal(root.status, 201, JSON.stringify(rootObject));
    assert.ok(rootObject.metadata.finalizers?.includes(compositePodGroupProtectionFinalizer));
    const group = await post(api + "podgroups", { apiVersion: "scheduling.k8s.io/v1alpha3", kind: "PodGroup",
      metadata: { name: "leaf", finalizers: ["example.io/retain"] }, spec: { parentCompositePodGroupName: "root",
        workloadRef: { workloadName: "w", templateName: "leaf" },
        schedulingPolicy: { basic: {} } } });
    const groupObject = await group.json() as KubernetesObject;
    assert.equal(group.status, 201, JSON.stringify(groupObject));
    assert.ok(groupObject.metadata.finalizers?.includes(podGroupProtectionFinalizer));
    assert.ok(groupObject.metadata.finalizers?.includes("example.io/retain"));
    const pod = await post("/api/v1/namespaces/default/pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "worker" },
      spec: { schedulingGroup: { podGroupName: "leaf" }, containers: [{ name: "worker", image: "worker" }] } });
    assert.equal(pod.status, 201, await pod.text());
    assert.equal((await remove(api + "compositepodgroups/root")).status, 200);
    assert.equal((await remove(api + "podgroups/leaf")).status, 200);
    const groups = server.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
    const composites = server.registry.getByPlural("compositepodgroups", "scheduling.k8s.io", "v1alpha3")!;
    const pods = server.registry.getByPlural("pods")!;
    assert.ok((await server.store.get(groups, "default", "leaf"))?.metadata.deletionTimestamp);
    assert.ok((await server.store.get(composites, "default", "root"))?.metadata.deletionTimestamp);
    const current = (await server.store.get(pods, "default", "worker"))!;
    await server.store.update(pods, { ...current, status: { phase: "Succeeded" } }, current.metadata.resourceVersion);
    await waitUntil(async () => {
      const remaining = (await server.store.get(groups, "default", "leaf"))?.metadata.finalizers ?? [];
      return remaining.length === 1 && remaining[0] === "example.io/retain";
    });
    const retained = (await server.store.get(groups, "default", "leaf"))!;
    await server.updateObjectFromGarbageCollector(groups, { ...retained,
      metadata: { ...retained.metadata, finalizers: [] } });
    await waitUntil(async () => await server.store.get(groups, "default", "leaf") === undefined &&
      await server.store.get(composites, "default", "root") === undefined);
  } finally { controller.abort(); await running; await server.close(); await server.store.close?.(); }
});
