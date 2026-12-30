import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("scheduling and lease candidate versions share their collections", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const group = "scheduling.k8s.io";
  const alpha = registry.getByPlural("podgroups", group, "v1alpha3")!;
  const legacy = { ...alpha, storageVersion: "v1alpha3" };
  await store.create(legacy, {
    apiVersion: group + "/v1alpha3", kind: "PodGroup", metadata: { name: "old", namespace: "default", uid: "old-uid" },
    spec: { schedulingPolicy: { basic: {} } },
  });
  const server = new KubeApiServer({ runtimeConfig: "scheduling.k8s.io/v1alpha3=true,scheduling.k8s.io/v1beta1=true,coordination.k8s.io/v1alpha2=true,coordination.k8s.io/v1beta1=true", host: "127.0.0.1", port: 0, store, bearerToken: "admin-token", genericWorkload: true });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/apis/";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const cases = [
      { group, alpha: "v1alpha3", beta: "v1beta1", plural: "podgroups", kind: "PodGroup", spec: { schedulingPolicy: { basic: {} } } },
      { group, alpha: "v1alpha3", beta: "v1beta1", plural: "workloads", kind: "Workload", spec: { podGroupTemplates: [{ name: "workers", schedulingPolicy: { basic: {} } }] } },
      { group: "coordination.k8s.io", alpha: "v1alpha2", beta: "v1beta1", plural: "leasecandidates", kind: "LeaseCandidate",
        spec: { leaseName: "leader", binaryVersion: "1.37.0", emulationVersion: "1.37.0", strategy: "OldestEmulationVersion" } },
    ];
    for (const item of cases) {
      const path = (version: string) => item.group + "/" + version + "/namespaces/default/" + item.plural;
      const object: KubernetesObject = {
        apiVersion: item.group + "/" + item.alpha, kind: item.kind,
        metadata: { name: "new", namespace: "default" }, spec: item.spec,
      };
      const created = await fetch(base + path(item.alpha), { method: "POST", headers, body: JSON.stringify(object) });
      assert.equal(created.status, 201, await created.text());
      const read = await fetch(base + path(item.beta) + "/new", { headers });
      const current = await read.json() as KubernetesObject;
      assert.equal(read.status, 200, JSON.stringify(current));
      assert.equal(current.apiVersion, item.group + "/" + item.beta);
      assert.deepEqual(current.spec, item.kind === "PodGroup"
        ? { ...item.spec, priority: 0 } : item.spec);
      const update = await fetch(base + path(item.beta) + "/new", {
        method: "PATCH", headers: { ...headers, "content-type": "application/merge-patch+json" },
        body: JSON.stringify({ metadata: { labels: { changed: "yes" } } }),
      });
      assert.equal(update.status, 200, await update.text());
      const reread = await fetch(base + path(item.alpha) + "/new", { headers });
      const converted = await reread.json() as KubernetesObject;
      assert.equal(converted.apiVersion, object.apiVersion);
      assert.equal(converted.metadata.labels?.changed, "yes");
    }
    assert.equal(await store.get(legacy, "default", "old"), undefined);
    const migrated = await store.get(registry.getByPlural("podgroups", group, "v1beta1")!, "default", "old");
    assert.equal(migrated?.apiVersion, group + "/v1beta1");
  } finally {
    await server.close();
    await server.store.close?.();
  }
});
