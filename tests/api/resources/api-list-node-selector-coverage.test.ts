import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("Pod node field selectors keep a snapshot and cursor on the selected node", { timeout: 30_000 }, async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods", "", "v1");
  assert.ok(pods);
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "pod-list-token",
    shutdownGracePeriodMs: 0 });
  try {
    for (let index = 0; index < 4; index++) await store.create(pods, {
      apiVersion: "v1", kind: "Pod",
      metadata: { name: `pod-${index}`, namespace: "default", labels: { app: "demo" } },
      spec: { nodeName: index === 3 ? "other" : "worker", containers: [{ name: "app", image: "example" }] },
      status: { phase: "Running" },
    });
    await server.listen();
    assert.ok(server.address);
    const url = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/pods`;
    const headers = { authorization: "Bearer pod-list-token" };
    const query = "fieldSelector=spec.nodeName%3Dworker";
    const firstResponse = await fetch(`${url}?limit=1&${query}`, { headers });
    assert.equal(firstResponse.status, 200, await firstResponse.clone().text());
    const first = await firstResponse.json() as { metadata: { continue: string }; items: KubernetesObject[] };
    assert.deepEqual(first.items.map((item) => item.metadata.name), ["pod-0"]);
    assert.ok(first.metadata.continue);

    const nextResponse = await fetch(`${url}?limit=0&${query}&continue=${encodeURIComponent(first.metadata.continue)}`, { headers });
    assert.equal(nextResponse.status, 200, await nextResponse.clone().text());
    const next = await nextResponse.json() as { metadata: { continue: string }; items: KubernetesObject[] };
    assert.deepEqual(next.items.map((item) => item.metadata.name), ["pod-1", "pod-2"]);
    assert.equal(next.metadata.continue, "");
  } finally {
    await server.close();
    await store.close();
  }
});
