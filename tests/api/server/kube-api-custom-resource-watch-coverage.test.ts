import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("custom-resource watches convert selected added and modified objects", async () => {
  const registry = new ResourceRegistry();
  const [widgets] = registry.registerCustomResourceDefinition({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: {
        type: "object", properties: { spec: { type: "object", properties: { value: { type: "string" } } } },
      } } }] },
  });
  assert.ok(widgets);
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}`;
  const headers = { authorization: "Bearer test-token", "content-type": "application/json" };
  const abortWatch = new AbortController();
  const collection = "/apis/example.com/v1/namespaces/default/widgets";
  try {
    const response = await fetch(base + collection + "?watch=true&labelSelector=app%3Dweb", { headers, signal: abortWatch.signal });
    assert.equal(response.status, 200);
    const reader = response.body!.getReader();
    const decoder = new TextDecoder();
    let buffered = "";
    const nextEvent = async (): Promise<{ type: string; object: KubernetesObject }> => {
      while (true) {
        const boundary = buffered.indexOf("\n");
        if (boundary >= 0) {
          const line = buffered.slice(0, boundary);
          buffered = buffered.slice(boundary + 1);
          if (line !== "") return JSON.parse(line) as { type: string; object: KubernetesObject };
        }
        const chunk = await reader.read();
        if (chunk.done) throw new Error("custom-resource watch ended before the expected event");
        buffered += decoder.decode(chunk.value, { stream: true });
      }
    };

    const created = await store.create(widgets, {
      apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "web", namespace: "default", labels: { app: "web" } },
      spec: { value: "first" },
    });
    const added = await nextEvent();
    assert.equal(added.type, "ADDED");
    assert.equal(added.object.spec?.value, "first");

    await store.update(widgets, { ...created, spec: { value: "second" } }, created.metadata.resourceVersion);
    const modified = await nextEvent();
    assert.equal(modified.type, "MODIFIED");
    assert.equal(modified.object.spec?.value, "second");
    abortWatch.abort();
  } finally {
    abortWatch.abort();
    await server.close();
    await store.close();
  }
});
