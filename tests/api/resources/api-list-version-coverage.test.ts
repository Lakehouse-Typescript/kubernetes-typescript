import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("filtered Events v1 lists convert the selected objects on the snapshot path", { timeout: 30_000 }, async () => {
  const registry = new ResourceRegistry();
  const events = registry.getByPlural("events", "events.k8s.io", "v1");
  assert.ok(events);
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "event-list-token",
    shutdownGracePeriodMs: 0 });
  try {
    for (const [name, app] of [["event-a", "web"], ["event-b", "web"], ["event-c", "other"]] as const) {
      await store.create(events, {
        apiVersion: "events.k8s.io/v1", kind: "Event",
        metadata: { name, namespace: "default", labels: { app } },
        eventTime: "2026-12-21T06:00:00Z", reportingController: "kubelet", reportingInstance: "worker",
        action: "Started", reason: "Started", regarding: { apiVersion: "v1", kind: "Pod", name: "web", namespace: "default", uid: "pod" },
        note: "Container started", type: "Normal",
      });
    }
    await server.listen();
    assert.ok(server.address);
    const response = await fetch(`http://127.0.0.1:${server.address.port}/apis/events.k8s.io/v1/namespaces/default/events?labelSelector=app%3Dweb`, {
      headers: { authorization: "Bearer event-list-token" },
    });
    assert.equal(response.status, 200, await response.clone().text());
    const list = await response.json() as { items: KubernetesObject[] };
    assert.deepEqual(list.items.map((item) => item.metadata.name), ["event-a", "event-b"]);
  } finally {
    await server.close();
    await store.close();
  }
});

test("cluster-scoped Node continuations resume with an empty namespace cursor", { timeout: 30_000 }, async () => {
  const registry = new ResourceRegistry();
  const nodes = registry.getByPlural("nodes", "", "v1");
  assert.ok(nodes);
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "node-list-token",
    shutdownGracePeriodMs: 0 });
  try {
    for (let index = 0; index < 3; index++) await store.create(nodes, {
      apiVersion: "v1", kind: "Node", metadata: { name: `node-${index}` }, status: { conditions: [] },
    });
    await server.listen();
    assert.ok(server.address);
    const url = `http://127.0.0.1:${server.address.port}/api/v1/nodes`;
    const headers = { authorization: "Bearer node-list-token" };
    const firstResponse = await fetch(`${url}?limit=1`, { headers });
    assert.equal(firstResponse.status, 200, await firstResponse.clone().text());
    const first = await firstResponse.json() as { metadata: { continue: string }; items: KubernetesObject[] };
    assert.deepEqual(first.items.map((item) => item.metadata.name), ["node-0"]);
    assert.ok(first.metadata.continue);
    const nextResponse = await fetch(`${url}?limit=1&continue=${encodeURIComponent(first.metadata.continue)}`, { headers });
    assert.equal(nextResponse.status, 200, await nextResponse.clone().text());
    const next = await nextResponse.json() as { items: KubernetesObject[] };
    assert.deepEqual(next.items.map((item) => item.metadata.name), ["node-1"]);

    const calls: Array<{ namespace: string; name: string } | undefined> = [];
    const internalStore = store as unknown as {
      listPage(resource: unknown, namespace: unknown, options: unknown): Promise<unknown>;
    };
    internalStore.listPage = async (_resource, _namespace, options) => {
      const after = (options as { after?: { namespace: string; name: string } }).after;
      calls.push(after);
      return {
        revision: "3", totalCount: 2,
        items: [{ apiVersion: "v1", kind: "Node", metadata: { name: after === undefined ? "node-a" : "node-b" } }],
        more: after === undefined,
      };
    };
    const synthesized = await fetch(`${url}?limit=1`, { headers });
    assert.equal(synthesized.status, 200, await synthesized.clone().text());
    const synthesizedList = await synthesized.json() as { metadata: { continue: string } };
    assert.ok(synthesizedList.metadata.continue);
    assert.deepEqual(calls, [undefined, { namespace: "", name: "node-a" }]);
  } finally {
    await server.close();
    await store.close();
  }
});
