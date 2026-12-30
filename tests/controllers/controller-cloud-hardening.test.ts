import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry } from "../../src/api/resources.js";
import { CloudController, externalCloudTaint } from "../../src/cloud/cloud-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("a cloud load balancer call that does not finish does not hold up new Nodes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, services = registry.getByPlural("services")!;
  let ensuring = false;
  const controller = new CloudController(store, registry, {
    name: "example",
    instances: {
      metadata: async (node) => ({ providerID: "example://" + node.metadata.name }),
      exists: async () => true, shutdown: async () => false,
    },
    loadBalancer: {
      get: async () => false,
      ensure: (_cluster, _service, _nodes, signal) => new Promise((_resolve, reject) => {
        ensuring = true;
        signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
      }),
      delete: async () => {},
    },
  }, { clusterName: "cluster", finalize: async () => {}, deleteNode: async () => {} });
  await store.create(services, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default", uid: "web" },
    spec: { type: "LoadBalancer" } });
  const stop = new AbortController(), running = controller.run(stop.signal);
  try {
    for (let attempt = 0; attempt < 100 && !ensuring; attempt++) await delay(10);
    assert.ok(ensuring);
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "late", uid: "late" },
      spec: { taints: [{ key: externalCloudTaint, value: "true", effect: "NoSchedule" }] } });
    for (let attempt = 0; attempt < 100 && !(await store.get(nodes, undefined, "late"))?.spec?.providerID; attempt++) await delay(10);
    assert.deepEqual((await store.get(nodes, undefined, "late"))?.spec, { providerID: "example://late" });
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});
