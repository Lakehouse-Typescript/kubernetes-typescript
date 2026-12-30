import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("scheduler binds a Pod when optional APIs are absent from the registry", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry();
  const unavailable = new Set([
    "namespaces", "services", "replicationcontrollers", "replicasets", "statefulsets", "persistentvolumeclaims",
    "persistentvolumes", "storageclasses", "csidrivers", "csinodes", "volumeattachments", "csistoragecapacities",
    "priorityclasses", "poddisruptionbudgets", "podgroups", "compositepodgroups",
  ]);
  const partialRegistry = new Proxy(registry, {
    get(target, property, receiver) {
      if (property === "getByPlural") {
        return (plural: string, group?: string, version?: string) => {
          if (unavailable.has(plural)) return undefined;
          return target.getByPlural(plural, group, version);
        };
      }
      return Reflect.get(target, property, receiver) as unknown;
    },
  });
  const pods = registry.getByPlural("pods", "", "v1");
  const nodes = registry.getByPlural("nodes", "", "v1");
  assert.ok(pods);
  assert.ok(nodes);
  const store = new MemoryObjectStore();
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
    spec: { containers: [{ name: "web", image: "example" }] } };
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node-1" },
    status: { allocatable: { cpu: "2", memory: "4Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
  await store.create(pods, pod);
  const errors: unknown[] = [];
  const controller = new AbortController();
  const running = new DefaultScheduler(store, partialRegistry, { onError: (error) => errors.push(error) }).run(controller.signal);
  try {
    const deadline = Date.now() + 4_000;
    let current: KubernetesObject | undefined;
    while ((current = await store.get(pods, "default", "web"))?.spec?.nodeName === undefined) {
      if (Date.now() > deadline) assert.fail("scheduler did not bind a Pod without optional APIs");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    assert.ok(current);
    assert.equal(current.spec?.nodeName, "node-1");
    assert.deepEqual(errors, []);
  } finally {
    controller.abort();
    await running;
    await store.close();
  }
});
