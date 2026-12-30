import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { requestPodDeletion } from "../../../src/cluster/pod-deletion.js";

test("nameless Pods are treated as already deleted without calling the handler", async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("pods")!;
  const store = new MemoryObjectStore();
  let called = false;
  try {
    const result = await requestPodDeletion(store, async () => { called = true; }, resource, {
      apiVersion: "v1", kind: "Pod", metadata: {},
    });
    assert.deepEqual(result, { handled: true, deleted: true });
    assert.equal(called, false);
  } finally {
    await store.close();
  }
});

test("cluster-scoped Pod deletion checks identity without a namespace", async () => {
  const registry = new ResourceRegistry();
  const podResource = registry.getByPlural("pods")!;
  const resource = { ...podResource, namespaced: false };
  const store = new MemoryObjectStore();
  let calls = 0;
  try {
    const pod = { apiVersion: "v1", kind: "Pod", metadata: { name: "worker", uid: "worker-uid" } };
    await store.create(resource, pod);
    const result = await requestPodDeletion(store, async () => { calls += 1; }, resource, pod);
    assert.equal(calls, 1);
    assert.equal(result.handled, true);
    assert.equal(result.deleted, false);
    assert.equal(result.current?.metadata.uid, "worker-uid");
  } finally {
    await store.close();
  }
});
