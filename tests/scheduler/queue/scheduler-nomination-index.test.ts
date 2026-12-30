import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface SchedulerIndexes {
  nominatedPodsByNode(pods: KubernetesObject[]): Map<string, KubernetesObject[]>;
  updatePodIndexes(pods: KubernetesObject[], previous: KubernetesObject | undefined, next: KubernetesObject): void;
}

function pod(name: string, node?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
    ...(node === undefined ? {} : { status: { nominatedNodeName: node } }) };
}

test("Pod nomination indexes follow snapshot replacements and appends", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry()) as unknown as SchedulerIndexes;
  const first = pod("first"), second = pod("second", "node-a"), third = pod("third", "node-a");
  const pods = [first, second, third];
  try {
    const index = scheduler.nominatedPodsByNode(pods);
    assert.deepEqual(index.get("node-a"), [second, third]);
    assert.equal(scheduler.nominatedPodsByNode(pods), index);
    assert.notEqual(scheduler.nominatedPodsByNode([...pods]), index);

    const updatedFirst = pod("first");
    scheduler.updatePodIndexes(pods, first, updatedFirst);
    pods[0] = updatedFirst;
    assert.equal(scheduler.nominatedPodsByNode(pods), index);

    const moved = pod("second", "node-b");
    scheduler.updatePodIndexes(pods, second, moved);
    pods[1] = moved;
    const movedIndex = scheduler.nominatedPodsByNode(pods);
    assert.deepEqual(movedIndex.get("node-a"), [third]);
    assert.deepEqual(movedIndex.get("node-b"), [moved]);

    const cleared = pod("third");
    scheduler.updatePodIndexes(pods, third, cleared);
    pods[2] = cleared;
    const added = pod("added", "node-b");
    scheduler.updatePodIndexes(pods, undefined, added);
    pods.push(added);
    const final = scheduler.nominatedPodsByNode(pods);
    assert.equal(final.has("node-a"), false);
    assert.deepEqual(final.get("node-b"), [moved, added]);
  } finally { await store.close(); }
});
