import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface SchedulerIndexes {
  podNamesFor(pods: KubernetesObject[]): Map<string, Map<string, number>>;
  updatePodIndexes(pods: KubernetesObject[], previous: KubernetesObject | undefined, next: KubernetesObject): void;
}

function pod(name: string | undefined, namespace?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace } };
}

test("Pod name indexes follow replacements and appends within each snapshot", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry()) as unknown as SchedulerIndexes;
  const first = pod("web"), other = pod("web", "other"), duplicate = pod("web", "default");
  const pods = [first, other, duplicate, pod(undefined)];
  try {
    const index = scheduler.podNamesFor(pods);
    assert.equal(index.get("default")?.get("web"), 0);
    assert.equal(index.get("other")?.get("web"), 1);
    assert.equal(scheduler.podNamesFor(pods), index);
    assert.notEqual(scheduler.podNamesFor([...pods]), index);

    const bound = { ...first, spec: { nodeName: "node" } };
    scheduler.updatePodIndexes(pods, first, bound);
    pods[0] = bound;
    assert.equal(scheduler.podNamesFor(pods), index);

    const added = pod("new", "other");
    scheduler.updatePodIndexes(pods, undefined, added);
    pods.push(added);
    assert.equal(index.get("other")?.get("new"), 4);

    const renamed = pod("renamed", "other");
    scheduler.updatePodIndexes(pods, other, renamed);
    pods[1] = renamed;
    const rebuilt = scheduler.podNamesFor(pods);
    assert.notEqual(rebuilt, index);
    assert.equal(rebuilt.get("other")?.get("web"), undefined);
    assert.equal(rebuilt.get("other")?.get("renamed"), 1);
    assert.equal(rebuilt.get("default")?.get("web"), 0);
  } finally { await store.close(); }
});
