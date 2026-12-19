import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { NodeAgent } from "../src/node/node-agent.js";
import type { KubernetesWatchEvent } from "../src/node/kubernetes-api-client.js";

test("a failed Pod cleanup leaves the watch running and is retried during resync", async (t) => {
  t.mock.method(console, "error", () => undefined);
  const controller = new AbortController();
  const pod = (name: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
    spec: { nodeName: "node-1", terminationGracePeriodSeconds: 30 },
  });
  const events: KubernetesWatchEvent[] = [
    { type: "ADDED", object: pod("broken") },
    { type: "DELETED", object: pod("deleted") },
    { type: "ADDED", object: pod("healthy") },
  ];
  const reconciled: string[] = [];
  let stops = 0;
  let logCleanups = 0;
  const pending = new Map<string, unknown>();
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node-1",
    pendingDeletedPods: pending,
    podVersions: new Map(),
    podWork: new Set(),
    resizePreemption: false,
    podResyncIntervalMs: 1,
    api: {
      async *watch() {
        yield* events;
        controller.abort();
      },
      async list() { return { items: [], metadata: { resourceVersion: "1" } }; },
    },
    podRuntime: {
      async refreshResourceHealth() {},
      async reconcile(object: KubernetesObject) {
        reconciled.push(object.metadata.name ?? "");
        if (object.metadata.name === "broken") throw new Error("runtime unavailable");
      },
      async retirePod() {
        stops += 1;
        if (stops === 1) throw new Error("stop deadline exceeded");
      },
      async cleanupOrphanedPodSandboxes() {},
      async pruneResourceAssignments() {},
      async cleanupOrphanedPodVolumes() {},
      async cleanupOrphanedPodLogs() { logCleanups += 1; },
    },
    staticPods: { getPods: () => [] },
    draPlugins: { async reconcileActivePods() {} },
    draPlugins: { async reconcileActivePods() {} },
    async runPeriodic(_signal: AbortSignal, _interval: number, _name: string, action: () => Promise<void>) {
      await action();
    },
  }) as unknown as {
    runPodWatch(signal: AbortSignal): Promise<void>;
    runPodResyncLoop(signal: AbortSignal): Promise<void>;
  };
  await agent.runPodWatch(controller.signal);
  assert.deepEqual(reconciled, ["broken", "healthy"]);
  assert.equal(pending.get("deleted"), 30);
  await agent.runPodResyncLoop(new AbortController().signal);
  assert.equal(stops, 2);
  assert.equal(logCleanups, 2);
  assert.equal(pending.size, 0);
});
