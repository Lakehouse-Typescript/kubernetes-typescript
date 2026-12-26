import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { NodeAgent } from "../src/node/node-agent.js";
import { KubernetesApiClient, KubernetesApiError, type KubernetesWatchEvent } from "../src/node/kubernetes-api-client.js";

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

test("Pod watch relists after resource expiry and continues after event errors", async (context) => {
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const controller = new AbortController();
  const versions: Array<string | undefined> = ["rv1", undefined, "rv3"];
  const event: KubernetesWatchEvent = { type: "ADDED", object: {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "pod-uid" },
  } };
  let relists = 0, watches = 0;
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node-1",
    async resyncAssignedPods() { relists++; return versions.shift(); },
    handlePodEvent() { throw new Error("synthetic event failure"); },
    api: {
      async *watch() {
        watches++;
        if (watches === 1) throw new KubernetesApiError(410, "Expired", "resource version expired");
        yield event;
        controller.abort();
      },
    },
  }) as unknown as { runPodWatch(signal: AbortSignal): Promise<void> };

  await agent.runPodWatch(controller.signal);
  assert.equal(relists, 3);
  assert.equal(watches, 2);
  assert.equal(errors.length, 2);
  assert.equal(errors[0]?.[0], "Pod watch failed; reconnecting");
  assert.equal(errors[1]?.[0], "Pod event reconciliation failed; the watch will continue");
});

test("Pod watch reconnects before a split revision and picks up the second assignment", async (context) => {
  const stop = new AbortController();
  const requests: URL[] = [];
  const queued: string[] = [];
  const added = (name: string) => ({
    type: "ADDED", object: { apiVersion: "v1", kind: "Pod", metadata: { name, uid: name, namespace: "ns", resourceVersion: "8" } },
  });
  const bookmark = { type: "BOOKMARK", object: { metadata: { resourceVersion: "8" } } };
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    requests.push(url);
    const events = requests.length === 1 ? [added("a")] : [
      ...(url.searchParams.get("resourceVersion") === "7" ? [added("a"), added("b")] : []), bookmark,
    ];
    return new Response(events.map(event => JSON.stringify(event) + "\n").join(""));
  });
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node-1", api: new KubernetesApiClient("http://localhost", "test-token"),
    async resyncAssignedPods() { return "7"; },
    handlePodEvent(event: KubernetesWatchEvent) {
      if (event.type === "BOOKMARK") stop.abort();
      else queued.push((event.object as KubernetesObject).metadata.name!);
    },
  }) as unknown as { runPodWatch(signal: AbortSignal): Promise<void> };

  await agent.runPodWatch(AbortSignal.any([stop.signal, AbortSignal.timeout(5_000)]));
  assert.deepEqual(requests.map(url => url.searchParams.get("resourceVersion")), ["7", "7"]);
  assert.ok(requests.every(url => url.searchParams.get("fieldSelector") === "spec.nodeName=node-1"));
  assert.deepEqual(queued, ["a", "a", "b"]);
});
