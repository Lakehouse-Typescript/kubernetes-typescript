import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { NodeAgent } from "../../../src/node/node-agent.js";
import { KubernetesApiClient, KubernetesApiError, type KubernetesWatchEvent } from "../../../src/node/kubernetes-api-client.js";

test("Pod watch recovers the rest of a split transaction without relisting", { timeout: 10_000 }, async (context) => {
  const controller = new AbortController();
  const versions: string[] = [];
  const line = (name: string, resourceVersion: string) => JSON.stringify({
    type: "ADDED", object: { apiVersion: "v1", kind: "Pod", metadata: { name, uid: name, resourceVersion } },
  }) + "\n";
  const first = line("a", "2"), second = line("b", "2"), last = line("c", "3");
  context.mock.method(globalThis, "fetch", async (url: URL) => {
    assert.equal(url.searchParams.get("fieldSelector"), "spec.nodeName=node-1");
    const version = url.searchParams.get("resourceVersion")!;
    versions.push(version);
    if (versions.length === 1) return new Response(first);
    return new Response((version === "1" ? first + second : "") + last);
  });
  let lists = 0;
  const seen: string[] = [];
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node-1", api: new KubernetesApiClient("http://localhost", "test-token"),
    async resyncAssignedPods() { lists++; return "1"; },
    handlePodEvent({ object }: { object: KubernetesObject }) {
      seen.push(object.metadata.name!);
      if (object.metadata.name === "c") controller.abort();
    },
  }) as unknown as { runPodWatch(signal: AbortSignal): Promise<void> };
  await agent.runPodWatch(controller.signal);
  assert.deepEqual(seen, ["a", "a", "b", "c"]);
  assert.deepEqual(versions, ["1", "1"]);
  assert.equal(lists, 1);
});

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
