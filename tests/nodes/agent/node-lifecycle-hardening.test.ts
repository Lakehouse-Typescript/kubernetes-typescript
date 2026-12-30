import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { DRANodePluginManager } from "../../../src/node/dra-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { NodeAgent } from "../../../src/node/node-agent.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { StaticPodManager } from "../../../src/node/static-pod-manager.js";
import { CriV1Client } from "../../../src/runtime/cri-client.js";

interface Internals {
  startContainerWithLifecycle(pod: KubernetesObject, container: object, id: string, ip: string, signal?: AbortSignal): Promise<boolean>;
}

function pod(uid: string, metadata: object = {}, spec: object = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "ns", uid, ...metadata },
    spec: { nodeName: "node", containers: [{ name: "app", livenessProbe: { tcpSocket: { port: 1 } } }], ...spec },
    status: { phase: "Running", startTime: new Date(Date.now() - 60_000).toISOString(),
      containerStatuses: [{ name: "app", started: true, containerID: "cri://1", state: { running: {} } }] } };
}

/** A reconciler whose Pods named "slow" only finish once they are interrupted, unless they are stopping. */
function reconciler(cri: object = {}) {
  const started: string[] = [], interrupted: string[] = [];
  let finishStop = (): void => undefined;
  const stopped = new Promise<void>((resolve) => { finishStop = resolve; });
  const runtime = new PodRuntimeReconciler({} as KubernetesApiClient, cri as CriV1Client, "node", "10.0.0.1",
    {} as CsiNodePluginManager, {} as DRANodePluginManager, join(tmpdir(), "unused"));
  Object.assign(runtime, { async reconcilePod(current: KubernetesObject, signal: AbortSignal) {
    const stopping = current.metadata.deletionTimestamp !== undefined;
    started.push(current.metadata.uid + (stopping ? " stopping" : ""));
    if (current.metadata.uid !== "slow") return;
    await new Promise<void>((resolve) => {
      if (stopping) void stopped.then(resolve);
      signal.addEventListener("abort", () => { interrupted.push(started.at(-1)!); resolve(); }, { once: true });
    });
    signal.throwIfAborted();
  } });
  return { runtime, started, interrupted, finishStop };
}

async function within<T>(milliseconds: number, work: Promise<T>): Promise<T> {
  return Promise.race([work, delay(milliseconds).then(() => { throw new Error("the operation was held up"); })]);
}

test("a slow Pod does not hold up the probes of other Pods", async () => {
  const { runtime, started } = reconciler();
  void runtime.reconcile(pod("slow"));
  await runtime.reconcile(pod("fast"));
  started.length = 0;
  await within(500, runtime.probeDue());
  await within(500, runtime.probeDue());
  await delay(10);
  assert.deepEqual(started, ["fast", "fast"]);
});

test("deleting a Pod interrupts its running work once and then lets it stop", async () => {
  const { runtime, started, interrupted, finishStop } = reconciler();
  void runtime.reconcile(pod("slow"));
  const deleted = pod("slow", { deletionTimestamp: new Date().toISOString() });
  await within(1_000, runtime.reconcile(deleted));
  await delay(10);
  const queued = runtime.reconcile(deleted);
  await delay(10);
  assert.deepEqual(started, ["slow", "slow stopping"]);
  finishStop();
  await within(1_000, queued);
  assert.deepEqual(interrupted, ["slow"]);
});

test("a Pod past its active deadline does not wait for its own running work", async () => {
  const { runtime, interrupted } = reconciler();
  const current = pod("slow", {}, { activeDeadlineSeconds: 3_600 });
  void runtime.reconcile(current);
  runtime.enforceActiveDeadlines();
  assert.deepEqual(interrupted, []);
  (current.spec as { activeDeadlineSeconds: number }).activeDeadlineSeconds = 1;
  runtime.enforceActiveDeadlines();
  assert.deepEqual(interrupted, ["slow"]);
});

test("interrupted lifecycle hooks do not stop the container before its hook has run", async () => {
  const calls: string[] = [];
  const { runtime } = reconciler({
    async startContainer() {}, async execSync(_request: object, options: { signal: AbortSignal }) {
      await new Promise((_resolve, reject) => { options.signal.addEventListener("abort", () => reject(new Error("canceled")), { once: true }); });
    },
    async stopContainer() { calls.push("stop"); },
  });
  Object.assign(runtime, { recordContainerEvent() {}, recordPodWarningEvent() { calls.push("event"); } });
  const controller = new AbortController();
  const hook = { exec: { command: ["never", "returns"] } };
  const start = (runtime as unknown as Internals).startContainerWithLifecycle(
    pod("app"), { name: "app", lifecycle: { postStart: hook, preStop: hook } }, "id", "10.0.0.2", controller.signal);
  await delay(5);
  controller.abort();
  await assert.rejects(within(500, start), { name: "AbortError" });
  assert.deepEqual(calls, []);
});

test("resync starts new Pods while a deleted Pod is still stopping", async () => {
  const queued: string[] = [], work = new Set<Promise<void>>();
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", podVersions: new Map(), pendingDeletedPods: new Map([["deleted", 3_600]]), podWork: work,
    staticPods: { getPods: () => [] }, draPlugins: { async reconcileActivePods() {} },
    api: { async list() { return { metadata: { resourceVersion: "7" }, items: [pod("new")] }; } },
    podRuntime: {
      async refreshResourceHealth() {}, retirePod: () => new Promise<void>(() => undefined), async cleanupOrphanedPodSandboxes(active: Set<string>) {
        assert.ok(active.has("deleted"));
      },
      async pruneResourceAssignments() {}, async cleanupOrphanedPodVolumes() {}, async cleanupOrphanedPodLogs() {},
    },
    queueAssignedPod(value: KubernetesObject) { queued.push(value.metadata.uid!); },
  }) as unknown as { resyncAssignedPods(signal: AbortSignal): Promise<string> };
  assert.equal(await within(500, agent.resyncAssignedPods(new AbortController().signal)), "7");
  assert.deepEqual(queued, ["new"]);
  assert.equal(work.size, 1);
});

test("one broken static Pod source does not affect the others", async (context) => {
  const errors = context.mock.method(console, "error", () => undefined);
  const directory = await mkdtemp(join(tmpdir(), "static-pods-"));
  context.after(() => rm(directory, { recursive: true, force: true }));
  const manifest = (name: string) => JSON.stringify({ apiVersion: "v1", kind: "Pod", metadata: { name },
    spec: { containers: [{ name: "app", image: "example/app" }] } });
  const reconciled: string[] = [], terminated: string[] = [];
  const api = { async list() { throw new KubernetesApiError(503, "ServiceUnavailable", "the API server is itself a static Pod"); } };
  const runtime = {
    async reconcile(current: KubernetesObject) { reconciled.push(current.metadata.name!); },
    async stopPod(uid: string) { terminated.push(uid); },
  };
  const manager = new StaticPodManager(api as unknown as KubernetesApiClient, runtime as unknown as PodRuntimeReconciler,
    { nodeName: "node", manifestPath: directory, manifestUrl: "http://127.0.0.1:1/pods" });
  const names = () => manager.getPods().map((current) => current.metadata.name).sort();
  const signal = new AbortController().signal;
  await writeFile(join(directory, "a-notes.txt"), "not: a Pod\n");
  await writeFile(join(directory, "etcd.yaml"), manifest("etcd"));
  await writeFile(join(directory, "web.yaml"), manifest("web"));
  await manager.sync(signal);
  assert.deepEqual(reconciled, ["etcd-node", "web-node"]);

  await writeFile(join(directory, "web.yaml"), "kind: [unfinished");
  await rm(join(directory, "etcd.yaml"));
  await manager.sync(signal);
  assert.deepEqual(names(), ["web-node"]);
  assert.equal(terminated.length, 1);
  await rm(join(directory, "web.yaml"));
  await manager.sync(signal);
  assert.deepEqual(names(), []);
  assert.ok(errors.mock.callCount() >= 3);
});

test("the node agent survives a container runtime restart", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const socket = join(tmpdir(), `missing-${process.pid}.sock`);
  const cri = new CriV1Client({ runtimeEndpoint: `unix://${socket}`, requestTimeoutMs: 500 });
  context.after(() => cri.close());
  const stop = new AbortController();
  let checks = 0;
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    nodeName: "node", storageCheckIntervalMs: 5, staticPods: { getPods: () => [] }, async resourcePressure() { return {}; },
    api: { async list() { return { items: [] }; } },
    podRuntime: { async enforceLocalStorageLimits() {
      if (++checks === 3) stop.abort();
      else await cri.listContainerStats({});
    } },
  }) as unknown as { runStorageLimitLoop(signal: AbortSignal): Promise<void> };
  await within(5_000, agent.runStorageLimitLoop(stop.signal));
  assert.equal(checks, 3);
});

test("a permanent failure stops the whole node agent, including its Lease", async () => {
  let leaseSignal: AbortSignal | undefined;
  const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
    podWork: new Set(), podRuntime: { configureVolumesInUse() {}, async initializeUserNamespaces() {
      leaseSignal = (agent as unknown as { runSignal: AbortSignal }).runSignal;
      throw new Error("permanent");
    } },
  }) as unknown as NodeAgent;
  await assert.rejects(agent.run(new AbortController().signal), /permanent/);
  assert.equal(leaseSignal?.aborted, true);
});

test("a dynamic resource driver that hangs only holds up Pods with claims", async () => {
  const manager = new DRANodePluginManager({
    get: () => new Promise(() => undefined),
  } as unknown as KubernetesApiClient, join(tmpdir(), "unused"), join(tmpdir(), "unused.json"));
  const claimed = pod("claimed", {}, { resourceClaims: [{ name: "gpu", resourceClaimName: "gpu" }] });
  let prepared = false;
  void manager.preparePod(claimed).then(() => { prepared = true; });
  await within(500, manager.preparePod(pod("plain")));
  await within(500, manager.unpreparePod("plain"));
  await within(500, manager.reconcileActivePods(new Set(["plain", "claimed"])));
  // The Pod that waits for the driver must still be cleaned up after its preparation, not before.
  await assert.rejects(within(50, manager.unpreparePod("claimed")), /held up/);
  assert.equal(prepared, false);
});

/** A runtime with one container that only stops when its grace period is over. */
function stoppingRuntime() {
  const timeouts: number[] = [];
  const nothing = async () => undefined;
  const runtime = new PodRuntimeReconciler({
    async delete() { return {}; }, async get() { throw new KubernetesApiError(404, "NotFound", "gone"); },
  } as unknown as KubernetesApiClient, {
    async listPodSandboxes() { return { items: [{ id: "sandbox" }] }; }, async podSandboxStatus() { return {}; },
    async listContainers() { return { containers: [{ id: "container", state: "CONTAINER_RUNNING", labels: {}, metadata: { name: "app" } }] }; },
    stopContainer: ({ timeout }: { timeout: number }, options?: { signal?: AbortSignal }) => new Promise<void>((resolve, reject) => {
      timeouts.push(timeout);
      if (timeout <= 2) resolve();
      options?.signal?.addEventListener("abort", () => reject(new Error("canceled")), { once: true });
    }),
    removeContainer: nothing, stopPodSandbox: nothing, removePodSandbox: nothing,
  } as unknown as CriV1Client, "node", "10.0.0.1", {} as CsiNodePluginManager,
  { unpreparePod: nothing } as unknown as DRANodePluginManager, join(tmpdir(), "unused"));
  Object.assign(runtime, { volumeManager: { cleanupPod: nothing }, writeStatus: nothing, async stoppedContainerStatuses() { return []; } });
  return { runtime, timeouts };
}

function deletedPod(gracePeriodSeconds: number): KubernetesObject {
  return pod("app", { deletionGracePeriodSeconds: gracePeriodSeconds,
    deletionTimestamp: new Date(Date.now() + gracePeriodSeconds * 1_000).toISOString() }, { terminationGracePeriodSeconds: 3_600 });
}

test("a shorter grace period cuts a running termination short", async () => {
  const { runtime, timeouts } = stoppingRuntime();
  void runtime.reconcile(deletedPod(3_600)).catch(() => undefined);
  await delay(20);
  void runtime.reconcile(deletedPod(3_600)).catch(() => undefined);
  await delay(20);
  assert.deepEqual(timeouts, [3_600]);
  await within(1_000, runtime.reconcile(deletedPod(1)));
  await delay(20);
  assert.deepEqual(timeouts, [3_600, 2]);
});

test("a forced deletion does not wait for the original grace period", async () => {
  for (const running of [true, false]) {
    const { runtime, timeouts } = stoppingRuntime();
    if (running) void runtime.reconcile(deletedPod(3_600)).catch(() => undefined);
    await delay(20);
    let retired: Promise<void> | undefined;
    const agent = Object.assign(Object.create(NodeAgent.prototype) as object, {
      pendingDeletedPods: new Map(), podVersions: new Map(), podWork: new Set(),
      podRuntime: { retirePod: (uid: string, grace: unknown, signal: AbortSignal) => retired =
        runtime.retirePod(uid, grace, signal) },
    }) as unknown as { handlePodEvent(event: object, signal: AbortSignal): void };
    agent.handlePodEvent({ type: "DELETED", object: deletedPod(0) }, new AbortController().signal);
    await within(1_000, Promise.resolve(retired));
    assert.deepEqual(timeouts, running ? [3_600, 2] : [2]);
  }
});
