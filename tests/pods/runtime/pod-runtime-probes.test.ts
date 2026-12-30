import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as settle } from "node:timers/promises";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

type Status = Record<string, unknown> & { ready?: boolean; started?: boolean; state?: { waiting?: { reason: string }; running?: object } };
type Outcome = { state: string; status: Status; restartRequested?: boolean };
type Probe = { type: string; signal: AbortSignal };
type Internals = {
  applyProbes(pod: KubernetesObject, container: object, outcome: object, previous: object | undefined, ip: string,
    init: boolean, signal?: AbortSignal): Promise<Outcome>;
  clearPodProbeStates(uid: string): void;
  probeDue(signal?: AbortSignal): Promise<void>;
};

/** A Pod with one container, whose reconciliation only applies the probes and records the status. */
function fixture(probes: Record<string, object>, answer: (probe: Probe) => boolean | undefined | Promise<boolean | undefined>) {
  let now = Date.parse("2026-01-01T00:00:00Z");
  const calls: string[] = [], stops: unknown[][] = [], outcomes: Outcome[] = [];
  const container = { name: "web", image: "example/web", ...Object.fromEntries(Object.entries(probes)
    .map(([type, probe]) => [`${type}Probe`, { type, periodSeconds: 1, ...probe }])) };
  const running = { state: "running", runtimeId: "runtime-id", status: { name: "web", containerID: "containerd://runtime-id",
    restartCount: 2, state: { running: { startedAt: new Date(now).toISOString() } } } };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { nodeName: "node", containers: [container] } };
  const status = (): Status => (pod.status?.containerStatuses as Status[] | undefined)?.[0] ?? {};
  const probeStates = new Map<string, object>(), reconciliations = new Map<string, Promise<void>>();
  let stop = async (): Promise<void> => {};
  const reconcile = async (_pod?: KubernetesObject, signal?: AbortSignal): Promise<void> => {
    const outcome = await runtime.applyProbes(pod, container, running, status(), "10.0.0.1", false, signal);
    outcomes.push(outcome);
    pod.status = { containerStatuses: [outcome.status] };
  };
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    probeStates, reconciliations, retryStates: new Map(), activePods: new Map([["uid", pod]]),
    imagePullCoordinator: { duePods: () => new Set() },
    cri: { async listContainers() { return { containers: [{ id: "runtime-id", state: "CONTAINER_RUNNING" }] }; } },
    probeRunner: { async run({ action, signal }: { action: { type: string }; signal: AbortSignal }) {
      calls.push(action.type);
      return answer({ type: action.type, signal });
    } },
    async stopContainerWithPreStop(...args: unknown[]) { stops.push(args); await stop(); },
    reconcile,
  }) as unknown as Internals;
  const tick = async (milliseconds = 1_000): Promise<void> => {
    now += milliseconds;
    await runtime.probeDue();
    for (let turn = 0; turn < 5; turn += 1) await settle();
  };
  // The Pod's watch event reconciles it for the first time.
  const start = async (): Promise<void> => { await reconcile(); for (let turn = 0; turn < 5; turn += 1) await settle(); };
  return { runtime, pod, calls, stops, outcomes, probeStates, reconciliations, status, reconcile, start, tick,
    clock: () => now, failStop: (error?: Error) => { stop = async () => { if (error !== undefined) throw error; }; } };
}

test("startup, readiness and liveness probes respect their thresholds and periods", async (context) => {
  const answers: Record<string, boolean[]> = { startup: [false, true], readiness: [false, true, true, true], liveness: [true, true, false, false] };
  const f = fixture({ startup: { failureThreshold: 2 }, readiness: { successThreshold: 2 },
    liveness: { failureThreshold: 2, terminationGracePeriodSeconds: 7 } }, ({ type }) => answers[type]!.shift());
  context.mock.method(Date, "now", f.clock);
  await f.start();
  assert.deepEqual(f.calls, ["startup"]);
  assert.equal(f.status().started, false);
  await f.tick(500);
  assert.deepEqual(f.calls, ["startup"], "the period has not passed");
  await f.tick(500);
  // The success starts the container, and only then the other two probes begin.
  assert.equal(f.status().started, true);
  assert.equal(f.status().ready, false);
  assert.deepEqual(f.calls, ["startup", "startup", "readiness", "liveness"]);
  await f.tick();
  assert.equal(f.status().ready, false, "one success of two");
  const reconciled = f.outcomes.length;
  await f.tick();
  assert.equal(f.status().ready, true);
  assert.equal(f.outcomes.length, reconciled + 1);
  assert.equal(f.stops.length, 0, "one failure of two");
  await f.tick();
  assert.equal(f.outcomes.at(-1)?.restartRequested, true);
  assert.equal(f.status().state?.waiting?.reason, "LivenessProbeFailed");
  assert.equal(f.stops.length, 1);
  assert.equal(f.stops[0]?.[4], 7);
  assert.equal(f.probeStates.size, 0);
  assert.equal(f.calls.filter((type) => type === "startup").length, 2);
});

test("a hanging readiness probe does not delay the liveness probe", async (context) => {
  const hanging: AbortSignal[] = [];
  const f = fixture({ readiness: { timeoutSeconds: 60 }, liveness: { failureThreshold: 3 } }, ({ type, signal }) => {
    if (type === "liveness") return false;
    hanging.push(signal);
    return new Promise(() => {});
  });
  context.mock.method(Date, "now", f.clock);
  await f.start();
  await f.tick();
  assert.equal(f.stops.length, 0);
  await f.tick();
  assert.deepEqual(f.calls, ["readiness", "liveness", "liveness", "liveness"]);
  assert.equal(f.stops.length, 1);
  assert.equal(f.status().state?.waiting?.reason, "LivenessProbeFailed");
  assert.deepEqual(hanging.map((signal) => signal.aborted), [true], "the probe of the stopped container ends");
});

test("probes go on while the Pod is being reconciled, and steady results do not reconcile it", async (context) => {
  const f = fixture({ readiness: {}, liveness: {} }, () => true);
  context.mock.method(Date, "now", f.clock);
  await f.start();
  assert.equal(f.status().ready, true);
  const reconciled = f.outcomes.length;
  f.reconciliations.set("default/web/uid", new Promise(() => {}));
  for (let period = 0; period < 5; period += 1) await f.tick();
  assert.equal(f.calls.length, 12);
  assert.equal(f.outcomes.length, reconciled);
  f.pod.metadata.deletionTimestamp = new Date(f.clock()).toISOString();
  await f.tick();
  assert.equal(f.calls.length, 12, "a Pod that is being deleted is left alone");
});

test("a container that could not be stopped keeps its failed probe", async (context) => {
  const f = fixture({ liveness: { failureThreshold: 1 } }, () => false);
  context.mock.method(Date, "now", f.clock);
  const errors = context.mock.method(console, "error", () => {});
  f.failStop(new Error("runtime unavailable"));
  await f.start();
  assert.equal(f.stops.length, 1);
  await f.tick();
  assert.equal(f.stops.length, 2);
  assert.ok(errors.mock.callCount() > 0);
  f.failStop();
  await f.tick();
  assert.deepEqual(f.calls, ["liveness"], "it is on hold until a new container runs");
  assert.equal(f.status().state?.waiting?.reason, "LivenessProbeFailed");
});

test("an aborted probe leaves the running container unchanged", async (context) => {
  const controller = new AbortController();
  const f = fixture({ startup: { failureThreshold: 1 } }, () => { controller.abort(); return false; });
  context.mock.method(Date, "now", f.clock);
  await f.reconcile(undefined, controller.signal);
  await settle();
  assert.equal(f.outcomes.length, 1);
  assert.equal(f.status().started, false);
  assert.deepEqual(f.stops, []);
});

test("probe state belongs to one container of one Pod", async (context) => {
  const f = fixture({ startup: { failureThreshold: 1 } }, () => false);
  context.mock.method(Date, "now", f.clock);
  await f.start();
  assert.equal(f.status().state?.waiting?.reason, "StartupProbeFailed");
  assert.equal(f.outcomes.at(-1)?.restartRequested, true);
  assert.equal(f.stops[0]?.[2], "runtime-id");
  const stop = new AbortController(), other = new AbortController();
  f.probeStates.set("uid/web/startup", { stop });
  f.probeStates.set("other/web/startup", { stop: other });
  f.runtime.clearPodProbeStates("uid");
  assert.deepEqual([...f.probeStates.keys()], ["other/web/startup"]);
  assert.deepEqual([stop.signal.aborted, other.signal.aborted], [true, false]);
});

test("a container that stopped by itself is noticed without probes", async (context) => {
  const pod = (name: string, state: object): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name },
    spec: { containers: [{ name: "app" }] }, status: { phase: "Running", containerStatuses: [{ name: "app", containerID: `cri://${name}`, state }] } });
  const pods = [pod("up", { running: {} }), pod("gone", { running: {} }), pod("exited", { running: {} }), pod("waiting", { waiting: {} }), pod("busy", { running: {} })];
  const reconciled: string[] = [];
  let failure: Error | undefined, lists = 0;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    activePods: new Map(pods.map((item) => [item.metadata.uid, item])), probeStates: new Map(), retryStates: new Map(),
    reconciliations: new Map([["ns/busy/busy", new Promise(() => {})]]), imagePullCoordinator: { duePods: () => new Set() },
    cri: { async listContainers() {
      lists += 1;
      if (failure !== undefined) throw failure;
      return { containers: [{ id: "up", state: "CONTAINER_RUNNING" }, { id: "exited", state: "CONTAINER_EXITED" }] };
    } },
    async reconcile(item: KubernetesObject) { reconciled.push(String(item.metadata.name)); },
  }) as unknown as PodRuntimeReconciler;
  const errors = context.mock.method(console, "error", () => {});
  const tick = async (): Promise<void> => { await runtime.probeDue(); await settle(); };
  await tick();
  assert.deepEqual(reconciled.sort(), ["exited", "gone"]);
  failure = new Error("runtime is restarting");
  for (let turn = 0; turn < 3; turn += 1) await tick();
  assert.equal(errors.mock.callCount(), 1);
  assert.equal(reconciled.length, 2);
  failure = undefined;
  await tick();
  assert.equal(reconciled.length, 4);
  assert.equal(lists, 5);
});
