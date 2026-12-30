import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

type Value = Record<string, unknown>;
type Outcome = { state: string; status: Value; exitCode?: number; restartAllRequested?: boolean; restartRequested?: boolean };
type Runtime = {
  ensureContainer(pod: KubernetesObject, spec: Value, sandbox: string, config: Value, podName: string,
    namespace: string, uid: string, init: boolean, volumes: Value, status: Value | undefined, ip: string,
    signal?: AbortSignal, ephemeral?: boolean): Promise<Outcome>;
};

function fixture(state: string | undefined, type: string, exitCode = 1) {
  const calls: string[] = [];
  const retryStates = new Map<string, { retryAt: number; delayMs: number }>();
  let omitContainers = false;
  const containers = state === undefined ? [] : [{ id: "current", state, created_at: "2", metadata: { name: "app", attempt: 2 },
    labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.type": type } }];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    retryStates,
    cri: {
      async listContainers() { return omitContainers ? {} : { containers }; },
      async removeContainer(request: { container_id: string }) { calls.push("remove:" + request.container_id); },
    },
    async readContainerOutcome(id: string) {
      calls.push("read:" + id);
      return state === "CONTAINER_EXITED"
        ? { state: "terminated", exitCode, status: { ready: true, state: { terminated: { exitCode } } } }
        : { state: "running", status: { ready: true, state: { running: {} } } };
    },
    recordPodWarningEvent() {},
    async startContainerWithLifecycle() { calls.push("start-existing"); return false; },
    async createAndStartContainer(...args: unknown[]) {
      calls.push("create:" + args[10] + ":" + args[11] + ":" + args[15]);
      return { state: "running", status: { ready: true, state: { running: {} } } };
    },
  }) as unknown as Runtime;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "uid" },
    spec: { restartPolicy: "Always" } };
  const ensure = (options: { spec?: Value; policy?: string | null; init?: boolean; ephemeral?: boolean; status?: Value } = {}) => {
    pod.spec = options.policy === undefined ? {} : { restartPolicy: options.policy };
    return runtime.ensureContainer(pod, { name: "app", image: "app:v1", ...options.spec }, "sandbox", {}, "web", "ns", "uid",
      options.init ?? false, {}, options.status, "10.0.0.1", undefined, options.ephemeral ?? false);
  };
  return { calls, containers, retryStates, ensure, omitContainers: () => { omitContainers = true; } };
}

test("container restart policies honor exit codes and preserve termination details", async () => {
  for (const entry of [
    { policy: "Never", code: 1, restart: false },
    { policy: "OnFailure", code: 0, restart: false },
    { policy: "OnFailure", code: 1, restart: true },
    { policy: "Always", code: 0, restart: true },
  ]) {
    const f = fixture("CONTAINER_EXITED", "container", entry.code);
    const first = await f.ensure({ policy: entry.policy });
    assert.equal(first.state, entry.restart ? "running" : "terminated");
    if (!entry.restart) {
      assert.equal(f.retryStates.size, 0);
      continue;
    }
    assert.deepEqual(first.status.lastState, { terminated: { exitCode: entry.code } });
    assert.deepEqual(f.calls.slice(-2), ["remove:current", "create:3:false:false"]);
    const second = await f.ensure({ policy: entry.policy });
    assert.equal(second.state, "waiting");
    assert.deepEqual(second.status.lastState, { terminated: { exitCode: entry.code } });
  }
});

test("container restart rules select restart-all and fall back to the container policy", async () => {
  const rules = [{ action: "RestartAllContainers", exitCodes: { operator: "In", values: [42] } },
    { action: "Restart", exitCodes: { operator: "NotIn", values: [0, 42] } }];
  for (const [code, expected] of [[42, "all"], [7, "one"], [0, "none"]] as const) {
    const f = fixture("CONTAINER_EXITED", "container", code);
    const options = { policy: "Never", spec: { restartPolicy: "OnFailure", restartPolicyRules: rules } };
    const result = await f.ensure(options);
    if (expected === "none") {
      assert.equal(result.state, "terminated");
      continue;
    }
    assert.equal(result.restartAllRequested, expected === "all" ? true : undefined);
    assert.equal(f.calls.includes("remove:current"), expected === "one");
    // Like upstream, a rule that restarts the container backs off, and one that restarts the whole Pod never does.
    const again = await f.ensure(options);
    assert.equal(again.restartAllRequested, expected === "all" ? true : undefined);
    assert.equal(again.state, expected === "all" ? "terminated" : "waiting");
  }
});

test("completed init and ephemeral containers do not restart", async () => {
  const init = fixture("CONTAINER_EXITED", "init", 0);
  assert.equal((await init.ensure({ init: true })).state, "terminated");
  const sidecar = fixture("CONTAINER_EXITED", "init", 0);
  assert.equal((await sidecar.ensure({ init: true, spec: { restartPolicy: "Always" } })).state, "running");
  const startedSidecar = fixture("CONTAINER_EXITED", "init", 1);
  const crashed = { init: true, spec: { restartPolicy: "Always" }, status: { started: true } };
  await startedSidecar.ensure(crashed);
  const started = await startedSidecar.ensure(crashed);
  assert.equal(started.state, "waiting");
  assert.equal(started.status.started, true);
  const ephemeral = fixture("CONTAINER_EXITED", "ephemeral", 1);
  const result = await ephemeral.ensure({ ephemeral: true });
  assert.equal(result.state, "terminated");
  assert.equal(result.status.ready, false);
  assert.equal(ephemeral.retryStates.size, 0);
  assert.deepEqual(ephemeral.calls, ["read:current"]);
});

test("ephemeral status prevents recreation after runtime cleanup", async () => {
  const f = fixture(undefined, "ephemeral");
  const status = { containerID: "runtime://old", ready: true, state: { terminated: { exitCode: 0 } } };
  const result = await f.ensure({ ephemeral: true, status });
  assert.equal(result.state, "terminated");
  assert.equal(result.exitCode, 0);
  assert.equal(result.status.ready, false);
  assert.deepEqual(f.calls, []);
});

test("container recovery ignores older and unrelated runtime entries", async () => {
  const f = fixture("CONTAINER_RUNNING", "container");
  f.containers.push(
    { id: "older", state: "CONTAINER_EXITED", created_at: "1", metadata: { name: "app", attempt: 1 },
      labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.type": "container" } },
    { id: "other", state: "CONTAINER_RUNNING", created_at: "3", metadata: { name: "app", attempt: 9 },
      labels: { "io.kubernetes.pod.uid": "other", "io.kubernetes.container.type": "container" } },
  );
  const result = await f.ensure({ status: { restartCount: 4, lastState: { terminated: { exitCode: 1 } } } });
  assert.equal(result.state, "running");
  assert.deepEqual(result.status.lastState, { terminated: { exitCode: 1 } });
  assert.deepEqual(f.calls, ["read:current"]);
  const created = fixture("CONTAINER_CREATED", "container");
  const started = await created.ensure();
  assert.equal(started.restartRequested, true);
  assert.deepEqual(created.calls, ["start-existing", "read:current"]);
});

test("container recovery preserves CRI order when creation timestamps tie", async () => {
  const f = fixture("CONTAINER_RUNNING", "container");
  f.containers[0]!.created_at = "2";
  f.containers.push({ id: "second", state: "CONTAINER_RUNNING", created_at: "2", metadata: { name: "app", attempt: 2 },
    labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.type": "container" } });

  const result = await f.ensure();

  assert.equal(result.state, "running");
  assert.deepEqual(f.calls, ["read:current"]);
});

test("container recovery treats empty CRI creation timestamps as zero", async () => {
  const f = fixture("CONTAINER_RUNNING", "container");
  f.containers[0]!.created_at = "";
  f.containers.push({ id: "second", state: "CONTAINER_RUNNING", created_at: "", metadata: { name: "app", attempt: 2 },
    labels: { "io.kubernetes.pod.uid": "uid", "io.kubernetes.container.type": "container" } });

  const result = await f.ensure();

  assert.equal(result.state, "running");
  assert.deepEqual(f.calls, ["read:current"]);
});

test("container restart rules skip malformed entries and fall back after unknown actions", async () => {
  const malformed = fixture("CONTAINER_EXITED", "container", 7);
  const malformedResult = await malformed.ensure({ policy: "Never", spec: {
    restartPolicy: "OnFailure",
    restartPolicyRules: [
      { action: "Restart" },
      { action: "Restart", exitCodes: { operator: "In", values: "7" } },
      { action: "Restart", exitCodes: { operator: "Unknown", values: [7] } },
    ],
  } });
  assert.equal(malformedResult.state, "running");

  const unknownAction = fixture("CONTAINER_EXITED", "container", 42);
  const actionResult = await unknownAction.ensure({ policy: "Never", spec: {
    restartPolicy: "OnFailure",
    restartPolicyRules: [{ action: "Ignore", exitCodes: { operator: "In", values: [42] } }],
  } });
  assert.equal(actionResult.state, "running");
});

test("container recovery handles sparse specs and empty CRI lists", async () => {
  const missingName = fixture(undefined, "container");
  await assert.rejects(missingName.ensure({ spec: { name: undefined } }), /Container name and image are required/);
  const missingImage = fixture(undefined, "container");
  await assert.rejects(missingImage.ensure({ spec: { image: undefined } }), /Container name and image are required/);
  const emptyImage = fixture(undefined, "container");
  await assert.rejects(emptyImage.ensure({ spec: { image: "" } }), /Container name and image are required/);

  const omitted = fixture(undefined, "container");
  omitted.omitContainers();
  await omitted.ensure();
  assert.deepEqual(omitted.calls, ["create:0:false:false"]);
});

test("container recovery retains live ephemeral state and replaces unknown runtime states", async () => {
  const runningEphemeral = fixture("CONTAINER_RUNNING", "ephemeral");
  const live = await runningEphemeral.ensure({ ephemeral: true });
  assert.equal(live.state, "running");
  assert.equal(live.status.ready, false);

  const createdEphemeral = fixture("CONTAINER_CREATED", "ephemeral");
  const created = await createdEphemeral.ensure({ ephemeral: true });
  assert.equal(created.state, "running");
  assert.equal(created.status.ready, false);
  assert.deepEqual(createdEphemeral.calls, ["start-existing", "read:current"]);

  const unknown = fixture("CONTAINER_UNKNOWN", "container");
  await unknown.ensure();
  assert.deepEqual(unknown.calls, ["remove:current", "create:3:false:false"]);

  const unknownEphemeral = fixture("CONTAINER_UNKNOWN", "ephemeral");
  const unknownEphemeralResult = await unknownEphemeral.ensure({ ephemeral: true });
  assert.equal(unknownEphemeralResult.state, "running");
  assert.equal(unknownEphemeralResult.status.ready, false);
  assert.deepEqual(unknownEphemeral.calls, ["read:current"]);
});

test("container recovery preserves ephemeral status when runtime state is missing", async () => {
  const running = fixture(undefined, "ephemeral");
  const runningResult = await running.ensure({ ephemeral: true, status: { ready: true, state: { running: {} } } });
  assert.equal(runningResult.state, "running");
  assert.equal(runningResult.status.ready, false);

  const unidentified = fixture(undefined, "ephemeral");
  const waitingResult = await unidentified.ensure({ ephemeral: true, status: { ready: true, containerID: "runtime://old" } });
  assert.equal(waitingResult.state, "waiting");
  assert.equal(waitingResult.status.ready, false);

  const missingExitCode = fixture(undefined, "ephemeral");
  const terminatedResult = await missingExitCode.ensure({ ephemeral: true, status: { state: { terminated: {} } } });
  assert.equal(terminatedResult.state, "terminated");
  assert.equal(terminatedResult.exitCode, undefined);

  const recoveredRunning = fixture(undefined, "container");
  await recoveredRunning.ensure({ status: { containerID: "runtime://old", state: { running: {} } } });
  assert.deepEqual(recoveredRunning.calls, ["create:1:false:false"]);
});
