import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { needsImageUser, runAsNonRootError } from "../../../src/node/run-as-non-root.js";

test("Linux non-root verification follows the effective user and image identity", () => {
  const security = { runAsNonRoot: true };
  const verify = (context: Record<string, unknown>, uid: string | null, username = "") =>
    runAsNonRootError(context, { uid: uid === null ? null : { value: uid }, username }, "web_default(uid)", "web");
  assert.equal(needsImageUser(security), true);
  assert.equal(needsImageUser({ ...security, runAsUser: 0 }), false);
  assert.equal(verify({ runAsNonRoot: false }, "0"), undefined);
  assert.match(verify({ ...security, runAsUser: 0 }, "1000") ?? "", /runAsUser breaks non-root policy/);
  assert.equal(verify({ ...security, runAsUser: 1000 }, "0"), undefined);
  for (const runAsUser of ["1000", -1, 1.5, 2_147_483_648]) {
    assert.match(verify({ ...security, runAsUser }, "1000") ?? "", /invalid runAsUser/);
  }
  assert.match(verify(security, "0") ?? "", /image will run as root/);
  assert.match(verify(security, null) ?? "", /image will run as root/);
  assert.match(verify(security, null, "app") ?? "", /non-numeric user \(app\)/);
  assert.equal(verify(security, "1000", "app"), undefined);
  assert.equal(verify(security, "2147483647"), undefined);
  for (const uid of ["-1", "2147483648", "invalid"]) assert.match(verify(security, uid) ?? "", /invalid user id/);
  assert.match(runAsNonRootError(security, undefined, "web_default(uid)", "web") ?? "", /image will run as root/);
});

test("container creation applies Pod and container non-root overrides before calling CRI", async () => {
  const directory = await mkdtemp(join(tmpdir(), "non-root-"));
  const calls: string[] = [];
  const events: Array<{ reason: string; message: string }> = [];
  let image: { uid: { value: string } | null; username: string } | null = null;
  let statusError = false;
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podDataDirectory: directory, podLogsDirectory: directory,
    handlerFeatures: {},
    volumeManager: { async containerSettings() { return { command: [], args: [], envs: [], mounts: [], devices: [] }; } },
    draPlugins: { containerDevices() { return []; } },
    async ensureImageVolumes() { return new Map(); },
    async ensureImageForPod() { return { reference: "image-id", runtimeHandler: "test-runtime" }; },
    async startContainerWithLifecycle() { return true; },
    async readContainerOutcome() { return { state: "running", status: {} }; },
    recordPodWarningEvent(_pod: KubernetesObject, reason: string, message: string) { events.push({ reason, message }); },
    cri: {
      async imageStatus(request: { image: { image: string; runtime_handler?: string } }) {
        calls.push(`status:${request.image.image}:${request.image.runtime_handler}`);
        if (statusError) throw new Error("runtime unavailable");
        return { image };
      },
      async createContainer() { calls.push("create"); return { container_id: "container" }; },
    },
  }) as unknown as {
    createAndStartContainer(pod: KubernetesObject, spec: Record<string, unknown>, sandboxId: string,
      sandboxConfig: Record<string, unknown>, name: string, podName: string, namespace: string, uid: string,
      image: string, labels: Record<string, string>, attempt: number, init: boolean,
      volumes: Record<string, unknown>, podIp: string): Promise<{ state: string; status: { state?: { waiting?: { reason: string; message: string } } } }>;
  };
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { securityContext: { runAsNonRoot: true } },
  };
  const create = (securityContext: Record<string, unknown>) => instance.createAndStartContainer(
    pod, { name: "web", securityContext, terminationMessagePath: "" }, "sandbox", {}, "web", "web", "default", "uid",
    "example", {}, 0, false, {}, "",
  );
  try {
    const root = await create({});
    assert.equal(root.status.state?.waiting?.reason, "CreateContainerConfigError");
    assert.match(root.status.state?.waiting?.message ?? "", /image will run as root/);
    assert.equal(events.at(-1)?.reason, "Failed");
    assert.match(events.at(-1)?.message ?? "", /image will run as root/);
    assert.deepEqual(calls, ["status:image-id:test-runtime"]);
    calls.length = 0;
    image = { uid: { value: "1000" }, username: "" };
    assert.equal((await create({})).state, "running");
    assert.deepEqual(calls, ["status:image-id:test-runtime", "create"]);
    calls.length = 0;
    assert.equal((await create({ runAsNonRoot: false })).state, "running");
    assert.deepEqual(calls, ["create"]);
    calls.length = 0;
    assert.equal((await create({ runAsUser: 0 })).status.state?.waiting?.reason, "CreateContainerConfigError");
    assert.deepEqual(calls, []);
    statusError = true;
    const failed = await create({});
    assert.equal(failed.status.state?.waiting?.reason, "CreateContainerConfigError");
    assert.equal(failed.status.state?.waiting?.message, "runtime unavailable");
    assert.deepEqual(calls, ["status:image-id:test-runtime"]);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
