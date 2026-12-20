import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";

type Value = Record<string, unknown>;
type Runtime = {
  initializeUserNamespaces(): Promise<void>;
  requestReconciliation(pod: KubernetesObject, signal?: AbortSignal): void;
  createAndStartContainer(...args: unknown[]): Promise<{ state: string; status: Value }>;
};

function pod(): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" },
    spec: { containers: [{ name: "app" }] } };
}

test("Pod runtime initializes optional user namespaces", async () => {
  const calls: string[] = [];
  const configured = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    userNamespaces: { async initialize() { calls.push("initialize"); } },
  }) as Runtime;
  await configured.initializeUserNamespaces();
  assert.deepEqual(calls, ["initialize"]);

  const disabled = Object.create(PodRuntimeReconciler.prototype) as Runtime;
  await disabled.initializeUserNamespaces();
  assert.deepEqual(calls, ["initialize"]);
});

test("probe reconciliation uses the active Pod and reports failed work", async (context) => {
  const requested = pod();
  const latest = pod();
  latest.metadata.resourceVersion = "2";
  const seen: KubernetesObject[] = [];
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map([["uid", latest]]),
    async reconcile(current: KubernetesObject) { seen.push(current); },
  }) as Runtime;
  runtime.requestReconciliation(requested);
  assert.deepEqual(seen, [latest]);

  const withoutUid = pod();
  delete withoutUid.metadata.uid;
  runtime.requestReconciliation(withoutUid);
  assert.equal(seen[1], withoutUid);

  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...values: unknown[]) => { errors.push(values); });
  const failing = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    activePods: new Map(),
    async reconcile() { throw new Error("reconcile failed"); },
  }) as Runtime;
  failing.requestReconciliation(requested);
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.equal(errors[0]?.[0], "probe-triggered Pod reconciliation failed");
  assert.match(String(errors[0]?.[1]), /reconcile failed/);
});

async function containerRuntime(stopSignals: boolean) {
  const directory = await mkdtemp(join(tmpdir(), "pod-runtime-stop-signal-"));
  const created: Array<{ config: { stop_signal?: string } }> = [];
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podDataDirectory: join(directory, "pods"),
    podLogsDirectory: join(directory, "logs"),
    clusterDomain: "cluster.local",
    handlerFeatures: { stopSignals },
    draPlugins: { containerDevices() { return []; } },
    volumeManager: { async containerSettings() { return { command: [], args: [], envs: [], mounts: [], devices: [] }; } },
    async ensureImageVolumes() { return new Map(); },
    async ensureImageForPod() { return { reference: "sha256:image", runtimeHandler: "" }; },
    recordContainerEvent() {},
    cri: {
      async createContainer(request: { config: { stop_signal?: string } }) { created.push(request); return { container_id: "container" }; },
      async startContainer() {},
      async containerStatus() { return { status: { state: "CONTAINER_RUNNING", image_id: "sha256:image" } }; },
      async ensureCompatible() { return { runtime_name: "containerd" }; },
    },
  }) as Runtime;
  return {
    instance,
    created,
    create: (stopSignal: string) => instance.createAndStartContainer(
      pod(), { name: "app", image: "example/app:v1", lifecycle: { stopSignal } }, "sandbox", {}, "app", "web", "default", "uid",
      "example/app:v1", {}, 0, false, {}, "", undefined, false, [],
    ),
    close: () => rm(directory, { recursive: true, force: true }),
  };
}

test("container stop signals map to CRI values and reject unsupported signals", async () => {
  const enabled = await containerRuntime(true);
  try {
    const result = await enabled.create("SIGUSR1");
    assert.equal(result.state, "running");
    assert.equal(enabled.created[0]?.config.stop_signal, "SIGNAL_SIGUSR1");
    await assert.rejects(enabled.create("SIGUNKNOWN"), /unsupported stop signal/);
    assert.equal(enabled.created.length, 1);
  } finally {
    await enabled.close();
  }

  const disabled = await containerRuntime(false);
  try {
    await disabled.create("SIGUNKNOWN");
    assert.equal(disabled.created[0]?.config.stop_signal, undefined);
  } finally {
    await disabled.close();
  }
});
