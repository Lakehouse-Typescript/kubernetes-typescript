import assert from "node:assert/strict";
import test from "node:test";
import { record, records } from "../../../src/api/json.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

const stringValue = (value: unknown): string | undefined => typeof value === "string" ? value : undefined;
type ProbeState = { containerId: string; passed: boolean; failed: boolean };
type Checks = { hasPendingProbe(pod: KubernetesObject): boolean; hasDueRestart(pod: KubernetesObject, now: number): boolean };

test("runtime check selection matches the full scan across Pod shapes", () => {
  let seed = 19;
  const pick = <T,>(values: readonly T[]): T => {
    seed = (Math.imul(seed, 1_664_525) + 1_013_904_223) >>> 0;
    return values[seed % values.length]!;
  };
  const names = ["app", "init", "dup", undefined, null] as const;
  const probes = [undefined, null, {}, { periodSeconds: 10 }, "invalid"] as const;
  const statuses = () => Array.from({ length: 4 }, () => pick([null, { name: pick(names),
    containerID: pick(["cri://a", "cri://b", undefined]), started: pick([true, false, undefined]),
    state: { running: pick([{}, undefined, null]) } }]));
  const containers = () => Array.from({ length: 4 }, () => pick([null, { name: pick(names),
    startupProbe: pick(probes), readinessProbe: pick(probes), livenessProbe: pick(probes) }]));
  const now = 10_000;
  const probeStates = new Map<string, ProbeState>();
  const retryStates = new Map<string, { retryAt: number }>();
  for (const name of ["app", "init", "dup"]) {
    probeStates.set(`uid/${name}/startup`, { containerId: "cri://a", passed: name === "init", failed: false });
    probeStates.set(`uid/${name}/readiness`, { containerId: "cri://b", passed: true, failed: false });
    probeStates.set(`uid/${name}/liveness`, { containerId: "cri://a", passed: name !== "dup", failed: name === "dup" });
    retryStates.set(`uid/${name}`, { retryAt: name === "app" ? now : name === "init" ? now + 1 : 0 });
  }
  const checks = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { probeStates, retryStates }) as unknown as Checks;
  for (let i = 0; i < 1_000; i++) {
    const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: pick(["uid", undefined]) },
      spec: { initContainers: pick([containers(), null]), containers: pick([containers(), {}]) },
      status: { initContainerStatuses: pick([statuses(), null]), containerStatuses: pick([statuses(), {}]) } };
    const spec = record(pod.spec) ?? {}, status = record(pod.status) ?? {}, uid = stringValue(pod.metadata.uid);
    const allContainers = [...records(spec.initContainers), ...records(spec.containers)];
    const allStatuses = [...records(status.initContainerStatuses), ...records(status.containerStatuses)];
    const dueProbe = uid !== undefined && allContainers.some((container) => {
      const name = stringValue(container.name);
      if (name === undefined) return false;
      const current = allStatuses.find((entry) => entry.name === name);
      if (record(record(current?.state)?.running) === undefined) return false;
      const id = stringValue(current?.containerID);
      if (id === undefined) return false;
      const types = record(container.startupProbe) !== undefined && current?.started !== true ? ["startup"] : ["readiness", "liveness"];
      return types.some((type) => {
        if (record(container[`${type}Probe`]) === undefined) return false;
        const state = probeStates.get(`${uid}/${name}/${type}`);
        return state === undefined || state.containerId !== id || state.failed || (type === "startup" && state.passed);
      });
    });
    const dueRestart = uid !== undefined && allContainers.some((container) => {
      const name = stringValue(container.name), at = name === undefined ? undefined : retryStates.get(`${uid}/${name}`)?.retryAt;
      return at !== undefined && at > 0 && at <= now;
    });
    assert.equal(checks.hasPendingProbe(pod), dueProbe, `probe ${i}`);
    assert.equal(checks.hasDueRestart(pod, now), dueRestart, `restart ${i}`);
  }
  retryStates.clear();
  assert.equal(checks.hasDueRestart({ apiVersion: "v1", kind: "Pod", metadata: { uid: "uid" } }, now), false);
});

test("runtime check selection handles absent snapshots and changed container identities", () => {
  const now = 10_000;
  const probeStates = new Map<string, ProbeState>([
    ["uid/app/readiness", { containerId: "cri://current", passed: false, failed: false }],
  ]);
  const retryStates = new Map<string, { retryAt: number }>([["uid/app", { retryAt: 0 }]]);
  const checks = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { probeStates, retryStates }) as unknown as Checks;
  const empty: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid" } };
  assert.equal(checks.hasPendingProbe(empty), false);
  assert.equal(checks.hasDueRestart(empty, now), false);

  const noContainers: KubernetesObject = { ...empty, spec: { initContainers: [], containers: [] } };
  assert.equal(checks.hasPendingProbe(noContainers), false);
  assert.equal(checks.hasDueRestart(noContainers, now), false);

  const probe: KubernetesObject = { ...empty, spec: { containers: [{ name: "app", readinessProbe: {} }] } };
  assert.equal(checks.hasPendingProbe(probe), false);
  const missingId: KubernetesObject = { ...probe, status: { containerStatuses: [{ name: "app", state: { running: {} } }] } };
  assert.equal(checks.hasPendingProbe(missingId), false);

  const replaced: KubernetesObject = { ...probe, status: { containerStatuses: [{
    name: "app", containerID: "cri://replacement", state: { running: {} },
  }] } };
  assert.equal(checks.hasPendingProbe(replaced), true);
  retryStates.set("uid/app", { retryAt: now });
  assert.equal(checks.hasDueRestart(replaced, now), true);

  const initPod: KubernetesObject = { ...empty, spec: { initContainers: [{ name: "init", readinessProbe: {} }], containers: [] },
    status: { initContainerStatuses: [{ name: "init", containerID: "cri://init", state: { running: {} } }] } };
  probeStates.set("uid/init/readiness", { containerId: "cri://init", passed: false, failed: false });
  assert.equal(checks.hasPendingProbe(initPod), false);
  retryStates.set("uid/init", { retryAt: now });
  assert.equal(checks.hasDueRestart(initPod, now), true);
});

test("a failed Pod reconciliation is retried when its own delay ends", () => {
  const now = 10_000;
  const retryStates = new Map([["ns/web/uid", { retryAt: now + 1 }]]);
  const checks = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { probeStates: new Map(), retryStates }) as unknown as Checks;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "web", uid: "uid" } };
  assert.equal(checks.hasDueRestart(pod, now), false);
  assert.equal(checks.hasDueRestart(pod, now + 1), true);
  retryStates.set("ns/web/uid", { retryAt: 0 });
  assert.equal(checks.hasDueRestart(pod, now + 1), false);
});
