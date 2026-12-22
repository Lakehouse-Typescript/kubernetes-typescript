import assert from "node:assert/strict";
import test from "node:test";
import { record, records } from "../src/api/json.js";
import type { KubernetesObject } from "../src/api/types.js";
import { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";

const stringValue = (value: unknown): string | undefined => typeof value === "string" ? value : undefined;
type ProbeState = { containerId: string; nextProbeAt: number };
type Checks = { hasDueProbe(pod: KubernetesObject, now: number): boolean; hasDueRestart(pod: KubernetesObject, now: number): boolean };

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
    probeStates.set(`uid/${name}/startup`, { containerId: "cri://a", nextProbeAt: now + 1 });
    probeStates.set(`uid/${name}/readiness`, { containerId: "cri://b", nextProbeAt: now });
    probeStates.set(`uid/${name}/liveness`, { containerId: "cri://a", nextProbeAt: now + 1 });
    retryStates.set(`uid/${name}`, { retryAt: name === "app" ? now : name === "init" ? now + 1 : 0 });
  }
  const checks = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, { probeStates, retryStates }) as Checks;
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
        return state === undefined || state.containerId !== id || state.nextProbeAt <= now;
      });
    });
    const dueRestart = uid !== undefined && allContainers.some((container) => {
      const name = stringValue(container.name), at = name === undefined ? undefined : retryStates.get(`${uid}/${name}`)?.retryAt;
      return at !== undefined && at > 0 && at <= now;
    });
    assert.equal(checks.hasDueProbe(pod, now), dueProbe, `probe ${i}`);
    assert.equal(checks.hasDueRestart(pod, now), dueRestart, `restart ${i}`);
  }
  retryStates.clear();
  assert.equal(checks.hasDueRestart({ apiVersion: "v1", kind: "Pod", metadata: { uid: "uid" } }, now), false);
});
