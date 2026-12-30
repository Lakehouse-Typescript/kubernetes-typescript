import assert from "node:assert/strict";
import test from "node:test";
import { projectEndpointPod, projectEndpointPodChange } from "../../src/cluster/endpoint-pod.js";
import type { KubernetesObject } from "../../src/api/types.js";

const pod: KubernetesObject = {
  apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "uid", labels: { app: "web" } },
  spec: { nodeName: "worker", hostname: "web", subdomain: "service", containers: [
    { name: "app", ports: [{ name: "http", protocol: "TCP", containerPort: 80 }], env: [{ name: "A", value: "B" }] },
  ], initContainers: [{ name: "sidecar", restartPolicy: "Always", ports: [{ name: "metrics", containerPort: 90 }] }] },
  status: { phase: "Running", podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }],
    conditions: [{ type: "Ready", status: "True", reason: "Ready" }] },
};

function change(next: KubernetesObject) {
  return projectEndpointPodChange({ type: "MODIFIED", revision: "2", object: next, previous: pod });
}

test("endpoint watch filtering preserves every projected input", () => {
  const variants: Array<(copy: KubernetesObject) => void> = [
    (copy) => { copy.metadata.labels!.app = "other"; },
    (copy) => { copy.metadata.uid = "new"; },
    (copy) => { copy.metadata.deletionTimestamp = "2026-01-01T00:00:00Z"; },
    (copy) => { copy.spec!.nodeName = "other"; },
    (copy) => { copy.spec!.hostname = "other"; },
    (copy) => { copy.spec!.subdomain = "other"; },
    (copy) => { (copy.spec!.containers as Array<{ ports: Array<{ containerPort: number }> }>)[0]!.ports[0]!.containerPort = 81; },
    (copy) => { (copy.spec!.initContainers as Array<{ restartPolicy: string }>)[0]!.restartPolicy = "Never"; },
    (copy) => { copy.status!.phase = "Failed"; },
    (copy) => { copy.status!.podIP = "10.0.0.2"; },
    (copy) => { copy.status!.podIPs = [{ ip: "10.0.0.2" }]; },
    (copy) => { (copy.status!.conditions as Array<{ status: string }>)[0]!.status = "False"; },
  ];
  for (const mutate of variants) {
    const next = structuredClone(pod);
    mutate(next);
    assert.notDeepEqual(projectEndpointPod(next), projectEndpointPod(pod));
    assert.deepEqual(change(next)?.object, projectEndpointPod(next));
  }
  const unrelated = structuredClone(pod);
  unrelated.metadata.resourceVersion = "3";
  (unrelated.spec!.containers as Array<{ env: unknown[] }>)[0]!.env.push({ name: "C", value: "D" });
  unrelated.status!.containerStatuses = [{ restartCount: 3 }];
  (unrelated.status!.conditions as Array<{ reason: string }>)[0]!.reason = "Updated";
  assert.deepEqual(projectEndpointPod(unrelated), projectEndpointPod(pod));
  assert.equal(change(unrelated), undefined);
});

test("endpoint watch projections own their labels and retain prior selector information", () => {
  const next = structuredClone(pod);
  next.metadata.labels!.app = "other";
  const projected = change(next)!;
  assert.equal(projected.previous?.metadata.labels?.app, "web");
  projected.object.metadata.labels!.app = "mutated";
  projected.previous!.metadata.labels!.app = "mutated";
  assert.equal(next.metadata.labels?.app, "other");
  assert.equal(pod.metadata.labels?.app, "web");
});

test("node-scoped endpoint changes retain the previous node when a Pod moves", () => {
  const next = structuredClone(pod);
  next.spec!.nodeName = "other";
  const update = { type: "MODIFIED" as const, revision: "2", previous: pod, object: next };
  assert.equal(projectEndpointPodChange(update)?.previous, undefined);
  const scoped = projectEndpointPodChange(update, "worker");
  assert.equal(scoped?.object.spec?.nodeName, "other");
  assert.equal(scoped?.previous?.spec?.nodeName, "worker");
});

test("endpoint watch never filters a change to projected container ports", () => {
  const shapes: unknown[] = [
    undefined, null, {}, [], [null], [{}], [{ ports: [] }], [{ ports: [null] }],
    [{ ports: [{ name: "http", protocol: "TCP", containerPort: 80 }] }],
    [{ ports: [{ name: "http", protocol: "UDP", containerPort: 80 }] }],
    [{ ports: [{ name: "other", protocol: "TCP", containerPort: 80 }] }],
    [{ ports: [{ name: "http", protocol: "TCP", containerPort: 81 }] }],
    [{ ports: [{ containerPort: -0 }] }], [{ ports: [{ containerPort: 0 }] }],
    [{ restartPolicy: "Always", ports: [{ containerPort: 90 }] }],
    [{ restartPolicy: "Never", ports: [{ containerPort: 90 }] }],
    [{ ports: [{ containerPort: 80 }, { containerPort: 81 }] }],
    [{ ports: [{ containerPort: 81 }, { containerPort: 80 }] }],
    [{ ports: [{ containerPort: 80 }] }, { ports: [{ containerPort: 81 }] }],
  ];
  for (const field of ["containers", "initContainers"]) {
    const pods = shapes.map((shape) => ({ ...pod, spec: { ...pod.spec, [field]: shape } }));
    const projections = pods.map(projectEndpointPod);
    for (let left = 0; left < pods.length; left++) {
      for (let right = 0; right < pods.length; right++) {
        const result = projectEndpointPodChange({ type: "MODIFIED", revision: "2", previous: pods[left]!, object: pods[right]! });
        if (result === undefined) assert.deepEqual(projections[left], projections[right], `${field} ${left} ${right}`);
      }
    }
  }
});
