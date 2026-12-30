import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { EndpointPodNodeIndex, projectEndpointPod } from "../../src/cluster/endpoint-pod.js";

test("endpoint Pod projections retain routing fields and discard unrelated payloads", () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: {
    name: "web", namespace: "ns", uid: "uid", labels: { app: "web" }, annotations: { description: "large" },
  }, spec: {
    nodeName: "worker", hostname: "host", subdomain: "service", volumes: [{ name: "data" }],
    containers: [{ name: "web", image: "example", env: [{ name: "KEY", value: "value" }],
      ports: [{ name: "http", containerPort: 8080, protocol: "TCP", hostPort: 80 }] }],
    initContainers: [{ name: "sidecar", restartPolicy: "Always", ports: [{ name: "metrics", containerPort: 9090 }] },
      { name: "init", ports: [{ name: "ignored", containerPort: 1234 }] }],
  }, status: {
    phase: "Running", podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }, { ip: "2001:db8::1" }, null],
    conditions: [{ type: "Ready", status: "False" }, { type: "Ready", status: "True", reason: "ready" }],
    containerStatuses: [{ name: "web", imageID: "large" }],
  } };
  const projected = projectEndpointPod(pod);
  assert.deepEqual(projected.metadata, { name: "web", namespace: "ns", uid: "uid", labels: { app: "web" }, deletionTimestamp: undefined });
  assert.deepEqual(projected.spec, { nodeName: "worker", hostname: "host", subdomain: "service", containers: [
    { ports: [{ name: "http", containerPort: 8080, protocol: "TCP" }] },
  ], initContainers: [{ restartPolicy: "Always", ports: [{ name: "metrics", containerPort: 9090, protocol: undefined }] }] });
  assert.deepEqual(projected.status, { phase: "Running", podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }, { ip: "2001:db8::1" }],
    conditions: [{ type: "Ready", status: "True" }] });
  assert.deepEqual(projectEndpointPod(projected), projected);
  assert.deepEqual(projectEndpointPod({ ...pod, status: { ...pod.status, containerStatuses: [] } }), projected);
  assert.equal(pod.metadata.annotations?.description, "large");
});

test("endpoint Pod projections handle missing and malformed fields", () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "empty" }, spec: {
    containers: [null, { ports: [null, { name: 3, protocol: false, containerPort: "80" }] }], initContainers: "invalid",
  }, status: { phase: 3, podIP: false, podIPs: "invalid", conditions: [null] } };
  const projected = projectEndpointPod(pod);
  assert.deepEqual(projected.spec?.containers, [{ ports: [{ name: undefined, protocol: undefined, containerPort: undefined }] }]);
  assert.deepEqual(projected.status?.conditions, []);
  assert.deepEqual(projected.status?.podIPs, []);
  assert.deepEqual(projectEndpointPod(projected), projected);
});

test("endpoint Pod node lookups follow moves, removals and snapshot resets", () => {
  const pod = (name: string, nodeName?: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns" }, spec: { nodeName },
  });
  const first = pod("first", "a"), moved = pod("first", "b"), second = pod("second", "a");
  const pods = new Map([["ns/first", first], ["ns/second", second], ["ns/unassigned", pod("unassigned")]]);
  let scans = 0;
  const index = new EndpointPodNodeIndex(() => { scans++; return pods; });
  index.update("ns/first", undefined, first);
  assert.equal(scans, 0);
  assert.deepEqual([...index.forNode("a")], ["ns/first", "ns/second"]);
  assert.equal(scans, 1);
  index.update("ns/first", first, moved);
  pods.set("ns/first", moved);
  index.update("ns/second", second, undefined);
  pods.delete("ns/second");
  assert.deepEqual([...index.forNode("a")], []);
  assert.deepEqual([...index.forNode("b")], ["ns/first"]);
  index.update("ns/first", moved, moved);
  index.update("ns/invalid", undefined, { ...pod("invalid"), spec: { nodeName: 42 } });
  assert.deepEqual([...index.forNode("42")], []);
  index.clear();
  assert.deepEqual([...index.forNode("b")], ["ns/first"]);
  assert.equal(scans, 2);
});
