import assert from "node:assert/strict";
import test from "node:test";
import { hostPortReservationsConflict, hostPortsForPod } from "../../../src/api/pod-host-ports.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

function pod(name: string, hostPort: number, protocol = "TCP", hostIP = ""): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
    spec: { nodeName: "worker", containers: [{ name: "app", ports: [{ containerPort: 80, hostPort, protocol, hostIP }] }] } };
}

test("host port reservations include sidecars and respect protocol and address", () => {
  const candidate = pod("app", 8080, "TCP", "192.0.2.1");
  Object.assign(candidate.spec as object, { initContainers: [
    { name: "setup", ports: [{ hostPort: 9000 }] },
    { name: "sidecar", restartPolicy: "Always", ports: [{ hostPort: 9001 }] },
  ] });
  const ports = hostPortsForPod(candidate);
  assert.deepEqual(ports.map((port) => port.port), [9001, 8080]);
  assert.equal(hostPortReservationsConflict(ports, hostPortsForPod(pod("other", 8080))), true);
  assert.equal(hostPortReservationsConflict(ports, hostPortsForPod(pod("other", 8080, "UDP"))), false);
  assert.equal(hostPortReservationsConflict(ports, hostPortsForPod(pod("other", 8080, "TCP", "192.0.2.2"))), false);
  const hostNetwork = pod("host", 0);
  Object.assign(hostNetwork.spec as object, { hostNetwork: true });
  assert.equal(hostPortsForPod(hostNetwork)[0]?.port, 80);
});

test("host port discovery skips malformed containers and invalid port ranges", () => {
  assert.deepEqual(hostPortsForPod({ apiVersion: "v1", kind: "Pod", metadata: { name: "missing-spec" } }), []);
  assert.deepEqual(hostPortsForPod({ apiVersion: "v1", kind: "Pod", metadata: { name: "missing-containers" },
    spec: { containers: "invalid" } }), []);
  const result = hostPortsForPod({ apiVersion: "v1", kind: "Pod", metadata: { name: "malformed" }, spec: {
    hostNetwork: false,
    initContainers: [null, { restartPolicy: "Never", ports: [{ hostPort: 9000 }] },
      { restartPolicy: "Always", ports: "invalid" }],
    containers: [null, { ports: "invalid" }, { ports: [null,
      { hostPort: "1234", containerPort: "80" },
      { hostPort: 1.5 },
      { hostPort: 70_000 },
      { containerPort: 80 },
      { hostPort: 1234, protocol: "", hostIP: 2 },
    ] }],
  } });
  assert.deepEqual(result, [{ hostIP: "", protocol: "TCP", port: 1234 }]);
});

test("node admission rejects a conflicting directly assigned Pod once", async () => {
  const activePods = new Map<string, KubernetesObject>();
  const pendingPods = new Map<string, unknown>();
  const statuses: Array<Record<string, unknown>> = [], events: string[] = [];
  let releaseStatus!: () => void;
  const statusGate = new Promise<void>((resolve) => { releaseStatus = resolve; });
  const instance = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    stoppingPods: new Set(),
    nodeName: "worker", activePods, pendingPods, admissionRejections: new Map(), reconciliations: new Map(),
    retiredPods: new Map(), retirements: new Map(), evictionsInProgress: new Set(), evictedPods: new Set(), deadlineExceededPods: new Set(),
    shutdownPodStatuses: new Map(),
    async processPendingPods(key: string) { pendingPods.delete(key); },
    recordPodWarningEvent(_pod: KubernetesObject, reason: string) { events.push(reason); },
    podConditions() { return []; },
    async writeStatus(target: KubernetesObject, status: Record<string, unknown>) {
      statuses.push(status);
      await statusGate;
      target.status = status;
    },
  }) as unknown as { reconcile(pod: KubernetesObject): Promise<void> };
  await instance.reconcile(pod("first", 8080));
  const second = pod("second", 8080);
  const rejecting = instance.reconcile(second);
  const duplicate = instance.reconcile(second);
  releaseStatus();
  await Promise.all([rejecting, duplicate]);
  assert.deepEqual([...activePods.keys()], ["first"]);
  assert.deepEqual(events, ["NodePorts"]);
  assert.equal(statuses.length, 1);
  assert.equal(statuses[0]?.phase, "Failed");
  assert.equal(statuses[0]?.reason, "NodePorts");
  assert.equal(statuses[0]?.message, "Pod was rejected: Predicate NodePorts failed: node(s) didn't have free ports for the requested pod ports");
  await instance.reconcile(pod("udp", 8080, "UDP"));
  assert.deepEqual([...activePods.keys()], ["first", "udp"]);
});
