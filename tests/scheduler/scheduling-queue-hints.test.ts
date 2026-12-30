import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { schedulingEventChanged, schedulingEventMayHelp, type SchedulingFailureContext } from "../../src/scheduler/scheduling-queue-hints.js";
import type { StoreChange } from "../../src/storage/object-store.js";

const pod = (name: string, spec: Record<string, unknown> = {}): KubernetesObject => ({
  apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "app", uid: name }, spec,
});
const node = (): KubernetesObject => ({ apiVersion: "v1", kind: "Node", metadata: { name: "node", labels: { zone: "east" } },
  spec: { taints: [] }, status: { allocatable: { cpu: "4" }, conditions: [{ type: "Ready", status: "True" }] } });
const modified = (previous: KubernetesObject, object: KubernetesObject): StoreChange => ({
  type: "MODIFIED", revision: "2", previous, object,
});

test("scheduling changes distinguish resource updates from status heartbeats", () => {
  const previousPod = { ...pod("pending"), status: { phase: "Pending", containerStatuses: [{ name: "app", restartCount: 1 }] } };
  const heartbeat = { ...previousPod, status: { ...previousPod.status, containerStatuses: [{ name: "app", restartCount: 2 }] } };
  assert.equal(schedulingEventChanged("pods", modified(previousPod, heartbeat)), false);
  for (const change of [
    { ...heartbeat, spec: { nodeName: "node" } },
    { ...heartbeat, metadata: { ...heartbeat.metadata, labels: { app: "web" } } },
    { ...heartbeat, metadata: { ...heartbeat.metadata, ownerReferences: [{ apiVersion: "v1", kind: "ReplicationController", name: "owner", uid: "owner" }] } },
    { ...heartbeat, status: { ...heartbeat.status, phase: "Running" } },
    { ...heartbeat, status: { ...heartbeat.status, conditions: [{ type: "PodResizePending", status: "True" }] } },
    { ...heartbeat, status: { ...heartbeat.status, containerStatuses: [{ name: "app", allocatedResources: { cpu: "2" } }] } },
  ]) assert.equal(schedulingEventChanged("pods", modified(previousPod, change)), true);

  const previousNode = node();
  assert.equal(schedulingEventChanged("nodes", modified(previousNode, { ...previousNode, status: {
    ...previousNode.status, conditions: [{ type: "Ready", status: "True", lastHeartbeatTime: "now" }],
  } })), false);
  for (const status of [
    { allocatable: { cpu: "8" } }, { capacity: { memory: "8Gi" } }, { declaredFeatures: ["feature"] },
    { conditions: [{ type: "Ready", status: "False" }] },
  ]) assert.equal(schedulingEventChanged("nodes", modified(previousNode, {
    ...previousNode, status: { ...previousNode.status, ...status },
  })), true);
  assert.equal(schedulingEventChanged("pods", { type: "ADDED", revision: "1", object: previousPod }), true);
  assert.equal(schedulingEventChanged("services", modified(previousPod, previousPod)), true);
});

test("failed scheduling wakes for the resources and node changes its plugins use", () => {
  const pending = pod("pending");
  const context = (...plugins: string[]): SchedulingFailureContext => ({ pod: pending, plugins: new Set(plugins) });
  const oldNode = node();
  const changes = {
    labels: modified(oldNode, { ...oldNode, metadata: { ...oldNode.metadata, labels: { zone: "west" } } }),
    taints: modified(oldNode, { ...oldNode, spec: { taints: [{ key: "busy", effect: "NoSchedule" }] } }),
    capacity: modified(oldNode, { ...oldNode, status: { ...oldNode.status, allocatable: { cpu: "8" } } }),
    features: modified(oldNode, { ...oldNode, status: { ...oldNode.status, declaredFeatures: ["feature"] } }),
    unschedulable: modified(oldNode, { ...oldNode, spec: { ...oldNode.spec, unschedulable: true } }),
    unchanged: modified(oldNode, structuredClone(oldNode)),
  };
  for (const [plugin, relevant] of [
    ["NodeAffinity", "labels"], ["TaintToleration", "taints"], ["NodeResourcesFit", "capacity"],
    ["NodeDeclaredFeatures", "features"], ["PodTopologySpread", "labels"], ["InterPodAffinity", "taints"],
  ] as const) {
    for (const [kind, change] of Object.entries(changes)) {
      const expected = kind === relevant || (["PodTopologySpread", "InterPodAffinity"].includes(plugin) &&
        (kind === "labels" || kind === "taints"));
      assert.equal(schedulingEventMayHelp(context(plugin), "nodes", change), expected, `${plugin}: ${kind}`);
    }
  }
  assert.equal(schedulingEventMayHelp(context("NodeUnschedulable"), "nodes", changes.unschedulable), true);
  assert.equal(schedulingEventMayHelp(context("NodeUnschedulable"), "nodes", changes.unchanged), false);
  assert.equal(schedulingEventMayHelp(context("DynamicResources"), "nodes", changes.unchanged), true);
  const assigned = pod("other", { nodeName: "node" });
  const unassigned = pod("other");
  assert.equal(schedulingEventMayHelp(context("NodeResourcesFit"), "pods", modified(unassigned, unassigned)), false);
  assert.equal(schedulingEventMayHelp(context("NodeResourcesFit"), "pods", modified(assigned, unassigned)), true);
  assert.equal(schedulingEventMayHelp(context("NodeAffinity"), "pods", modified(assigned, unassigned)), false);
  assert.equal(schedulingEventMayHelp(context("VolumeBinding"), "persistentvolumeclaims", modified(unassigned, unassigned)), true);
  assert.equal(schedulingEventMayHelp(context("NodeAffinity"), "persistentvolumeclaims", modified(unassigned, unassigned)), false);
  assert.equal(schedulingEventMayHelp(context("FuturePlugin"), "nodes", changes.labels), true);
  const grouped = { ...context("NodeResourcesFit"), groupKeys: new Set(["app/group"]) };
  const groupPod = pod("member", { schedulingGroup: { podGroupName: "group" } });
  assert.equal(schedulingEventMayHelp(grouped, "pods", modified(groupPod, unassigned)), true);
  assert.equal(schedulingEventMayHelp(context("NodeResourcesFit"), "pods", modified(pending, pending)), true);
});
