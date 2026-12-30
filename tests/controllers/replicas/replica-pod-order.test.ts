import assert from "node:assert/strict";
import test from "node:test";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ReplicaController, sortPodsForDeletion } from "../../../src/cluster/replica-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const now = Date.parse("2026-12-16T12:00:00Z");
const costKey = "controller.kubernetes.io/pod-deletion-cost";
function pod(name: string, node: string, phase: string, ready: boolean, cost?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, uid: name, namespace: "default",
    creationTimestamp: "2026-12-16T11:00:00Z", ...(cost === undefined ? {} : { annotations: { [costKey]: cost } }) },
  spec: { nodeName: node }, status: { phase, conditions: [{ type: "Ready", status: ready ? "True" : "False",
    lastTransitionTime: "2026-12-16T11:00:00Z" }] } };
}
const names = (pods: KubernetesObject[], related: KubernetesObject[] = [], enabled = true) =>
  sortPodsForDeletion(pods, related, now, enabled).map((item) => item.metadata.name);

test("scale-down orders assignment, phase, readiness, deletion cost and node distribution", () => {
  const unassigned = pod("unassigned", "", "Pending", false, "100");
  const pending = pod("pending", "node", "Pending", false, "100");
  const unknown = pod("unknown", "node", "Unknown", false, "100");
  const notReady = pod("not-ready", "node", "Running", false, "100");
  const low = pod("low", "node-a", "Running", true, "-1");
  const high = pod("high", "node-b", "Running", true, "2");
  high.metadata.labels = { [costKey]: "-100" };
  assert.deepEqual(names([high, low, notReady, unknown, pending, unassigned]),
    ["unassigned", "pending", "unknown", "not-ready", "low", "high"]);
  assert.deepEqual(names([high, low], [], false), ["high", "low"]);
  for (const invalid of ["+10", "008", "2147483648", "bad"]) {
    const invalidCost = pod("invalid", "node-a", "Running", true, invalid);
    assert.deepEqual(names([invalidCost, low]), ["low", "invalid"]);
  }
  const colocated = pod("colocated", "node-a", "Running", true);
  const separate = pod("separate", "node-b", "Running", true);
  const sibling = pod("sibling", "node-a", "Running", true);
  assert.deepEqual(names([separate, colocated], [separate, colocated, sibling]), ["colocated", "separate"]);
  sibling.metadata.deletionTimestamp = "2026-12-16T12:00:00Z";
  assert.deepEqual(names([separate, colocated], [separate, colocated, sibling]), ["separate", "colocated"]);
});

test("scale-down compares readiness age, maximum restarts and creation age", () => {
  const older = pod("older", "node", "Running", true);
  const newer = pod("newer", "node", "Running", true);
  (newer.status!.conditions as Array<Record<string, unknown>>)[0]!.lastTransitionTime = "2026-12-16T11:50:00Z";
  older.status!.containerStatuses = [{ restartCount: 20 }];
  assert.deepEqual(names([older, newer]), ["newer", "older"]);
  const first = pod("first", "node", "Running", true);
  const second = pod("second", "node", "Running", true);
  first.status!.containerStatuses = [{ restartCount: 5 }, { restartCount: 0 }];
  second.status!.containerStatuses = [{ restartCount: 3 }, { restartCount: 3 }];
  assert.deepEqual(names([second, first]), ["first", "second"]);
  first.status!.containerStatuses = second.status!.containerStatuses;
  first.spec!.initContainers = [{ name: "sidecar", restartPolicy: "Always" }];
  first.status!.initContainerStatuses = [{ name: "init", restartCount: 99 }, { name: "sidecar", restartCount: 2 }];
  assert.deepEqual(names([second, first]), ["first", "second"]);
  first.status!.initContainerStatuses = [];
  first.metadata.creationTimestamp = "2026-12-16T11:45:00Z";
  assert.deepEqual(names([second, first]), ["first", "second"]);
});

test("Pod deletion costs are validated for Pods and workload templates", () => {
  const enabled = new ResourceRegistry();
  const disabled = new ResourceRegistry(undefined, { podDeletionCost: false });
  const pods = enabled.getByPlural("pods", "", "v1")!;
  const legacyPods = disabled.getByPlural("pods", "", "v1")!;
  const deployments = enabled.getByPlural("deployments", "apps", "v1")!;
  const template = { metadata: { labels: { app: "web" }, annotations: { [costKey]: "invalid" } },
    spec: { containers: [{ name: "web", image: "web" }] } };
  const object = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", ...template.metadata }, spec: template.spec };
  assert.throws(() => normalizeObject(object, pods, "default"), /32bit integer/);
  const legacy = normalizeObject(object, legacyPods, "default");
  assert.doesNotThrow(() => normalizeObject(object, pods, "default", { previous: legacy }));
  assert.doesNotThrow(() => normalizeObject({ ...object, metadata: { ...object.metadata, annotations: { [costKey]: "-2147483648" } } }, pods, "default"));
  assert.throws(() => normalizeObject({ apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web" },
    spec: { selector: { matchLabels: { app: "web" } }, template } }, deployments, "default"), /32bit integer/);
});

test("ReplicaSet scale-down accounts for Pods selected by sibling ReplicaSets", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry();
  const sets = registry.getByPlural("replicasets", "apps", "v1")!;
  const pods = registry.getByPlural("pods", "", "v1")!;
  const store = new MemoryObjectStore();
  const parent = { apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: "deployment", controller: true };
  for (const name of ["target", "sibling"]) {
    await store.create(sets, { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
      name, namespace: "default", uid: name, ownerReferences: [parent],
    }, spec: { replicas: 1, selector: { matchLabels: { app: name } }, template: {
      metadata: { labels: { app: name } }, spec: { containers: [{ name: "web", image: "web" }] },
    } } });
  }
  for (const [name, owner, node] of [["a", "target", "node-a"], ["b", "target", "node-b"],
    ["c", "sibling", "node-a"]] as const) {
    const item = pod(name, node, "Running", true);
    item.metadata.labels = { app: owner };
    item.metadata.ownerReferences = [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: owner, uid: owner, controller: true }];
    await store.create(pods, item);
  }
  const stop = new AbortController();
  const running = new ReplicaController(store, registry).run(stop.signal);
  try {
    const deadline = Date.now() + 5_000;
    while (await store.get(pods, "default", "a")) {
      if (Date.now() > deadline) assert.fail("The colocated Pod was not selected for deletion");
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
    assert.ok(await store.get(pods, "default", "b"));
    assert.ok(await store.get(pods, "default", "c"));
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});
