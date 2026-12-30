import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { NodeSwap } from "../../../src/node/node-swap.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";

test("runtime resource configuration drives CPU reconciliation and health reporting", async () => {
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "uid" },
    spec: { containers: [{ name: "app" }] }, status: { phase: "Running", containerStatuses: [{ name: "app" }] } };
  const updates: unknown[] = [], statuses: unknown[] = [], pruned: string[][] = [];
  const cri = {
    async listContainers() { return { containers: [{ id: "container", labels: { "io.kubernetes.pod.uid": "uid" }, metadata: { name: "app" } }] }; },
    async updateContainerResources(request: unknown) { updates.push(request); },
  };
  const api = { async get() { return structuredClone(pod); } };
  const dra = { resourceStatus() { return [{ name: "claim:gpu", resources: [{ resourceID: "device", health: "Healthy" }] }]; } };
  type Dependencies = ConstructorParameters<typeof PodRuntimeReconciler>;
  const runtime = new PodRuntimeReconciler(api as unknown as Dependencies[0], cri as unknown as Dependencies[1], "node", "127.0.0.1",
    {} as Dependencies[4], dra as unknown as Dependencies[5]);
  const state = runtime as unknown as { activePods: Map<string, KubernetesObject> };
  state.activePods.set("uid", pod);
  const cpu = { affinity() { return "2-3"; }, async prune(active: ReadonlySet<string>) { pruned.push([...active].sort()); } };
  const memory = { async prune(active: ReadonlySet<string>) { pruned.push([...active].sort()); } };
  const devices = { resourceStatus() { return [{ name: "example.com/device", resources: [{ resourceID: "id", health: "Unhealthy" }] }]; },
    async prune(active: ReadonlySet<string>) { pruned.push([...active].sort()); } };
  runtime.configureCpuManager(cpu as unknown as Parameters<typeof runtime.configureCpuManager>[0]);
  runtime.configureMemoryManager(memory as unknown as Parameters<typeof runtime.configureMemoryManager>[0]);
  runtime.configureDeviceManager(devices as unknown as Parameters<typeof runtime.configureDeviceManager>[0]);
  const cgroups = {} as Parameters<typeof runtime.configureCgroups>[1];
  runtime.configureCgroups("cgroupfs", cgroups);
  runtime.configureCgroups("cgroupfs", cgroups);
  assert.throws(() => runtime.configureCgroups("systemd", cgroups), /cannot change/);
  Object.assign(runtime, { async writeStatus(_pod: KubernetesObject, status: unknown) { statuses.push(status); } });
  await runtime.reconcileCpuSets();
  await runtime.reconcileCpuSets();
  assert.deepEqual(updates, [{ container_id: "container", linux: { cpuset_cpus: "2-3" } }]);
  await runtime.pruneResourceAssignments(new Set(["other"]));
  assert.deepEqual(pruned, [["other", "uid"], ["other", "uid"], ["other", "uid"]]);
  assert.deepEqual(runtime.resourcePods(), [pod]);
  runtime.configureResourceHealth({ enabled: true, message: true });
  await runtime.refreshResourceHealth(new AbortController().signal);
  const status = (runtime as unknown as { withResourceHealth(pod: KubernetesObject, status: Record<string, unknown>): {
    containerStatuses: Array<{ allocatedResourcesStatus: unknown[] }>;
  } }).withResourceHealth(pod, pod.status!);
  assert.equal(status.containerStatuses[0]?.allocatedResourcesStatus.length, 2);
  assert.equal(statuses.length, 1);
  runtime.configureResourceHealth({ enabled: false, message: false });
  await runtime.refreshResourceHealth(new AbortController().signal);
  assert.equal(statuses.length, 1);
});

test("runtime memory configuration reaches container resources and volume mounts", () => {
  type Dependencies = ConstructorParameters<typeof PodRuntimeReconciler>;
  const runtime = new PodRuntimeReconciler({} as Dependencies[0], {} as Dependencies[1], "node", "127.0.0.1",
    {} as Dependencies[4], {} as Dependencies[5]);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", uid: "uid" }, spec: {
    containers: [{ name: "app", resources: { requests: { memory: "128Mi" }, limits: { memory: "256Mi" } } }],
  } };
  const container = (pod.spec!.containers as Array<{ name: string; resources: Record<string, unknown> }>)[0]!;
  const internal = runtime as unknown as {
    containerResources(resources: unknown, pod: KubernetesObject, container: unknown): { unified?: Record<string, string> };
    volumeManager: { tmpfsNoSwap: boolean };
  };
  runtime.configureMemoryQoS({ enabled: true, unified: true, podLevelResources: true, reservationPolicy: "TieredReservation",
    throttlingFactor: 0.9, allocatableBytes: 1_073_741_824n, pageSize: 4096n });
  const swap = Object.assign(Object.create(NodeSwap.prototype) as object, { behavior: "LimitedSwap",
    controller: { version: 2, available: true }, memoryBytes: 1_073_741_824n, swapBytes: 536_870_912n, tmpfsNoSwap: true }) as unknown as NodeSwap;
  runtime.configureSwap(swap);
  assert.deepEqual(internal.containerResources(container.resources, pod, container).unified, {
    "memory.low": "134217728", "memory.high": "255012864", "memory.swap.max": "67108864",
  });
  assert.equal(internal.volumeManager.tmpfsNoSwap, true);
});

test("runtime rejects malformed cluster domains", () => {
  type Dependencies = ConstructorParameters<typeof PodRuntimeReconciler>;
  assert.throws(() => new PodRuntimeReconciler(
    {} as Dependencies[0], {} as Dependencies[1], "node", "127.0.0.1", {} as Dependencies[4], {} as Dependencies[5],
    undefined, undefined, undefined, false, { clusterDomain: "cluster..invalid" },
  ), /Kubernetes cluster domain must be a DNS subdomain/);
});
