import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DevicePlan } from "../../../src/node/device-manager.js";
import type { DevicePluginConnections, DevicePluginEndpoint, PluginDevice } from "../../../src/node/device-plugin.js";
import type { TopologyManager } from "../../../src/node/topology-manager.js";

const resource = "example.com/gpu";
type ContainerAllocations = Parameters<ConstructorParameters<typeof DevicePlan>[6]>[0];

function fixture() {
  const devices = new Map<string, PluginDevice>([
    ["a", { id: "a", healthy: true, nodes: [0] }], ["b", { id: "b", healthy: true, nodes: [0] }],
    ["c", { id: "c", healthy: true, nodes: [1] }], ["d", { id: "d", healthy: true, nodes: [1] }],
    ["e", { id: "e", healthy: false, nodes: [0] }], ["f", { id: "f", healthy: true, nodes: [] }],
  ]);
  const calls: Array<{ available: string[]; required: string[]; size: number }> = [];
  const allocated: string[][] = [];
  const endpoint: DevicePluginEndpoint = {
    resource, path: "/plugin", preStartRequired: false, preferredAvailable: true, devices,
    async preferred(available, required, size) {
      calls.push({ available: [...available], required: [...required], size });
      return ["outside", ...available.slice().reverse()];
    },
    async allocate(ids) { allocated.push([...ids]); return { envs: { IDS: ids.join(",") }, cdi_devices: [{ name: "vendor/device" }] }; },
    async preStart() {},
  };
  const plugins = { devices: () => devices, endpoint: () => endpoint } as unknown as DevicePluginConnections;
  const topology = { policy: "restricted", scope: "container", nodeIds: [0, 1],
    merge: () => [0] } as unknown as TopologyManager;
  return { devices, calls, allocated, plugins, topology };
}

function container(name: string, count: number, restartPolicy?: string) {
  return { name, resources: { limits: { [resource]: String(count) } }, ...(restartPolicy ? { restartPolicy } : {}) };
}

function pod(containers: object[], initContainers: object[] = []): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", uid: "pod" }, spec: { containers, initContainers } };
}

test("device hints prefer the smallest NUMA masks and allocation follows affinity", async () => {
  const { plugins, topology, calls, allocated } = fixture();
  let saved: ContainerAllocations | undefined;
  const worker = container("worker", 2);
  const plan = new DevicePlan(pod([worker]), new Set([resource]), new Map(), plugins, topology, undefined,
    async (value) => { saved = value; });
  assert.equal(plan.needsAllocation, true);
  assert.deepEqual(plan.hints(worker), [[
    { nodes: [0], preferred: true }, { nodes: [1], preferred: true }, { nodes: [0, 1], preferred: false },
  ]]);
  await plan.allocateContainer(worker, [0]);
  await plan.commit();
  assert.deepEqual(allocated, [["a", "b"]]);
  assert.deepEqual(calls[0], { available: ["a", "b"], required: [], size: 2 });
  assert.deepEqual(saved?.get("worker")?.get(resource)?.topology, { a: [0], b: [0] });

  const restored = new DevicePlan(pod([worker]), new Set([resource]), new Map([["pod", saved!]]), plugins, topology, undefined, async () => {});
  assert.equal(restored.needsAllocation, false);
  const changedRequest = new DevicePlan(pod([container("worker", 1)]), new Set([resource]), new Map([["pod", saved!]]),
    plugins, topology, undefined, async () => {});
  assert.deepEqual(changedRequest.hints(container("worker", 1)), [[]]);
  await restored.allocateContainer(worker, [0]);
  assert.equal(allocated.length, 1);
  await assert.rejects(restored.allocateContainer(container("worker", 1)), /Device request changed/);
});

test("regular init devices can be reused while sidecars retain their allocation", async () => {
  const { plugins, topology, allocated } = fixture();
  const workload = pod([container("worker", 2)], [container("init", 2), container("sidecar", 1, "Always")]);
  let saved: ContainerAllocations | undefined;
  const plan = new DevicePlan(workload, new Set([resource]), new Map(), plugins, topology, undefined,
    async (value) => { saved = value; });
  await plan.allocateWithoutCpu();
  await plan.commit();
  assert.deepEqual(allocated, [["a", "b"], ["a"], ["b", "f"]]);
  assert.deepEqual(saved?.get("sidecar")?.get(resource)?.ids, ["a"]);
  assert.deepEqual(saved?.get("worker")?.get(resource)?.ids, ["b", "f"]);
});

test("device plans handle unavailable capacity, cancellation and DRA-managed resources", async () => {
  const { plugins, topology, devices } = fixture();
  const save = async () => { assert.fail("An incomplete allocation must not be saved"); };
  const tooLarge = container("worker", 6);
  const plan = new DevicePlan(pod([tooLarge]), new Set([resource]), new Map(), plugins, topology, undefined, save);
  assert.deepEqual(plan.hints(tooLarge), [[]]);
  await assert.rejects(plan.allocateContainer(tooLarge, [0]), /Insufficient healthy devices/);
  await plan.commit();

  const abort = new AbortController();
  abort.abort(new Error("cancelled"));
  const cancelled = new DevicePlan(pod([container("worker", 1)]), new Set([resource]), new Map(), plugins, topology, abort.signal, save);
  await assert.rejects(cancelled.allocateWithoutCpu(), /cancelled/);

  const managed = pod([container("worker", 2)]);
  managed.status = { extendedResourceClaimStatus: { requestMappings: [
    { containerName: "worker", resourceName: resource },
    { containerName: "worker", resourceName: 42 },
  ] } };
  const dra = new DevicePlan(managed, new Set([resource]), new Map(), plugins, topology, undefined, save);
  assert.equal(dra.needsAllocation, false);
  assert.deepEqual(dra.hints(), []);
  devices.clear();
  const noTopology = new DevicePlan(pod([container("worker", 1)]), new Set([resource]), new Map(), plugins, topology, undefined, save);
  assert.deepEqual(noTopology.hints(), [undefined]);
  await noTopology.allocateContainer({ name: 1 });

  const missingEndpoint = {
    devices: () => new Map<string, PluginDevice>(),
    endpoint: () => undefined,
  } as unknown as DevicePluginConnections;
  const unavailable = new DevicePlan(pod([container("worker", 1)]), new Set([resource]), new Map(), missingEndpoint,
    topology, undefined, save);
  await assert.rejects(unavailable.allocateWithoutCpu(), /Device plugin is unavailable/);
});

test("device resource request counts must be whole, non-negative, safe integers", () => {
  const { plugins, topology } = fixture();
  const create = (count: number) => new DevicePlan(pod([container("worker", count)]), new Set([resource]), new Map(),
    plugins, topology, undefined, async () => undefined);
  assert.throws(() => create(1.5), /Invalid device resource quantity/);
  assert.throws(() => create(Number.MAX_SAFE_INTEGER + 1), /Device resource quantity is out of range/);
  assert.throws(() => create(-1), /Invalid device resource quantity/);
});
