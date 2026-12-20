import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { CpuManager } from "../src/node/cpu-manager.js";
import { CpuTopology, type CpuInfo } from "../src/node/cpu-topology.js";
import { DevicePlan } from "../src/node/device-manager.js";
import type { DevicePluginConnections, DevicePluginEndpoint } from "../src/node/device-plugin.js";
import { MemoryManager } from "../src/node/memory-manager.js";
import { checkpointDigest } from "../src/node/resource-checkpoint.js";
import { TopologyManager } from "../src/node/topology-manager.js";

function machine(): CpuTopology {
  const cpus: CpuInfo[] = Array.from({ length: 8 }, (_, id) => ({ id, socket: Math.floor(id / 4), numa: Math.floor(id / 4),
    core: String(id), cache: String(Math.floor(id / 4)) }));
  return Reflect.construct(CpuTopology, [cpus]) as CpuTopology;
}

function topology(scope: "container" | "pod"): TopologyManager {
  return Reflect.construct(TopologyManager, ["best-effort", scope, [0, 1], new Map(), false, 8]) as TopologyManager;
}

function resources(cpu: string) {
  return { requests: { cpu, memory: "1Gi" }, limits: { cpu, memory: "1Gi" } };
}

function pod(uid: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "default", uid }, spec: {
    initContainers: [{ name: "sidecar", restartPolicy: "Always", resources: resources("1") },
      { name: "setup", resources: resources("2") }],
    containers: [{ name: "app", resources: resources("2") }, { name: "worker", resources: resources("1") }],
  } };
}

test("static CPU allocations reuse completed init CPUs and survive checkpoint restore", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-manager-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  const config = { policy: "static" as const, policyOptions: { "strict-cpu-reservation": "true" } };
  try {
    const manager = (await CpuManager.create(config, 1000n, directory, {}, topology("container")))!;
    const first = pod("first");
    await manager.ensurePod(first);
    const sidecar = manager.exclusiveCpus(first, "sidecar"), setup = manager.exclusiveCpus(first, "setup");
    const app = manager.exclusiveCpus(first, "app"), worker = manager.exclusiveCpus(first, "worker");
    assert.equal(sidecar.length, 1);
    assert.equal(setup.length, 2);
    assert.equal(app.length, 2);
    assert.ok(app.every((cpu) => !sidecar.includes(cpu)));
    assert.ok(worker.every((cpu) => !app.includes(cpu) && !sidecar.includes(cpu)));
    assert.ok(setup.some((cpu) => app.includes(cpu)));
    assert.equal(manager.disableContainerQuota(first, "app"), true);
    assert.equal(manager.disablePodQuota(first), true);
    assert.equal(manager.allocatableCpus().length, 7);
    const checkpoint = join(directory, "cpu_manager_state");
    const saved = await readFile(checkpoint, "utf8");
    const restored = (await CpuManager.create(config, 1000n, directory, {}, topology("container")))!;
    assert.equal(restored.affinity("first", "app"), manager.affinity("first", "app"));
    await restored.removePod("first");
    assert.equal(restored.hasExclusivePod(first), false);
    await restored.prune(new Set());
    await writeFile(checkpoint, saved.replace(/"checksum":"[^"]+"/, '"checksum":"invalid"'));
    await assert.rejects(CpuManager.create(config, 1000n, directory, {}, topology("container")), /checkpoint is invalid/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("Pod-level CPU pools allocate exclusive and shared containers within the pool", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-pod-pool-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  try {
    const config = { policy: "static" as const, podLevelResourceManagers: true };
    const manager = (await CpuManager.create(config, 1000n, directory, {}, topology("pod")))!;
    const current: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "pod" }, spec: {
      resources: resources("4"), containers: [{ name: "app", resources: resources("2") }, { name: "shared" }],
    } };
    await manager.ensurePod(current);
    const pool = manager.podCpus("pod");
    assert.equal(pool.length, 4);
    assert.equal(manager.exclusiveCpus(current, "app").length, 2);
    assert.equal(manager.hasExclusiveContainer(current, "shared"), false);
    assert.equal(manager.hasExclusivePod(current), false);
    assert.ok(manager.affinity("pod", "shared").length > 0);
    const restored = (await CpuManager.create(config, 1000n, directory, {}, topology("pod")))!;
    assert.deepEqual(restored.podCpus("pod"), pool);
    await restored.prune(new Set());
    assert.deepEqual(restored.podCpus("pod"), []);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CPU Manager validates policy options and preserves a shared CPU pool", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-policy-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  try {
    assert.equal(await CpuManager.create({}, 0n, directory, {}, topology("container")), undefined);
    await assert.rejects(CpuManager.create({ policy: "static", policyOptions: { unknown: "true" } }, 1000n, directory, {}, topology("container")), /unavailable/);
    await assert.rejects(CpuManager.create({ policy: "static", policyOptions: { "strict-cpu-reservation": "yes" } }, 1000n, directory, {}, topology("container")), /boolean/);
    await assert.rejects(CpuManager.create({ policy: "static" }, 0n, directory, {}, topology("container")), /nonzero CPU reservation/);
    const manager = (await CpuManager.create({ policy: "static", policyOptions: { "strict-cpu-reservation": "true" } },
      1000n, directory, {}, topology("container")))!;
    const current: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "large" },
      spec: { containers: [{ name: "app", resources: resources("7") }] } };
    await assert.rejects(manager.ensurePod(current), /shared CPU pool would be empty/);
    assert.equal(manager.hasExclusivePod(current), false);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CPU policy options respect feature gates and topology constraints", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-policy-gates-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  try {
    await assert.rejects(CpuManager.create({ policy: "none", policyOptions: { "strict-cpu-reservation": "true" } },
      0n, directory, {}, topology("container")), /none policy accepts no options/);
    await assert.rejects(CpuManager.create({ policy: "static", policyOptions: { "align-by-socket": "true" } },
      1000n, directory, {}, topology("container")), /unavailable/);
    await assert.rejects(CpuManager.create({ policy: "static", betaOptions: false, policyOptions: { "distribute-cpus-across-numa": "true" } },
      1000n, directory, {}, topology("container")), /unavailable/);
    await assert.rejects(CpuManager.create({ policy: "static", alphaOptions: true,
      policyOptions: { "full-pcpus-only": "true", "distribute-cpus-across-cores": "true" } },
    1000n, directory, {}, topology("container")), /options conflict/);
    await assert.rejects(CpuManager.create({ policy: "static", policyOptions: { "prefer-align-cpus-by-uncorecache": "true",
      "distribute-cpus-across-numa": "true" } }, 1000n, directory, {}, topology("container")), /options conflict/);
    const single = Reflect.construct(TopologyManager, ["single-numa-node", "container", [0, 1], new Map(), false, 8]) as TopologyManager;
    const config = { policy: "static" as const, alphaOptions: true, policyOptions: { "align-by-socket": "True" } };
    await assert.rejects(CpuManager.create(config, 1000n, directory, {}, single), /incompatible/);
    await assert.rejects(CpuManager.create(config, 9000n, directory, {}, topology("container")), /nonzero CPU reservation/);
    const manager = (await CpuManager.create(config, 1000n, directory, {}, topology("container")))!;
    const workload = pod("socket");
    await manager.ensurePod(workload);
    assert.equal(manager.exclusiveCpus(workload, "app").length, 2);
    await assert.rejects(CpuManager.create({}, 0n, directory, {}, topology("container")), /policy differs/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CPU checkpoints reject inconsistent assignments and changed reservations", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-checkpoint-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  const config = { policy: "static" as const };
  const create = (reserved = 1000n) => CpuManager.create(config, reserved, directory, {}, topology("container"));
  try {
    const manager = (await create())!;
    await manager.ensurePod({ apiVersion: "v1", kind: "Pod", metadata: { uid: "pod" },
      spec: { containers: [{ name: "app", resources: resources("1") }] } });
    const path = join(directory, "cpu_manager_state");
    type State = { version: number; policy: string; online: string; reserved: string; strict: boolean;
      entries: Record<string, Record<string, string>>; podPools: Record<string, string> };
    const saved = JSON.parse(await readFile(path, "utf8")) as { data: State; checksum: string };
    await assert.rejects(create(2000n), /topology or reservation differs/);
    const cases: Array<[string, (state: State) => void]> = [
      ["Invalid CPU Manager checkpoint entries", (state) => { state.entries = { pod: null as unknown as Record<string, string> }; }],
      ["Invalid CPU Manager checkpoint CPU set", (state) => { state.entries.pod = { app: 1 as unknown as string }; }],
      ["Empty CPU", (state) => { state.entries.pod = { app: "" }; }],
      ["conflicting CPU", (state) => { state.entries.pod = { app: "0" }; }],
      ["conflicting CPU", (state) => { state.entries.other = { app: "1" }; }],
      ["conflicting Pod pools", (state) => { state.podPools.pod = "0"; }],
      ["Pod pool", (state) => { state.podPools.pod = 1 as unknown as string; }],
      ["Empty CPU Manager checkpoint Pod pool", (state) => { state.podPools.pod = ""; }],
      ["orphaned Pod pool", (state) => { state.podPools.other = "2"; }],
    ];
    for (const [message, mutate] of cases) {
      const data = structuredClone(saved.data);
      mutate(data);
      await writeFile(path, JSON.stringify({ data, checksum: checkpointDigest(data) }));
      await assert.rejects(create(), new RegExp(message));
    }
    await writeFile(path, JSON.stringify(saved));
    assert.equal((await create())?.affinity("pod", "app"), "1");
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CPU allocations align newly restored memory and devices at each topology scope", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-resource-alignment-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  const resource = "example.com/gpu";
  const devices = new Map([ ["gpu0", { id: "gpu0", healthy: true, nodes: [0] }],
    ["gpu1", { id: "gpu1", healthy: true, nodes: [1] }] ]);
  const allocated: string[][] = [];
  const endpoint: DevicePluginEndpoint = {
    resource, path: "/plugin", preStartRequired: false, preferredAvailable: false, devices,
    async preferred() { return []; },
    async allocate(ids) { allocated.push([...ids]); return { envs: { GPU: ids.join(",") } }; },
    async preStart() {},
  };
  const plugins = { devices: () => devices, endpoint: () => endpoint } as unknown as DevicePluginConnections;
  const appResources = { requests: { cpu: "1", memory: "1Gi", [resource]: "1" },
    limits: { cpu: "1", memory: "1Gi", [resource]: "1" } };
  try {
    for (const scope of ["container", "pod"] as const) {
      const managerTopology = topology(scope);
      const cpu = (await CpuManager.create({ policy: "static" }, 1000n, join(directory, scope), {}, managerTopology))!;
      const capacities = new Map([0, 1].map((node) => [node, new Map([["memory", 8n * 1024n ** 3n]])]));
      const memory = Reflect.construct(MemoryManager, [capacities, join(directory, scope, "memory"),
        { policy: "Static" }, {}, managerTopology]) as MemoryManager;
      const workload: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "pod" },
        spec: { containers: [{ name: "app", resources: appResources }, { name: "worker", resources: resources("1") }] } };
      await cpu.ensurePod(workload);
      const memoryPlan = memory.plan(workload)!;
      let saved: Parameters<ConstructorParameters<typeof DevicePlan>[6]>[0] | undefined;
      const devicePlan = new DevicePlan(workload, new Set([resource]), new Map(), plugins, managerTopology, undefined,
        async (value) => { saved = value; });
      await cpu.ensurePod(workload, memoryPlan, devicePlan);
      await memoryPlan.commit();
      await devicePlan.commit();
      assert.equal(memory.affinity("pod", "app"), "0");
      assert.equal(memory.affinity("pod", "worker"), "0");
      assert.deepEqual(saved?.get("app")?.get(resource)?.ids, ["gpu0"]);
      assert.deepEqual(allocated.at(-1), ["gpu0"]);
      const restoredMemory = memory.plan(workload)!;
      const restoredDevices = new DevicePlan(workload, new Set([resource]), new Map([["pod", saved!]]), plugins,
        managerTopology, undefined, async () => { assert.fail("Existing devices should be retained"); });
      assert.equal(restoredMemory.needsAllocation, false);
      assert.equal(restoredDevices.needsAllocation, false);
      await cpu.ensurePod(workload, restoredMemory, restoredDevices);
    }
    assert.equal(allocated.length, 2);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("Pod CPU pools retain sidecars and reject empty shared pools", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-pool-lifecycle-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  const budget = (cpu: string) => ({ requests: { cpu, memory: "4Gi" }, limits: { cpu, memory: "4Gi" } });
  const workload: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "pod" }, spec: {
    resources: budget("4"), initContainers: [{ name: "sidecar", restartPolicy: "Always", resources: resources("1") },
      { name: "setup", resources: resources("2") }, { name: "shared-init" }],
    containers: [{ name: "app", resources: resources("2") }, { name: "shared" }],
  } };
  try {
    const manager = (await CpuManager.create({ policy: "static", podLevelResourceManagers: true }, 1000n,
      directory, {}, topology("pod")))!;
    await manager.ensurePod(workload);
    const sidecar = manager.exclusiveCpus(workload, "sidecar"), app = manager.exclusiveCpus(workload, "app");
    assert.equal(sidecar.length, 1);
    assert.equal(app.length, 2);
    assert.ok(app.every((cpu) => !sidecar.includes(cpu)));
    assert.equal(manager.hasExclusiveContainer(workload, "shared"), false);
    assert.equal(manager.hasExclusivePod(workload), false);
    assert.ok(manager.affinity("pod", "shared").length > 0);
    const exhausted = structuredClone(workload);
    exhausted.metadata.uid = "full";
    exhausted.spec = { resources: budget("2"), containers: [{ name: "app", resources: resources("2") }, { name: "shared" }] };
    await assert.rejects(manager.ensurePod(exhausted), /no CPUs for shared containers/);
    assert.deepEqual(manager.podCpus("full"), []);
    await manager.removePod("pod");
    assert.deepEqual(manager.podCpus("pod"), []);
    const disabled = (await CpuManager.create({ policy: "static" }, 1000n, directory, {}, topology("pod")))!;
    await disabled.ensurePod(workload);
    assert.deepEqual(disabled.podCpus("pod"), []);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
