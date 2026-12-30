import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CpuManager, CpuManagerAdmissionError } from "../../../src/node/cpu-manager.js";
import { CpuTopology, type CpuInfo } from "../../../src/node/cpu-topology.js";
import { DevicePlan } from "../../../src/node/device-manager.js";
import type { DevicePluginConnections, DevicePluginEndpoint } from "../../../src/node/device-plugin.js";
import { MemoryManager, type MemoryPlan } from "../../../src/node/memory-manager.js";
import { checkpointDigest } from "../../../src/node/resource-checkpoint.js";
import { TopologyManager } from "../../../src/node/topology-manager.js";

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
    const sparse = { apiVersion: "v1", kind: "Pod", metadata: { uid: "pod" } } as KubernetesObject;
    assert.equal(manager.hasExclusiveContainer(sparse, "app"), false);
    assert.equal(manager.hasExclusivePod(sparse), false);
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

test("CPU Manager accepts false-valued policy options", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-policy-false-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  try {
    const manager = (await CpuManager.create({ policy: "static", policyOptions: {
      "strict-cpu-reservation": "False", "prefer-align-cpus-by-uncorecache": "0",
    } }, 1000n, directory, {}, topology("container")))!;
    assert.equal(manager.affinity("missing", "container").length > 0, true);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CPU Manager rejects socket alignment when socket count exceeds NUMA count", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-policy-socket-count-"));
  const socketTopology = Reflect.construct(CpuTopology, [[
    { id: 0, socket: 0, numa: 0, core: "0", cache: "0" },
    { id: 1, socket: 1, numa: 0, core: "1", cache: "1" },
  ]]) as CpuTopology;
  context.mock.method(CpuTopology, "discover", async () => socketTopology);
  try {
    await assert.rejects(CpuManager.create({ policy: "static", alphaOptions: true,
      policyOptions: { "align-by-socket": "true" } }, 1000n, directory, {}, topology("container")),
    /at least as many NUMA nodes as sockets/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CPU Manager validates explicit reservations and propagates checkpoint read errors", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-reserved-explicit-"));
  let online: string;
  try { online = await readFile("/sys/devices/system/cpu/online", "utf8"); }
  catch { context.skip("Linux CPU online data is unavailable"); return; }
  const firstOnline = Number(online.split(",")[0]?.split("-")[0]);
  assert.equal(Number.isSafeInteger(firstOnline), true);
  const discovered = (id: number) => Reflect.construct(CpuTopology, [[
    { id, socket: 0, numa: 0, core: String(id), cache: String(id) },
  ]]) as CpuTopology;
  let currentTopology = discovered(firstOnline);
  context.mock.method(CpuTopology, "discover", async () => currentTopology);

  try {
    const manager = (await CpuManager.create({ policy: "static", reservedSystemCpus: String(firstOnline) }, 0n,
      directory, {}, topology("container")))!;
    assert.deepEqual(manager.allocatableCpus(), []);

    currentTopology = discovered(firstOnline + 1);
    await assert.rejects(CpuManager.create({ policy: "static", reservedSystemCpus: String(firstOnline) }, 0n,
      join(directory, "topology-mismatch"), {}, topology("container")), /Reserved CPU is not online/);
    await assert.rejects(CpuManager.create({ policy: "static", reservedSystemCpus: "999999" }, 0n,
      join(directory, "offline"), {}, topology("container")), /Reserved CPU is not online/);

    const directoryAtStatePath = join(directory, "state-directory");
    await mkdir(join(directoryAtStatePath, "cpu_manager_state"), { recursive: true });
    await assert.rejects(CpuManager.create({ policy: "static" }, 1000n, directoryAtStatePath, {}, topology("container")), /EISDIR/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CPU allocation removes incomplete physical cores and wraps allocator failures", () => {
  const cpus: CpuInfo[] = [
    { id: 0, socket: 0, numa: 0, core: "a", cache: "a" },
    { id: 1, socket: 0, numa: 0, core: "a", cache: "a" },
    { id: 2, socket: 1, numa: 1, core: "b", cache: "b" },
    { id: 3, socket: 1, numa: 1, core: "b", cache: "b" },
  ];
  const cpuMap = new Map(cpus.map((cpu) => [cpu.id, cpu]));
  const completeCoreTake = (available: ReadonlySet<number>, count: number,
    options: { fullPhysicalCpusOnly?: boolean }): Set<number> => {
    const result = new Set<number>();
    for (const cpu of cpus) {
      if (!available.has(cpu.id)) continue;
      if (options.fullPhysicalCpusOnly) {
        const siblings = cpus.filter((candidate) => candidate.core === cpu.core).map((candidate) => candidate.id);
        if (!siblings.every((id) => available.has(id)) || result.size + siblings.length > count) continue;
        for (const id of siblings) result.add(id);
      } else if (result.size < count) result.add(cpu.id);
    }
    return result;
  };
  const fakeTopology = { cpus: cpuMap, cpusPerCore: 2, take: completeCoreTake };
  const options = { fullPhysicalCpusOnly: true, distributeAcrossNuma: false, alignBySocket: false,
    distributeAcrossCores: false, strictReservation: false, preferUncoreCache: false };
  const manager = Reflect.construct(CpuManager, [fakeTopology, new Set<number>(), options, "", {}, {}, topology("container")]) as CpuManager;
  const take = (manager as unknown as { take(available: ReadonlySet<number>, count: number, affinity?: readonly number[]): Set<number> })
    .take.bind(manager);

  assert.deepEqual([...take(new Set([0, 2, 3]), 2, [0])], [2, 3]);
  assert.deepEqual([...take(new Set([0, 1, 2, 3]), 2, [0])], [0, 1]);
  assert.deepEqual([...take(new Set([0, 1]), 0, [0])], []);

  for (const failure of [new Error("topology failed"), "topology failed"]) {
    const failingTopology = { ...fakeTopology, take: () => { throw failure; } };
    const failingManager = Reflect.construct(CpuManager, [failingTopology, new Set<number>(), options, "", {}, {}, topology("container")]) as CpuManager;
    const failingTake = (failingManager as unknown as { take(available: ReadonlySet<number>, count: number): Set<number> })
      .take.bind(failingManager);
    assert.throws(() => failingTake(new Set([0]), 1), (error: unknown) =>
      error instanceof CpuManagerAdmissionError && error.message.includes("topology failed"));
  }
});

test("CPU Manager no-op and empty-pool helpers handle missing assignments", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-manager-empty-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  try {
    const manager = (await CpuManager.create({ policy: "static", disableQuotaWithExclusiveCpus: false },
      1000n, directory, {}, topology("container")))!;
    const missingUid: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: {}, spec: {} };
    const bestEffort: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "best-effort" },
      spec: { containers: [{ name: "app" }] } };
    await manager.ensurePod(missingUid);
    await manager.ensurePod(bestEffort);
    assert.deepEqual(manager.exclusiveCpus(missingUid, "app"), []);
    assert.equal(manager.hasExclusiveContainer(bestEffort, "app"), false);
    assert.equal(manager.hasExclusivePod(bestEffort), false);
    assert.equal(manager.disableContainerQuota(bestEffort, "app"), false);
    await manager.removePod("missing");
    await manager.prune(new Set());
    const emptyRestore = (await CpuManager.create({ policy: "static", disableQuotaWithExclusiveCpus: false },
      1000n, directory, {}, topology("container")))!;
    await emptyRestore.removePod("missing");

    await manager.ensurePod({ apiVersion: "v1", kind: "Pod", metadata: { uid: "guaranteed-no-spec" },
      status: { qosClass: "Guaranteed" } });
    await manager.ensurePod({ apiVersion: "v1", kind: "Pod", metadata: { uid: "nameless-container" },
      status: { qosClass: "Guaranteed" }, spec: { containers: [{ resources: resources("1") }] } });
    const oversized: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "oversized" },
      status: { qosClass: "Guaranteed" }, spec: { containers: [{ name: "app", resources: resources("9007199254740992") }] } };
    await assert.rejects(manager.ensurePod(oversized), /CPU request is too large/);

    const fullReservation = Reflect.construct(CpuManager, [machine(), new Set([0, 1, 2, 3, 4, 5, 6, 7]),
      { fullPhysicalCpusOnly: false, distributeAcrossNuma: false, alignBySocket: false, distributeAcrossCores: false,
        strictReservation: true, preferUncoreCache: false }, "", { disableQuotaWithExclusiveCpus: false }, {}, topology("container")]) as CpuManager;
    assert.throws(() => fullReservation.affinity("missing", "app"), CpuManagerAdmissionError);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("Pod-level CPU pools handle zero, shared-only, and exhausted allocations", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-pod-pool-edges-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  const create = (name: string, policyOptions: Record<string, string> = {}) =>
    CpuManager.create({ policy: "static", podLevelResourceManagers: true, policyOptions }, 1000n,
      join(directory, name), { podLevelResources: true }, topology("pod"));
  const pod = (uid: string, cpu: string, spec: Record<string, unknown> = {}): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { uid }, status: { qosClass: "Guaranteed" },
    spec: { resources: resources(cpu), ...spec },
  });
  try {
    const zeroManager = (await create("zero"))!;
    await zeroManager.ensurePod(pod("zero", "0"));
    assert.deepEqual(zeroManager.podCpus("zero"), []);

    const emptyManager = (await create("empty"))!;
    await emptyManager.ensurePod(pod("empty", "1", { containers: [] }));
    assert.deepEqual(emptyManager.podCpus("empty"), []);

    const sidecarManager = (await create("sidecar"))!;
    const sidecarPod = pod("sidecar", "2", {
      initContainers: [{ name: "sidecar", restartPolicy: "Always" }],
      containers: [{ name: "app", resources: { requests: { cpu: "1", memory: "1Gi" }, limits: { cpu: "2", memory: "2Gi" } } }],
    });
    await sidecarManager.ensurePod(sidecarPod);
    assert.equal(sidecarManager.hasExclusiveContainer(sidecarPod, "sidecar"), false);

    const exhaustedInitManager = (await create("exhausted-init"))!;
    await assert.rejects(exhaustedInitManager.ensurePod(pod("exhausted-init", "7", {
      initContainers: [{ name: "sidecar", restartPolicy: "Always", resources: resources("7") }, { name: "setup" }],
    })), /no CPUs for a shared init container/);

    const exhaustedPoolManager = (await create("exhausted-pool", { "strict-cpu-reservation": "true" }))!;
    await assert.rejects(exhaustedPoolManager.ensurePod(pod("exhausted-pool", "7", { containers: [] })),
      /shared CPU pool would be empty/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("Pod-level CPU resources fall back to device allocation when CPU pools are disabled", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-pod-pool-disabled-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  let allocatedWithoutCpu = 0;
  const devices = { async allocateWithoutCpu() { allocatedWithoutCpu++; } } as unknown as DevicePlan;
  try {
    const manager = (await CpuManager.create({ policy: "static", podLevelResourceManagers: false }, 1000n, directory,
      { podLevelResources: true }, topology("pod")))!;
    await manager.ensurePod({ apiVersion: "v1", kind: "Pod", metadata: { uid: "pod" },
      status: { qosClass: "Guaranteed" }, spec: { resources: resources("1"), containers: [{ name: "app" }] } }, undefined, devices);
    assert.equal(allocatedWithoutCpu, 1);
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

test("Pod-scoped CPU planning handles empty init lists and coordinates memory and device plans", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "cpu-manager-pod-plans-"));
  context.mock.method(CpuTopology, "discover", async () => machine());
  try {
    const regular = (await CpuManager.create({ policy: "static" }, 1000n, join(directory, "regular"), {},
      topology("pod")))!;
    await regular.ensurePod({ apiVersion: "v1", kind: "Pod", metadata: { uid: "regular" }, spec: {
      initContainers: [{ name: "sidecar", restartPolicy: "Always", resources: resources("1") },
        { name: "setup", resources: resources("1") }],
      containers: [{ name: "app", resources: resources("1") }],
    } });
    assert.equal(regular.exclusiveCpus({ apiVersion: "v1", kind: "Pod", metadata: { uid: "regular" } }, "app").length, 1);
    assert.deepEqual(regular.exclusiveCpus({ apiVersion: "v1", kind: "Pod", metadata: { uid: "missing" } }, "app"), []);
    assert.deepEqual(regular.exclusiveCpus({ apiVersion: "v1", kind: "Pod", metadata: { uid: "regular" } }, "missing"), []);

    let podAllocations = 0;
    let containerAllocations = 0;
    const memory = {
      needsAllocation: true,
      hints: () => undefined,
      allocatePod() { podAllocations++; },
      allocateContainer() { assert.fail("Pod-scoped memory should use its pod allocation"); },
    } as unknown as MemoryPlan;
    const devices = {
      needsAllocation: true,
      hints: () => [],
      async allocateContainer() { containerAllocations++; },
    } as unknown as DevicePlan;
    const manager = (await CpuManager.create({ policy: "static", podLevelResourceManagers: true }, 1000n,
      join(directory, "resources"), {}, topology("pod")))!;
    const workload: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "resources" }, spec: {
      resources: resources("2"), initContainers: [{ restartPolicy: "Always" }],
      containers: [{ name: "app", resources: resources("1") }, {}],
    } };
    await manager.ensurePod(workload, memory, devices);
    await manager.ensurePod(workload, memory, devices);
    await manager.ensurePod(workload, memory);
    assert.equal(podAllocations, 3);
    assert.equal(containerAllocations, 6);
    assert.equal(manager.podCpus("resources").length, 2);

    let containerPlanAllocations = 0;
    const containerMemory = {
      needsAllocation: true,
      hints: () => undefined,
      allocatePod() { assert.fail("Container-scoped memory should allocate per container"); },
      allocateContainer() { containerPlanAllocations++; },
    } as unknown as MemoryPlan;
    const containerDevices = {
      needsAllocation: true,
      hints: () => [],
      async allocateContainer() { containerPlanAllocations++; },
    } as unknown as DevicePlan;
    const containerManager = (await CpuManager.create({ policy: "static" }, 1000n,
      join(directory, "containers"), {}, topology("container")))!;
    const containerWorkload: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "containers" }, spec: {
      containers: [{ name: "app", resources: resources("1") }, { name: "fractional", resources: resources("500m") },
        { resources: resources("1") }],
    } };
    await containerManager.ensurePod(containerWorkload, containerMemory, containerDevices);
    await containerManager.ensurePod(containerWorkload, containerMemory);
    assert.equal(containerManager.exclusiveCpus(containerWorkload, "fractional").length, 0);
    assert.ok(containerPlanAllocations > 0);

    await containerManager.ensurePod({ apiVersion: "v1", kind: "Pod", metadata: { uid: "non-pod-level" }, spec: {
      resources: { requests: { "ephemeral-storage": "1Gi" }, limits: { "ephemeral-storage": "1Gi" } },
      containers: [{ name: "app", resources: resources("1") }],
    } }, containerMemory, containerDevices);
    await containerManager.ensurePod({ apiVersion: "v1", kind: "Pod", metadata: { uid: "empty-pod-resources" }, spec: {
      resources: {}, containers: [{ name: "app", resources: resources("1") }],
    } }, containerMemory, containerDevices);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
