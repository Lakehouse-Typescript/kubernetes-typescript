import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { MemoryManager, MemoryManagerAdmissionError } from "../../../src/node/memory-manager.js";
import { checkpointDigest } from "../../../src/node/resource-checkpoint.js";
import { TopologyAffinityError, TopologyManager } from "../../../src/node/topology-manager.js";

function container(name: string, memory: string, restartPolicy?: string) {
  const resources = { cpu: "1", memory };
  return { name, resources: { requests: resources, limits: resources }, ...(restartPolicy === undefined ? {} : { restartPolicy }) };
}

function pod(uid: string, containers: unknown[], spec: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "default", uid }, spec: { containers, ...spec } };
}

test("static memory allocation reuses init memory and restores NUMA assignments", { skip: process.platform !== "linux" }, async () => {
  const dir = await fs.mkdtemp(join(tmpdir(), "memory-manager-"));
  const originalRead = fs.readFile, originalList = fs.readdir;
  const missing = () => Object.assign(new Error("not found"), { code: "ENOENT" });
  Object.assign(fs, {
    readFile: async (path: unknown, ...args: unknown[]) => {
      if (typeof path !== "string" || !path.startsWith("/sys/")) return Reflect.apply(originalRead, fs, [path, ...args]);
      if (path === "/sys/devices/system/node/online") return "0-1";
      if (/\/node[01]\/meminfo$/.test(path)) return "MemTotal: 8192 kB\n";
      throw missing();
    },
    readdir: async (path: unknown, ...args: unknown[]) => {
      if (typeof path === "string" && path.startsWith("/sys/")) throw missing();
      return Reflect.apply(originalList, fs, [path, ...args]);
    },
  });
  syncBuiltinESMExports();
  const topology = Reflect.construct(TopologyManager, ["restricted", "pod", [0, 1], new Map(), false, 8]) as TopologyManager;
  const config = { policy: "Static" as const, reservedMemory: [
    { numaNode: 0, limits: { memory: "1Mi" } }, { numaNode: 1, limits: { memory: "1Mi" } },
  ] };
  const create = () => MemoryManager.create(config, 2_097_152n, dir, {}, topology);
  try {
    const manager = await create();
    assert.ok(manager);
    assert.deepEqual(manager.allocatableMemory().map((block) => block.size), ["7340032", "7340032"]);
    assert.equal(manager.plan(pod("best-effort", [{ name: "app" }])), undefined);
    const workload = pod("one", [container("app", "3Mi"), container("worker", "1Mi")], {
      initContainers: [container("sidecar", "1Mi", "Always"), container("setup", "4Mi")],
    });
    const plan = manager.plan(workload);
    assert.ok(plan?.needsAllocation);
    assert.ok(plan.hints()?.some((hint) => hint.preferred && hint.nodes?.length === 1));
    plan.allocateWithoutCpu();
    await plan.commit();
    assert.equal(manager.affinity("one", "app"), "0");
    assert.deepEqual(manager.containerMemory("one", "app"), [{ memory_type: "memory", size: "3145728", topology: { nodes: [{ ID: 0 }] } }]);
    assert.deepEqual(manager.podMemory("one"), []);
    const recovered = await create();
    assert.ok(recovered);
    const existing = recovered.plan(workload);
    assert.ok(existing && !existing.needsAllocation);
    assert.deepEqual(existing.hints({ name: "app" }), [{ nodes: [0], preferred: true }]);
    existing.allocateWithoutCpu();
    await existing.commit();
    const second = recovered.plan(pod("two", [container("app", "6Mi")]));
    assert.ok(second);
    second.allocateWithoutCpu();
    await second.commit();
    assert.equal(recovered.affinity("two", "app"), "1");
    const tooLarge = recovered.plan(pod("three", [container("app", "8Mi")]));
    assert.ok(tooLarge);
    assert.throws(() => tooLarge.allocateWithoutCpu(), TopologyAffinityError);
    await recovered.removePod("one");
    await recovered.prune(new Set());
    assert.equal(recovered.affinity("two", "app"), undefined);

    const statePath = join(dir, "memory_manager_state");
    const envelope = JSON.parse(await fs.readFile(statePath, "utf8")) as { data: Record<string, unknown>; checksum: string };
    const validData = structuredClone(envelope.data);
    envelope.data.capacity = "changed";
    envelope.checksum = checkpointDigest(envelope.data);
    await fs.writeFile(statePath, JSON.stringify(envelope));
    await assert.rejects(create(), /checkpoint or topology differs/);

    const invalidAssignments: Array<[Record<string, unknown>, RegExp]> = [
      [{ broken: {} }, /Invalid Memory Manager checkpoint assignment/],
      [{ broken: { containers: { app: { nodes: [], resources: { memory: "1" } } }, charges: {} } }, /checkpoint affinity/],
      [{ broken: { containers: { app: { nodes: [0], resources: { memory: "0" } } }, charges: {} } }, /checkpoint resource/],
      [{ broken: { containers: { app: { nodes: [0], resources: { "hugepages-2Mi": "1" } } }, charges: {} } }, /Unknown Memory Manager checkpoint resource/],
      [{ broken: { containers: {}, charges: { "2": { memory: "1" } } } }, /checkpoint node/],
      [{ broken: { containers: { app: { nodes: [0], resources: { memory: "7340034" } } }, charges: { "0": { memory: "7340033" } } } }, /checkpoint exceeds node capacity/],
      [{ broken: { containers: { app: { nodes: [0], resources: { memory: "1" } } }, charges: { "0": { memory: "2" } } } }, /checkpoint charge/],
      [{
        first: { containers: { app: { nodes: [0, 1], resources: { memory: "1" } } }, charges: {} },
        second: { containers: { app: { nodes: [0], resources: { memory: "1" } } }, charges: {} },
      }, /NUMA memory group conflicts/],
    ];
    for (const [entries, error] of invalidAssignments) {
      const data = { ...validData, entries };
      await fs.writeFile(statePath, JSON.stringify({ data, checksum: checkpointDigest(data) }));
      await assert.rejects(create(), error);
    }
    await assert.rejects(MemoryManager.create({ policy: "None" }, 0n, dir, {}, topology), /policy differs/);
    await fs.rm(statePath);
    assert.equal(await MemoryManager.create({ policy: "None" }, 0n, dir, {}, topology), undefined);
  } finally {
    Object.assign(fs, { readFile: originalRead, readdir: originalList });
    syncBuiltinESMExports();
    await fs.rm(dir, { recursive: true, force: true });
  }
});

test("pod-level memory budgets reserve room for shared containers", async () => {
  const topology = Reflect.construct(TopologyManager, ["restricted", "pod", [0], new Map(), false, 8]) as TopologyManager;
  const capacities = new Map([[0, new Map([["memory", 8_388_608n]])]]);
  const dir = await fs.mkdtemp(join(tmpdir(), "memory-pod-budget-"));
  const manager = Reflect.construct(MemoryManager, [capacities, join(dir, "state"),
    { policy: "Static", podLevelResourceManagers: true }, {}, topology]) as MemoryManager;
  const budget = { requests: { cpu: "2", memory: "4Mi" }, limits: { cpu: "2", memory: "4Mi" } };
  try {
    const workload = pod("pod", [container("dedicated", "3Mi"), { name: "shared" }], { resources: budget });
    const plan = manager.plan(workload);
    assert.ok(plan?.podLevel);
    plan.allocateWithoutCpu();
    await plan.commit();
    assert.equal(manager.podMemory("pod")[0]?.size, "4194304");
    assert.equal(manager.containerMemory("pod", "dedicated")[0]?.size, "3145728");
    assert.deepEqual(manager.containerMemory("pod", "shared"), []);
    const exhausted = manager.plan(pod("full", [container("dedicated", "4Mi"), { name: "shared" }], { resources: budget }));
    assert.ok(exhausted);
    assert.throws(() => exhausted.allocateWithoutCpu(), (error: unknown) =>
      error instanceof MemoryManagerAdmissionError && error.reason === "EmptyPodSharedPool");
  } finally { await fs.rm(dir, { recursive: true, force: true }); }
});

test("pod-level memory follows the configured topology scope", async () => {
  const dir = await fs.mkdtemp(join(tmpdir(), "memory-topology-scope-"));
  const capacities = new Map([0, 1].map((node) => [node, new Map([
    ["memory", 8_388_608n], ["hugepages-2Mi", 2_097_152n],
  ])]));
  const budget = { requests: { cpu: "4", memory: "4Mi" }, limits: { cpu: "4", memory: "4Mi" } };
  const workload = pod("work", [container("dedicated", "2Mi"), { name: "shared" }], { resources: budget });
  try {
    for (const scope of ["container", "pod"] as const) {
      const topology = Reflect.construct(TopologyManager, ["restricted", scope, [0, 1], new Map(), false, 8]) as TopologyManager;
      const statePath = join(dir, scope);
      const manager = Reflect.construct(MemoryManager, [capacities, statePath,
        { policy: "Static", podLevelResourceManagers: true }, {}, topology]) as MemoryManager;
      const plan = manager.plan(workload);
      const competing = manager.plan(pod("other", [container("app", "1Mi")]));
      assert.ok(plan && competing);
      plan.allocateWithoutCpu();
      await plan.commit();
      assert.equal(manager.containerMemory("work", "dedicated")[0]?.size, "2097152");
      assert.deepEqual(manager.containerMemory("work", "shared"), []);
      assert.equal(manager.podMemory("work")[0]?.size, scope === "pod" ? "4194304" : undefined);
      assert.equal(manager.affinity("work", "shared"), scope === "pod" ? "0" : undefined);
      competing.allocateWithoutCpu();
      await assert.rejects(competing.commit(), /state changed during allocation/);
      if (scope === "pod") {
        const recovered = Reflect.construct(MemoryManager, [capacities, statePath,
          { policy: "Static", podLevelResourceManagers: true }, {}, topology]) as MemoryManager;
        (recovered as unknown as { restore(checkpoint: string): void }).restore(await fs.readFile(statePath, "utf8"));
        const existing = recovered.plan(workload);
        assert.ok(existing && !existing.needsAllocation);
        assert.deepEqual(existing.hints(), [{ nodes: [0], preferred: true }]);
      }
      await manager.removePod("work");
      await manager.removePod("missing");
      assert.deepEqual(manager.podMemory("work"), []);
      await manager.prune(new Set());
    }
  } finally { await fs.rm(dir, { recursive: true, force: true }); }
});
