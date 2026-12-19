import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { CpuManager } from "../src/node/cpu-manager.js";
import { CpuTopology, type CpuInfo } from "../src/node/cpu-topology.js";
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
