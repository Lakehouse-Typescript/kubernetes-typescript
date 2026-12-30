import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { MemoryManager } from "../../../src/node/memory-manager.js";
import { TopologyAffinityError, TopologyManager } from "../../../src/node/topology-manager.js";

function container(name: string, pages: string, restartPolicy?: string) {
  const resources = { cpu: "1", memory: "1Mi", "hugepages-2Mi": pages };
  return { name, resources: { requests: resources, limits: resources },
    ...(restartPolicy === undefined ? {} : { restartPolicy }) };
}

function pod(uid: string, containers: unknown[], initContainers: unknown[] = []): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "default", uid }, spec: { containers, initContainers } };
}

test("huge pages align across NUMA nodes and reuse completed init allocations", async () => {
  const dir = await mkdtemp(join(tmpdir(), "memory-hugepages-"));
  const topology = Reflect.construct(TopologyManager, ["restricted", "pod", [0, 1], new Map(), false, 8]) as TopologyManager;
  const capacities = new Map([
    [0, new Map([["memory", 8_388_608n], ["hugepages-2Mi", 4_194_304n]])],
    [1, new Map([["memory", 8_388_608n], ["hugepages-2Mi", 2_097_152n]])],
  ]);
  const manager = Reflect.construct(MemoryManager, [capacities, join(dir, "state"),
    { policy: "Static" }, {}, topology]) as MemoryManager;
  try {
    const workload = pod("work", [container("app", "4Mi")], [
      container("sidecar", "2Mi", "Always"), container("setup", "4Mi"),
    ]);
    const plan = manager.plan(workload)!;
    assert.deepEqual(plan.hints(), [{ nodes: [0, 1], preferred: true }]);
    plan.allocateWithoutCpu();
    await plan.commit();
    assert.deepEqual(manager.containerMemory("work", "app").find((block) => block.memory_type === "hugepages-2Mi"), {
      memory_type: "hugepages-2Mi", size: "4194304", topology: { nodes: [{ ID: 0 }, { ID: 1 }] },
    });
    const next = manager.plan(pod("next", [container("app", "2Mi")]))!;
    assert.throws(() => next.allocateWithoutCpu(), TopologyAffinityError);
    await manager.removePod("work");
    const afterRelease = manager.plan(pod("next", [container("app", "2Mi")]))!;
    afterRelease.allocateWithoutCpu();
    await afterRelease.commit();
    assert.equal(manager.affinity("next", "app"), "0");
  } finally { await rm(dir, { recursive: true, force: true }); }
});
