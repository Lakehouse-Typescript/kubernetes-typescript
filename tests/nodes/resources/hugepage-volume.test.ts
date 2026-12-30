import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ensureHugePageVolume, hugePageVolumeSize } from "../../../src/node/hugepage-volume.js";

function pod(spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns" }, spec };
}

test("huge page volumes select sizes from Pod and container requests", () => {
  const twoMi = 2n * 1024n * 1024n;
  const oneGi = 1024n * 1024n * 1024n;
  const workload = pod({ resources: { requests: { "hugepages-2Mi": "4Mi" } },
    containers: [{ resources: { requests: { "hugepages-2Mi": "2Mi" } } }],
    initContainers: [{ resources: { requests: { "hugepages-1Gi": "1Gi" } } }] });
  assert.equal(hugePageVolumeSize("HugePages-2Mi", workload), twoMi);
  assert.equal(hugePageVolumeSize("HugePages-1Gi", workload), oneGi);
  assert.throws(() => hugePageVolumeSize("HugePages", workload), /multiple huge page sizes/);
  assert.throws(() => hugePageVolumeSize("HugePages-64Ki", workload), /matching huge page resource request/);
  assert.throws(() => hugePageVolumeSize("HugePages-invalid", workload), /Invalid huge page medium/);
  assert.equal(hugePageVolumeSize("HugePages", pod({ containers: [{ resources: { requests: { "hugepages-2Mi": "2Mi" } } }] })), twoMi);
  assert.throws(() => hugePageVolumeSize("HugePages", pod({})), /matching huge page resource request/);
});

test("huge page mounts are idempotent and reject conflicting mounts", async () => {
  const path = "/volumes/a b";
  const calls: Array<[string, bigint]> = [];
  let info = "";
  let size = 2_097_152n;
  const operations = { mountInfo: async () => info, pageSize: async () => size,
    mount: async (target: string, pageSize: bigint) => { calls.push([target, pageSize]); } };
  await ensureHugePageVolume(path, size, operations);
  assert.deepEqual(calls, [[path, size]]);
  info = "1 0 0:1 / /volumes/a\\040b rw - hugetlbfs nodev rw,pagesize=2M";
  await ensureHugePageVolume(path, size, operations);
  assert.equal(calls.length, 1);
  size = 1_073_741_824n;
  await assert.rejects(ensureHugePageVolume(path, 2_097_152n, operations), /different filesystem or huge page size/);
  info = "1 0 0:1 / /volumes/a\\040b rw - tmpfs tmpfs rw";
  await assert.rejects(ensureHugePageVolume(path, size, operations), /different filesystem or huge page size/);
});
