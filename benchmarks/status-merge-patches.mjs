import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";
import { resolve } from "node:path";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  iterations: { type: "string", default: "1000" },
  env: { type: "string", default: "64" },
  warmup: { type: "string", default: "20" },
  build: { type: "string" },
  managed: { type: "boolean", default: false },
  full: { type: "boolean", default: false },
} });
const iterations = Number(values.iterations), env = Number(values.env), warmup = Number(values.warmup);
if (!Number.isSafeInteger(iterations) || iterations < 1 || !Number.isSafeInteger(env) || env < 0 ||
    !Number.isSafeInteger(warmup) || warmup < 0) throw new Error("Use valid workload sizes");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const extension = values.build ? ".js" : ".ts";
const [{ mergePatch, mergeStatusPatch, trackUpdateManagedFields }, { ResourceRegistry }] = await Promise.all([
  import(new URL("api/patch" + extension, root)), import(new URL("api/resources" + extension, root)),
]);
const pod = {
  apiVersion: "v1", kind: "Pod", metadata: { name: "sample", namespace: "default" },
  spec: { containers: Array.from({ length: 3 }, (_, container) => ({
    name: "container-" + container, image: "example/image",
    env: Array.from({ length: env }, (_, index) => ({ name: "VAR_" + index, value: "value-" + index })),
    resources: { requests: { cpu: "100m", memory: "128Mi" } },
  })) },
  status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
};
if (values.managed) {
  const resource = new ResourceRegistry().getByPlural("pods");
  if (resource === undefined) throw new Error("Pods are required");
  trackUpdateManagedFields(undefined, pod, resource, "workload");
  for (const entry of pod.metadata.managedFields ?? []) entry.time = "2025-01-01T00:00:00Z";
}
const patch = { status: { phase: "Failed", conditions: [{ type: "Ready", status: "False" }] } };
const hash = (value) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const inputSignature = hash(pod);
const project = ({ metadata, status }) => ({ metadata, status });
const expected = project(mergePatch(pod, patch));
assert.deepEqual(mergeStatusPatch(pod, patch), expected);
const run = values.full ? () => project(mergePatch(pod, patch)) : () => mergeStatusPatch(pod, patch);
for (let index = 0; index < warmup; index++) run();
global.gc?.();
const cpu = process.cpuUsage(), start = performance.now();
let result;
for (let index = 0; index < iterations; index++) result = run();
const elapsedMs = performance.now() - start, used = process.cpuUsage(cpu);
assert.deepEqual(result, expected);
assert.equal(hash(pod), inputSignature);
console.log(JSON.stringify({ iterations, env, warmup, managed: values.managed, full: values.full, signature: hash(result),
  cpuMs: +((used.user + used.system) / 1000).toFixed(2), elapsedMs: +elapsedMs.toFixed(2),
  peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(2) }));
