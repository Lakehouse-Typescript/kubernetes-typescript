import assert from "node:assert/strict";
import test from "node:test";
import { prometheusLabel, resourceMetrics } from "../../src/node/resource-metrics.js";
import { bindMountOptions, resolveRecursiveReadOnly } from "../../src/node/volume-mount-options.js";
import { dropDisabledVolumeBindMountOptions, validateVolumeMountOptions } from "../../src/api/volume-mount-options.js";
import type { KubernetesObject, StatusCause } from "../../src/api/types.js";

test("resource metrics format node, Pod and container samples with timestamps and labels", () => {
  const time = "2026-01-01T00:00:00Z";
  const summary = { node: { cpu: { usageCoreNanoSeconds: "2500000000", time }, memory: { workingSetBytes: 1024 },
    swap: { swapUsageBytes: 12 } }, pods: [{ podRef: { namespace: "ns", name: 'app"one' },
    cpu: { usageCoreNanoSeconds: "1000000000" }, memory: { workingSetBytes: "512" }, swap: { swapUsageBytes: "2" },
    containers: [{ name: "app", startTime: time, cpu: { usageCoreNanoSeconds: "500000000", time },
      memory: { workingSetBytes: 256 }, swap: { swapUsageBytes: "4", swapAvailableBytes: "8" } },
    { name: "missing", cpu: { usageCoreNanoSeconds: "bad" }, startTime: "invalid" }, {}] }, { podRef: {} }] };
  const output = resourceMetrics(summary, false);
  assert.equal(prometheusLabel('a\\b\n"c'), 'a\\\\b\\n\\"c');
  assert.match(output, /node_cpu_usage_seconds_total 2\.5 1767225600000/);
  assert.match(output, /node_memory_working_set_bytes 1024/);
  assert.match(output, /node_swap_usage_bytes 12/);
  assert.ok(output.includes('pod_cpu_usage_seconds_total{namespace="ns",pod="app\\"one"} 1'));
  assert.ok(output.includes('container_cpu_usage_seconds_total{container="app",namespace="ns",pod="app\\"one"} 0.5'));
  assert.ok(output.includes('container_swap_limit_bytes{container="app",namespace="ns",pod="app\\"one"} 12'));
  assert.match(output, /scrape_error 0/);
  assert.match(resourceMetrics(undefined, false), /resource_scrape_error 1/);
  assert.ok(!resourceMetrics(summary, true).includes("node_cpu_usage_seconds_total"));
});

test("resource metrics omit negative and overflowing counters and default missing swap usage", () => {
  const output = resourceMetrics({
    node: { memory: { workingSetBytes: "9".repeat(400) } },
    pods: [{ podRef: { namespace: "ns", name: "worker" }, containers: [
      { name: "app", swap: { swapAvailableBytes: "8", swapUsageBytes: -1n } },
      { name: "sidecar", swap: { swapAvailableBytes: "8", swapUsageBytes: 2n } },
    ] }],
  }, false);
  assert.ok(!output.includes("node_memory_working_set_bytes"));
  assert.match(output, /container_swap_limit_bytes\{container="app",namespace="ns",pod="worker"\} 8/);
  assert.match(output, /container_swap_limit_bytes\{container="sidecar",namespace="ns",pod="worker"\} 10/);
});

test("volume mount options enforce runtime support and feature-gated fields", () => {
  assert.equal(resolveRecursiveReadOnly({ name: "data", recursiveReadOnly: "Disabled" }, false), false);
  assert.equal(resolveRecursiveReadOnly({ name: "data", recursiveReadOnly: "IfPossible", readOnly: true }, false), false);
  assert.equal(resolveRecursiveReadOnly({ name: "data", recursiveReadOnly: "Enabled", readOnly: true }, true), true);
  assert.throws(() => resolveRecursiveReadOnly({ name: "data", recursiveReadOnly: "Enabled", readOnly: true }, false), /does not support/);
  assert.throws(() => resolveRecursiveReadOnly({ name: "data", recursiveReadOnly: "IfPossible" }, true), /not read only/);
  assert.throws(() => resolveRecursiveReadOnly({ name: "data", recursiveReadOnly: "Enabled", readOnly: true,
    mountPropagation: "HostToContainer" }, true), /incompatible/);
  assert.throws(() => resolveRecursiveReadOnly({ recursiveReadOnly: "unknown", readOnly: true }, true), (error: unknown) =>
    error instanceof Error && error.message === "Volume  has an unknown recursive read only mode");
  assert.deepEqual(bindMountOptions({}), []);
  assert.deepEqual(bindMountOptions({ bindMountOptions: ["noexec", "nodev", "nosuid"] }), ["noexec", "nodev", "nosuid"]);
  assert.throws(() => bindMountOptions({ bindMountOptions: "noexec" }), /must be an array/);
  assert.throws(() => bindMountOptions({ bindMountOptions: ["nodev", "nodev"] }), /unique/);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod" }, spec: {
    containers: [{ name: "app", volumeMounts: [{ name: "data", mountPath: "/data", subPath: "../bad", subPathExpr: "other",
      mountPropagation: "Bidirectional", recursiveReadOnly: "Enabled", bindMountOptions: ["nodev", "nodev", "bad"] }] }],
  } };
  const causes: StatusCause[] = [];
  validateVolumeMountOptions(pod.spec!, "spec", causes);
  for (const suffix of ["subPath", "subPathExpr", "mountPropagation", "recursiveReadOnly", "bindMountOptions[1]", "bindMountOptions[2]"]) {
    assert.ok(causes.some((cause) => cause.field === "spec.containers[0].volumeMounts[0]." + suffix), suffix);
  }
  const retained = structuredClone(pod);
  dropDisabledVolumeBindMountOptions(retained, pod);
  assert.deepEqual(retained.spec, pod.spec);
  dropDisabledVolumeBindMountOptions(pod);
  const mount = ((pod.spec!.containers as Array<{ volumeMounts: Array<Record<string, unknown>> }>)[0]!.volumeMounts)[0]!;
  assert.equal(mount.bindMountOptions, undefined);
});

test("volume mount validation handles malformed entries and valid privileged propagation", () => {
  const causes: StatusCause[] = [];
  validateVolumeMountOptions({
    containers: [
      { volumeMounts: [null, { mountPropagation: "unknown", recursiveReadOnly: "unknown" }] },
      { securityContext: { privileged: true }, volumeMounts: [
        { mountPropagation: "Bidirectional", recursiveReadOnly: "Enabled", readOnly: true },
      ] },
    ],
    initContainers: [],
    ephemeralContainers: "invalid",
  }, "spec", causes);
  assert.deepEqual(causes.map((cause) => cause.reason), [
    "FieldValueNotSupported", "FieldValueNotSupported", "FieldValueForbidden",
  ]);
});
