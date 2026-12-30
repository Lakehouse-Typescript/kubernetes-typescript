import assert from "node:assert/strict";
import test from "node:test";
import { podReadiness } from "../../../src/node/pod-readiness.js";

test("readiness reports container names and handles restartable init containers", () => {
  const spec = { initContainers: [{ name: "setup" }, { name: "sidecar", restartPolicy: "Always" }],
    containers: [{ name: "web" }, { name: "worker" }] };
  const result = podReadiness(spec, [{ name: "sidecar", ready: false }],
    [{ name: "web", ready: false }], "Pending", []);
  assert.deepEqual(result.containers, { ready: false, reason: "ContainersNotReady",
    message: "containers with unknown status: [worker], containers with unready status: [sidecar web]" });
  assert.deepEqual(result.pod, result.containers);
});

test("readiness gates affect the Pod condition after containers become ready", () => {
  const spec = { containers: [{ name: "web" }], readinessGates: [{ conditionType: "example.com/ready" }] };
  const statuses = [{ name: "web", ready: true }];
  const missing = podReadiness(spec, [], statuses, "Running", []);
  assert.equal(missing.containers.ready, true);
  assert.equal(missing.pod.reason, "ReadinessGatesNotReady");
  assert.equal(missing.pod.message, 'corresponding condition of pod readiness gate "example.com/ready" does not exist.');
  const ready = podReadiness(spec, [], statuses, "Running", [{ type: "example.com/ready", status: "True" }]);
  assert.equal(ready.pod.ready, true);
  assert.equal(podReadiness(spec, [], statuses, "Failed", []).pod.reason, "PodFailed");
  assert.equal(podReadiness(spec, [], statuses, "Succeeded", []).pod.reason, "PodCompleted");
});

test("readiness ignores malformed entries and reports false or unknown gate status", () => {
  const result = podReadiness({ containers: [{}, { name: "web" }], readinessGates: [
    {}, { conditionType: "false-gate" }, { conditionType: "unknown-gate" },
  ] }, [], [{ name: "web", ready: true }], "Running", [
    { type: "false-gate", status: "False" }, { type: "unknown-gate" },
  ]);
  assert.deepEqual(result.containers, { ready: true, reason: "", message: "" });
  assert.deepEqual(result.pod, {
    ready: false,
    reason: "ReadinessGatesNotReady",
    message: 'the status of pod readiness gate "false-gate" is not "True", but False, the status of pod readiness gate "unknown-gate" is not "True", but Unknown',
  });
});
