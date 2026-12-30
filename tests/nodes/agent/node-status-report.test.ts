import assert from "node:assert/strict";
import test from "node:test";
import { parseNodeKubeletConfiguration } from "../../../src/node/node-allocatable.js";
import { nodeStatusHasChanged } from "../../../src/node/node-status-report.js";
import { imagesForNodeStatus } from "../../../src/node/node-image-status.js";

test("node status comparison ignores heartbeat times and condition order", () => {
  const ready = { type: "Ready", status: "True", reason: "Ready", lastTransitionTime: "first", lastHeartbeatTime: "one" };
  const pressure = { type: "MemoryPressure", status: "False", lastTransitionTime: "first", lastHeartbeatTime: "one" };
  const previous = { conditions: [ready, pressure], capacity: { cpu: "4", "example.com/device": "2" } };
  const patch = { conditions: [{ ...pressure, lastHeartbeatTime: "two" }, { ...ready, lastHeartbeatTime: "two" }],
    capacity: { cpu: "4", "hugepages-2Mi": null } };
  assert.equal(nodeStatusHasChanged(previous, patch), false);
  assert.equal(nodeStatusHasChanged(previous, { ...patch, conditions: [{ ...ready, status: "False" }, pressure] }), true);
  assert.equal(nodeStatusHasChanged(previous, { ...patch, conditions: [{ ...ready, lastTransitionTime: "later" }, pressure] }), true);
  assert.equal(nodeStatusHasChanged(previous, { ...patch, capacity: { cpu: "8" } }), true);
  assert.equal(nodeStatusHasChanged(previous, { ...patch, capacity: { "example.com/device": null } }), true);
  assert.equal(nodeStatusHasChanged(previous, { ...patch, conditions: [ready] }), true);
  assert.equal(ready.lastHeartbeatTime, "one");
});

test("kubelet timing configuration accepts durations and lease seconds", () => {
  const base = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n";
  const config = parseNodeKubeletConfiguration(base +
    "syncFrequency: 1m30s\nnodeStatusUpdateFrequency: 10s\nnodeStatusReportFrequency: 5m\nnodeLeaseDurationSeconds: 60\n");
  assert.equal(config.syncFrequencyMs, 90_000);
  assert.equal(config.nodeStatusUpdateFrequencyMs, 10_000);
  assert.equal(config.nodeStatusReportFrequencyMs, 300_000);
  assert.equal(config.nodeLeaseDurationSeconds, 60);
  for (const field of ["syncFrequency: bad", "nodeStatusUpdateFrequency: '-1s'",
    "nodeStatusReportFrequency: 10", "nodeLeaseDurationSeconds: -1", "nodeLeaseDurationSeconds: 1.5"]) {
    assert.throws(() => parseNodeKubeletConfiguration(base + field), /Frequency|nodeLeaseDurationSeconds/);
  }
  assert.equal(parseNodeKubeletConfiguration(base + "nodeLeaseDurationSeconds: 0\n").nodeLeaseDurationSeconds, undefined);
});

test("node image status is stable when the runtime changes image order", () => {
  const images = [
    { id: "one", repo_tags: ["z:latest", "a:latest"], repo_digests: ["a@sha256:1"], size: "10" },
    { id: "two", repo_tags: ["b:latest"], repo_digests: [], size: "10" },
  ];
  const reordered = [{ ...images[1]! }, { ...images[0]!, repo_tags: [...images[0]!.repo_tags].reverse() }];
  assert.deepEqual(imagesForNodeStatus(images, -1), imagesForNodeStatus(reordered, -1));
});
