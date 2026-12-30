import assert from "node:assert/strict";
import test from "node:test";
import { podUsageKey, ResourceUsageSamples, usageWindow } from "../../src/server/resource-usage-samples.js";

function summary(time: string, cumulative: string, startTime = "start") {
  const cpu = { time, usageCoreNanoSeconds: cumulative, usageNanoCores: "10" };
  const memory = { time, workingSetBytes: "4096" };
  return { node: { startTime, cpu, memory }, pods: [{ podRef: { uid: "uid", namespace: "default", name: "web" },
    containers: [{ name: "app", startTime, cpu, memory }] }] };
}

test("usage samples derive CPU rates, preserve repeated samples and reset on restarts", () => {
  const samples = new ResourceUsageSamples();
  const key = podUsageKey("uid", "default", "web")!;
  const first = samples.observe("node", summary("2024-01-01T00:00:00Z", "1000000000"));
  assert.deepEqual(first.node?.usage, { cpu: "10n", memory: "4096" });
  const second = samples.observe("node", summary("2024-01-01T00:00:10Z", "2000000000"));
  assert.deepEqual(second.pods.get(key)?.get("app")?.usage, { cpu: "100000000n", memory: "4096" });
  assert.equal(second.node?.windowMs, 10000);
  assert.equal(samples.observe("node", summary("2024-01-01T00:00:10Z", "2000000000")).node?.windowMs, 10000);
  const stale = samples.observe("node", summary("2024-01-01T00:00:05Z", "1500000000"));
  assert.equal(stale.node?.usage.cpu, "10n");
  const resumed = samples.observe("node", summary("2024-01-01T00:00:20Z", "3000000000"));
  assert.equal(resumed.node?.windowMs, 10000);
  assert.equal(samples.observe("node", summary("2024-01-01T00:00:30Z", "1", "restart")).node?.usage.cpu, "10n");
  samples.forget("node");
  assert.equal(samples.observe("node", summary("2024-01-01T00:00:40Z", "3000000001", "restart")).node?.windowMs, 5000);
});

test("usage samples handle missing data and identify Pods by UID or name", () => {
  assert.equal(podUsageKey(undefined, undefined, "web"), undefined);
  assert.notEqual(podUsageKey("uid", "default", "web"), podUsageKey(undefined, "default", "web"));
  assert.equal(usageWindow(1500), "1500ms");
  assert.equal(usageWindow(5000), "5s");
  const samples = new ResourceUsageSamples();
  const data = summary("2024-01-01T00:00:00Z", "1");
  const result = samples.observe("node", data);
  assert.equal(result.pods.get(podUsageKey(undefined, "default", "web")!)?.size, 1);
  const empty = samples.observe("node", { node: { cpu: { time: "invalid", usageNanoCores: "-1" } },
    pods: [{ podRef: {}, containers: [{ name: "app" }] }, { podRef: { name: "web", namespace: "default" }, containers: [{ name: "app" }] }] });
  assert.equal(empty.node, undefined);
  assert.equal(empty.pods.size, 0);
});
