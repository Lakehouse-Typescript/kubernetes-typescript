import assert from "node:assert/strict";
import test from "node:test";
import { eventToEventsV1 } from "../../../src/api/event-version-conversion.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { SchedulerEventRecorder, schedulingFailureMessage } from "../../../src/scheduler/scheduler-events.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("scheduler reports failed and successful placement to both Event APIs", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const events = registry.getByPlural("events", "", "v1")!;
  const node = await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" },
    status: { allocatable: { cpu: "2", memory: "2Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "web-uid" },
    spec: { nodeSelector: { target: "yes" }, containers: [{ name: "web", image: "example" }] } });
  const stop = new AbortController(), errors: unknown[] = [];
  const running = new DefaultScheduler(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  const waitFor = async (reason: string) => {
    const deadline = Date.now() + 4_000;
    while (true) {
      const event = (await store.list(events, "default")).items.find((item) => item.reason === reason);
      if (event !== undefined) return event;
      if (Date.now() >= deadline) assert.fail("missing scheduler event " + reason + ": " + errors.map(String));
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
  };
  try {
    const failed = await waitFor("FailedScheduling");
    assert.equal(failed.type, "Warning");
    assert.equal(failed.message, "0/1 nodes are available: 1 node(s) didn't match Pod's node affinity/selector.");
    assert.equal(failed.action, "Scheduling");
    const modern = eventToEventsV1(failed);
    assert.equal(modern.reportingController, "default-scheduler");
    assert.equal(modern.note, failed.message);
    assert.equal((modern.regarding as Record<string, unknown>).name, "web");
    await store.update(nodes, { ...node, metadata: { ...node.metadata, labels: { target: "yes" } } }, node.metadata.resourceVersion);
    const scheduled = await waitFor("Scheduled");
    assert.equal(scheduled.type, "Normal");
    assert.equal(scheduled.action, "Binding");
    assert.equal(scheduled.message, "Successfully assigned default/web to worker");
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await running; }
});

test("event conversion supplies eventTime and clones an existing Events-v1 object", () => {
  const legacy = { apiVersion: "v1", kind: "Event", metadata: { name: "legacy" }, message: "scheduled" };
  assert.equal(eventToEventsV1(legacy).eventTime, null);
  const modern = { apiVersion: "events.k8s.io/v1", kind: "Event", metadata: { name: "modern" }, regarding: { name: "pod" } };
  const cloned = eventToEventsV1(modern);
  assert.deepEqual(cloned, modern);
  assert.notEqual(cloned, modern);
  assert.notEqual(cloned.metadata, modern.metadata);
});

test("repeated scheduler events form a series and recover after expiration", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const events = registry.getByPlural("events", "", "v1")!;
  const recorder = new SchedulerEventRecorder(store, events);
  const pod = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" } };
  const emit = () => recorder.record(pod, "default-scheduler", "Warning", "FailedScheduling", "Scheduling", "failed");
  await emit();
  await Promise.all(Array.from({ length: 8 }, () => emit()));
  let listed = (await store.list(events, "default")).items;
  assert.equal(listed.length, 1);
  assert.equal((listed[0]?.series as Record<string, unknown>).count, 9);
  await store.delete(events, "default", String(listed[0]?.metadata.name), listed[0]?.metadata.resourceVersion);
  await emit();
  listed = (await store.list(events, "default")).items;
  assert.equal(listed.length, 1);
  assert.equal(listed[0]?.series, undefined);
  assert.equal(schedulingFailureMessage(0, new Map()), "no nodes available to schedule pods");
  assert.equal(schedulingFailureMessage(3, new Map([["Insufficient cpu", 2], ["Insufficient memory", 1]])),
    "0/3 nodes are available: 1 Insufficient memory, 2 Insufficient cpu.");
});
