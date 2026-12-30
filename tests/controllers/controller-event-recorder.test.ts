import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ControllerEventRecorder } from "../../src/cluster/controller-event-recorder.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../src/storage/object-store.js";

const registry = new ResourceRegistry();
const events = registry.getByPlural("events")!;

function object(overrides: Partial<KubernetesObject["metadata"]> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: {
    name: "web", namespace: "default", uid: "pod-uid", resourceVersion: "12", ...overrides,
  } };
}

test("controller events serialize concurrent reports and aggregate repeated messages", async (context) => {
  let now = Date.parse("2025-01-01T00:00:00Z");
  context.mock.method(Date, "now", () => now);
  const store = new MemoryObjectStore();
  try {
    const recorder = new ControllerEventRecorder(store, events, "kubelet");
    await Promise.all([
      recorder.record(object(), "Normal", "Started", "container started"),
      recorder.record(object(), "Normal", "Started", "container started"),
    ]);
    let listed = (await store.list(events, "default")).items;
    assert.equal(listed.length, 1);
    assert.equal(listed[0]?.count, 2);
    assert.equal((listed[0]?.involvedObject as Record<string, unknown>).resourceVersion, "12");
    await store.update(events, { ...listed[0]!, count: "invalid" }, listed[0]!.metadata.resourceVersion);
    await recorder.record(object(), "Normal", "Started", "container started");
    listed = (await store.list(events, "default")).items;
    assert.equal(listed[0]?.count, 2);

    await recorder.record(object({ name: "without-version", uid: "without-version", resourceVersion: undefined }),
      "Normal", "Started", "no resource version");
    listed = (await store.list(events, "default")).items;
    assert.equal(Object.hasOwn(listed.find((event) => event.metadata.name?.startsWith("without-version."))?.involvedObject ?? {},
      "resourceVersion"), false);

    for (let index = 0; index < 10; index++) {
      await recorder.record(object(), "Warning", "ImagePull", `attempt ${index}`);
    }
    await recorder.record(object(), "Warning", "ImagePull", "attempt 10");
    listed = (await store.list(events, "default")).items;
    const combined = listed.find((event) => String(event.message).startsWith("(combined from similar events):"));
    assert.ok(combined);
    assert.equal(combined.count, 2);
    assert.equal(listed.filter((event) => event.type === "Warning").length, 10);

    now += 10 * 60 * 1000 + 1;
    await recorder.record(object(), "Normal", "Started", "container started");
    listed = (await store.list(events, "default")).items;
    assert.equal(listed.find((event) => event.type === "Normal")?.count, 3);
  } finally {
    await store.close();
  }
});

test("controller event caches evict old entries and tolerate identity changes before writes", async () => {
  let createCount = 0;
  const fastStore = {
    async create() { createCount++; },
  } as unknown as ObjectStore;
  const recorder = new ControllerEventRecorder(fastStore, events, "kubelet");
  for (let index = 0; index <= 4096; index++) {
    await recorder.record(object({ name: `pod-${index}`, uid: `uid-${index}` }), "Normal", "Cached", "cached event");
  }
  assert.equal(createCount, 4097);

  const store = new MemoryObjectStore();
  try {
    const changed = object();
    const pending = new ControllerEventRecorder(store, events, "kubelet").record(changed, "Normal", "Changed", "identity changed");
    delete changed.metadata.name;
    await pending;
    assert.equal((await store.list(events, "default")).items.length, 0);
  } finally {
    await store.close();
  }
});

test("controller event buckets cap bursts, refill with time and ignore incomplete identities", async (context) => {
  let now = Date.parse("2025-01-01T00:00:00Z");
  context.mock.method(Date, "now", () => now);
  const store = new MemoryObjectStore();
  try {
    const recorder = new ControllerEventRecorder(store, events, "kubelet");
    await recorder.record(object({ name: "" }), "Normal", "Ignored", "missing name");
    await new ControllerEventRecorder(store, undefined, "kubelet").record(object(), "Normal", "Ignored", "missing event API");
    for (let index = 0; index < 26; index++) {
      await recorder.record(object(), "Normal", "Progress", `message ${index}`);
    }
    let listed = (await store.list(events, "default")).items;
    assert.equal(listed.length, 10);

    now += 5 * 60 * 1000;
    await recorder.record(object(), "Normal", "Progress", "after refill");
    now -= 10;
    await recorder.record(object(), "Normal", "Progress", "clock moved backwards");
    listed = (await store.list(events, "default")).items;
    assert.equal(listed.length, 10);
    assert.equal(listed.find((event) => event.reason === "Progress" &&
      String(event.message).startsWith("(combined from similar events):"))?.count, 17);

    await recorder.record(object({ name: "x".repeat(260) }), "Warning", "LongName", "large subject name");
    listed = (await store.list(events, "default")).items;
    const longSubjectEvent = listed.find((event) => event.reason === "LongName");
    assert.ok(longSubjectEvent);
    assert.equal(longSubjectEvent.metadata.name?.length, 36);
  } finally {
    await store.close();
  }
});

test("controller event store conflicts are retried and other failures propagate", async () => {
  let current: KubernetesObject | undefined;
  let createFailures = 1;
  let updateFailure: ApiError["reason"] | undefined;
  let alwaysConflict = false;
  const store = {
    async get() { return current; },
    async create(_resource: unknown, value: KubernetesObject) {
      if (createFailures > 0) {
        createFailures--;
        throw new ApiError("AlreadyExists", "event name collided");
      }
      current = { ...value, metadata: { ...value.metadata, resourceVersion: "1" } };
      return current;
    },
    async update(_resource: unknown, value: KubernetesObject) {
      if (alwaysConflict) throw new ApiError("Conflict", "event remains contested");
      if (updateFailure !== undefined) {
        const reason = updateFailure;
        updateFailure = undefined;
        throw new ApiError(reason, "event update raced");
      }
      current = { ...value, metadata: { ...value.metadata, resourceVersion: "2" } };
      return current;
    },
  } as unknown as ObjectStore;
  const recorder = new ControllerEventRecorder(store, events, "kubelet");
  await recorder.record(object(), "Normal", "Ready", "pod ready");
  assert.ok(current);

  updateFailure = "Conflict";
  await recorder.record(object(), "Normal", "Ready", "pod ready");
  updateFailure = "NotFound";
  await recorder.record(object(), "Normal", "Ready", "pod ready");

  if (current !== undefined) current = { ...current, involvedObject: { uid: "different-pod" } };
  await recorder.record(object(), "Normal", "Ready", "pod ready");

  alwaysConflict = true;
  await assert.rejects(recorder.record(object(), "Normal", "Ready", "pod ready"), /event remains contested/);

  const failingStore = { async create() { throw new Error("storage unavailable"); } } as unknown as ObjectStore;
  await assert.rejects(new ControllerEventRecorder(failingStore, events, "kubelet")
    .record(object(), "Warning", "Failed", "storage failure"), /storage unavailable/);

  let attempts = 0;
  const collisionStore = { async create() { attempts++; throw new ApiError("AlreadyExists", "event name collided"); } } as unknown as ObjectStore;
  await assert.rejects(new ControllerEventRecorder(collisionStore, events, "kubelet")
    .record(object(), "Warning", "Collision", "name collision"), /event name collided/);
  assert.equal(attempts, 5);
});
