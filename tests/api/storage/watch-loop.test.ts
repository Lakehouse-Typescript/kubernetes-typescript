import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { ObjectStore, StoreChange, StoreWatchEvent, WatchSubscription } from "../../../src/storage/object-store.js";
import { runWatchLoop } from "../../../src/storage/watch-loop.js";

function change(name: string, revision: string): StoreChange {
  return {
    type: "ADDED",
    revision,
    object: { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" } },
  };
}

function watchStore(subscription: WatchSubscription): ObjectStore {
  return { watch: async () => subscription } as unknown as ObjectStore;
}

function subscription(initial: StoreChange[], events: AsyncIterable<StoreWatchEvent>, close: () => void): WatchSubscription {
  return { initial, resourceVersion: "0", events, close };
}

test("shared watch loop observes changes and closes when aborted", async () => {
  const store = new MemoryObjectStore();
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const controller = new AbortController();
  const initialCount: number[] = [];
  let resolveChange: (() => void) | undefined;
  const changed = new Promise<void>((resolve) => { resolveChange = resolve; });
  const watch = runWatchLoop(store, { resource, includeInitialState: true }, controller.signal, {
    onInitial: (changes) => { initialCount.push(changes.length); },
    onChange: () => resolveChange?.(),
    onError: (error) => { throw error; },
  });

  try {
    await store.create(resource, {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: { name: "watched", namespace: "default" },
    });
    await Promise.race([
      changed,
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error("watch change timed out")), 1_000)),
    ]);
  } finally {
    controller.abort();
    await watch;
  }

  assert.deepEqual(initialCount, [0]);
});

test("memory watch queues fail with a relist signal at their buffer limit", async () => {
  const store = new MemoryObjectStore();
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const subscription = await store.watch({ resource, includeInitialState: false });

  for (let index = 0; index < 4_097; index += 1) {
    await store.create(resource, {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: { name: "object-" + index, namespace: "default" },
    });
  }

  let delivered = 0;
  await assert.rejects(async () => {
    for await (const _change of subscription.events) delivered += 1;
  }, (error: unknown) => error instanceof ApiError && error.reason === "Gone");
  assert.equal(delivered, 4_096);
  subscription.close();
});

test("shared watch loop backs off when a subscription fails before its first event", async () => {
  const store = new MemoryObjectStore();
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const originalWatch = store.watch.bind(store);
  const failedEvents: AsyncIterable<StoreChange> = {
    [Symbol.asyncIterator]() {
      return {
        async next(): Promise<IteratorResult<StoreChange>> {
          throw new Error("simulated watch disconnect");
        },
      };
    },
  };
  let watchCalls = 0;
  store.watch = async (options) => {
    watchCalls += 1;
    const subscription = await originalWatch(options);
    return {
      ...subscription,
      events: failedEvents,
    };
  };

  const controller = new AbortController();
  const watching = runWatchLoop(store, { resource, includeInitialState: true }, controller.signal, {
    onInitial: () => undefined,
    onChange: () => undefined,
    onError: () => undefined,
  });
  await new Promise((resolve) => setTimeout(resolve, 650));
  controller.abort();
  await watching;

  assert.equal(watchCalls, 2);
});

test("shared watch loop survives a failing error callback", async (context) => {
  const store = new MemoryObjectStore();
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const originalWatch = store.watch.bind(store);
  const failedEvents: AsyncIterable<StoreChange> = {
    [Symbol.asyncIterator]() {
      return { async next(): Promise<IteratorResult<StoreChange>> { throw new Error("watch disconnected"); } };
    },
  };
  store.watch = async (options) => ({ ...await originalWatch(options), events: failedEvents });
  const controller = new AbortController();
  const logged: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { logged.push(args); });

  await runWatchLoop(store, { resource, includeInitialState: true }, controller.signal, {
    onInitial: () => undefined,
    onChange: () => undefined,
    onError: () => { controller.abort(); throw new Error("error reporter failed"); },
  });

  assert.equal(logged.length, 1);
  assert.equal(logged[0]?.[0], "watch loop error handler failed");
  assert.match(String(logged[0]?.[1]), /error reporter failed/);
});

test("shared watch loop stops initial delivery when cancellation arrives between changes", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const controller = new AbortController();
  const first = change("first", "1");
  const second = change("second", "2");
  const initial = [first, second];
  Object.defineProperty(initial, Symbol.iterator, {
    value: function* () {
      yield first;
      controller.abort();
      yield second;
    },
  });
  let delivered = 0;
  let closed = false;
  const events: AsyncIterable<StoreWatchEvent> = { async *[Symbol.asyncIterator]() {} };

  await runWatchLoop(watchStore(subscription(initial, events, () => { closed = true; })), { resource, includeInitialState: false }, controller.signal, {
    onChange: () => { delivered += 1; },
    onError: (error) => { throw error; },
  });

  assert.equal(delivered, 1);
  assert.equal(closed, true);
});

test("shared watch loop skips bookmarks and stops event delivery after cancellation", async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps");
  assert.ok(resource);
  const controller = new AbortController();
  const first = change("first", "1");
  const second = change("second", "2");
  async function* events(): AsyncGenerator<StoreWatchEvent> {
    yield { type: "BOOKMARK", revision: "1" };
    yield first;
    controller.abort();
    yield second;
  }
  let delivered = 0;
  let closed = false;

  await runWatchLoop(watchStore(subscription([], events(), () => { closed = true; })), { resource, includeInitialState: false }, controller.signal, {
    onChange: () => { delivered += 1; },
    onError: (error) => { throw error; },
  });

  assert.equal(delivered, 1);
  assert.equal(closed, true);
});
