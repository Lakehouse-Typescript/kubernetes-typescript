import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as yieldToEventLoop } from "node:timers/promises";
import { ResourceRegistry } from "../../src/api/resources.js";
import { KubernetesServiceEndpoints } from "../../src/cluster/kubernetes-service-endpoints.js";
import { ApiPriorityAndFairness } from "../../src/server/api-priority-and-fairness.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { runWatchLoop } from "../../src/storage/watch-loop.js";

function gate() {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => { open = resolve; });
  return { promise, open };
}

test("aborting a watch opening closes a late subscription", { timeout: 5_000 }, async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const watch = store.watch.bind(store);
  const pending = gate();
  let closed = false;
  store.watch = async (options) => {
    await pending.promise;
    const subscription = await watch({ ...options, signal: undefined });
    const close = subscription.close;
    subscription.close = () => { closed = true; close(); };
    return subscription;
  };
  const stop = new AbortController();
  const loop = runWatchLoop(store, { resource: registry.getByPlural("configmaps")!, includeInitialState: false }, stop.signal, {
    onChange: () => {}, onError: (error) => assert.fail(String(error)),
  });
  stop.abort();
  await loop;
  pending.open();
  await yieldToEventLoop();
  assert.equal(closed, true);
  await store.close();
});

test("APF closes while storage is still opening watches", { timeout: 5_000 }, async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const watch = store.watch.bind(store);
  const pending = gate();
  let closed = 0;
  store.watch = async (options) => {
    await pending.promise;
    const subscription = await watch({ ...options, signal: undefined });
    const close = subscription.close;
    subscription.close = () => { closed++; close(); };
    return subscription;
  };
  const apf = new ApiPriorityAndFairness(store, registry);
  await apf.initialize();
  await apf.close();
  pending.open();
  await yieldToEventLoop();
  assert.equal(closed, 2);
  await store.close();
});

test("API endpoint cleanup finishes when storage stops responding", { timeout: 5_000 }, async () => {
  const store = new MemoryObjectStore();
  const endpoints = new KubernetesServiceEndpoints(store, new ResourceRegistry(), "127.0.0.1", 6443);
  await endpoints.start();
  const pending = gate();
  const get = store.get.bind(store);
  store.get = async (...args) => { await pending.promise; return get(...args); };
  const stop = new AbortController();
  const timer = setTimeout(() => stop.abort(), 20);
  try {
    await endpoints.close(stop.signal);
  } finally {
    clearTimeout(timer);
    pending.open();
    await store.close();
  }
});

test("a disconnected list client cancels its pending storage page", { timeout: 10_000 }, async () => {
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "test",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const entered = gate(), canceled = gate();
  const listPage = store.listPage.bind(store);
  store.listPage = async (resource, namespace, options) => {
    if (resource.plural !== "configmaps") return listPage(resource, namespace, options);
    assert.ok(options.signal);
    entered.open();
    return new Promise((_resolve, reject) => {
      options.signal!.addEventListener("abort", () => { canceled.open(); reject(options.signal!.reason); }, { once: true });
    });
  };
  const client = new AbortController();
  const request = fetch(`http://127.0.0.1:${port}/api/v1/namespaces/default/configmaps?limit=1`, {
    headers: { authorization: "Bearer test" }, signal: client.signal,
  }).catch(() => undefined);
  try {
    await entered.promise;
    client.abort();
    await canceled.promise;
    await request;
  } finally {
    client.abort();
    await server.close();
    await store.close();
  }
});
