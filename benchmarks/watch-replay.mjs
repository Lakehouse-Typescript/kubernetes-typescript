// Compare filtered and unrestricted HTTP watches with a paginated snapshot under churn.
import assert from "node:assert/strict";
import { monitorEventLoopDelay } from "node:perf_hooks";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { setImmediate } from "node:timers/promises";
import { parseArgs } from "node:util";
import { ResourceRegistry } from "../src/api/resources.ts";
import { KubeApiServer } from "../src/server/kube-api-server.ts";
import { MemoryObjectStore } from "../src/storage/memory-object-store.ts";

const { values } = parseArgs({ options: {
  objects: { type: "string", default: "12000" },
  changes: { type: "string", default: "18000" },
  cycles: { type: "string", default: "1" },
} });
const [objects, changes, cycles] = [values.objects, values.changes, values.cycles].map(Number);
for (const value of [objects, changes, cycles]) assert.ok(Number.isSafeInteger(value) && value > 0);
assert.equal(changes % 3, 0, "each change group updates, deletes and recreates one ConfigMap");
const registry = new ResourceRegistry();
const resource = registry.getByPlural("configmaps");
const store = new MemoryObjectStore(100_000);
const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "local",
  shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
const headers = { authorization: "Bearer local" };
const delay = monitorEventLoopDelay();
const selector = "labelSelector=bench%3Dreplay";
const map = (name, value) => ({
  apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default", labels: { bench: "replay" } },
  data: { value },
});

async function readWatch(response, count) {
  assert.equal(response.status, 200);
  const body = Readable.fromWeb(response.body);
  const events = [];
  try {
    for await (const line of createInterface({ input: body })) {
      const { type, object } = JSON.parse(line);
      assert.notEqual(type, "ERROR", object.message);
      events.push([type, object.metadata.name, object.metadata.resourceVersion, object.data.value]);
      if (events.length === count) return events;
    }
    assert.fail(`stream closed after ${events.length} of ${count} events`);
  } finally {
    body.destroy();
  }
}

async function runCycle(base, cycle) {
  const signal = AbortSignal.timeout(120_000);
  const list = async (token = "") => {
    const response = await fetch(`${base}?${selector}&limit=500&continue=${encodeURIComponent(token)}`, { headers, signal });
    assert.equal(response.status, 200);
    return response.json();
  };
  let page = await list();
  const revision = page.metadata.resourceVersion;
  const openPair = () => Promise.all(["", "&" + selector].map((filter) =>
    fetch(`${base}?watch=true&resourceVersion=${revision}${filter}`, { headers, signal })));
  const live = await openPair();
  const expected = [];
  const mutate = async () => {
    for (let i = 0; i < changes / 3; i++) {
      const name = `map-${i % objects}`;
      const update = await store.update(resource, map(name, `updated-${cycle}-${i}`));
      const removed = await store.delete(resource, "default", name);
      const created = await store.create(resource, map(name, `created-${cycle}-${i}`));
      for (const [type, item] of [["MODIFIED", update], ["DELETED", removed], ["ADDED", created]]) {
        expected.push([type, name, item.metadata.resourceVersion, item.data.value]);
      }
      if (i % 64 === 0) await setImmediate();
    }
  };
  const [all, filtered] = await Promise.all([...live.map((response) => readWatch(response, changes)), mutate()]);
  assert.deepEqual(all, expected);
  assert.deepEqual(filtered, expected);

  const seen = new Set();
  while (true) {
    assert.equal(page.metadata.resourceVersion, revision);
    for (const item of page.items) {
      assert.equal(item.metadata.resourceVersion, versions.get(item.metadata.name));
      seen.add(item.metadata.name);
    }
    if (!page.metadata.continue) break;
    page = await list(page.metadata.continue);
  }
  assert.equal(seen.size, objects);
  for (const [type, name, version] of expected) if (type === "ADDED") versions.set(name, version);

  const start = performance.now();
  const replay = await openPair();
  const marker = await store.update(resource, map("map-0", `handoff-${cycle}`));
  versions.set("map-0", marker.metadata.resourceVersion);
  expected.push(["MODIFIED", "map-0", marker.metadata.resourceVersion, marker.data.value]);
  const results = await Promise.all(replay.map((response) => readWatch(response, expected.length)));
  const elapsed = performance.now() - start;
  for (const events of results) assert.deepEqual(events, expected);
  return Math.round(elapsed);
}

const versions = new Map();
try {
  await server.listen();
  const base = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`;
  for (let i = 0; i < objects; i++) {
    const item = await store.create(resource, map(`map-${i}`, "initial"));
    versions.set(item.metadata.name, item.metadata.resourceVersion);
  }
  delay.enable();
  for (let cycle = 1; cycle <= cycles; cycle++) {
    delay.reset();
    const replayMs = await runCycle(base, cycle);
    await setImmediate();
    global.gc?.();
    const { heapUsed, rss } = process.memoryUsage();
    console.log(JSON.stringify({ cycle, objects, changes, replayMs, heapUsed, rss,
      loopDelayP99Ms: delay.percentile(99) / 1e6, ...store.watchMetrics() }));
  }
} finally {
  delay.disable();
  await server.close();
  await store.close();
}
