// Compare one watch per namespace in storage with one HTTP watch per Node, as used by the service proxy.
import assert from "node:assert/strict";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";

const { values } = parseArgs({ options: {
  http: { type: "boolean", default: false },
  watchers: { type: "string" }, batches: { type: "string", default: "9" }, build: { type: "string" },
} });
const watchers = Number(values.watchers ?? (values.http ? 100 : 5000)), batches = Number(values.batches);
for (const n of [watchers, batches]) {
  assert.ok(Number.isSafeInteger(n) && n > 0);
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = file => import(new URL(file + (values.build ? ".js" : ".ts"), root));
const { ResourceRegistry } = await load("api/resources");
const { MemoryObjectStore } = await load("storage/memory-object-store");
const registry = new ResourceRegistry(), store = new MemoryObjectStore();
const resource = registry.getByPlural(values.http ? "nodes" : "pods");
const metadata = i => values.http ? { name: "node-" + i } : { name: "app", namespace: "ns-" + i };
const object = (i, batch) => ({
  apiVersion: "v1", kind: resource.kind, metadata: metadata(i),
  spec: values.http ? {} : { containers: [{ name: "app", image: "example" }] },
  status: { phase: batch % 2 === 0 ? "Running" : "Pending" },
});
const readers = [], controller = new AbortController();
let server;
async function open(i) {
  if (!server) {
    const watch = await store.watch({ resource, namespace: metadata(i).namespace, includeInitialState: false, sharedEvents: true });
    return watch.events[Symbol.asyncIterator]();
  }
  const query = new URLSearchParams({ watch: "true", fieldSelector: "metadata.name=" + metadata(i).name });
  const response = await fetch(`http://127.0.0.1:${server.address.port}/api/v1/nodes?${query}`, {
    headers: { authorization: "Bearer benchmark" }, signal: controller.signal,
  });
  assert.equal(response.status, 200);
  const lines = createInterface({ input: Readable.fromWeb(response.body) });
  const events = lines[Symbol.asyncIterator]();
  const first = JSON.parse((await events.next()).value);
  assert.equal(first.type, "ADDED");
  assert.equal(first.object.metadata.name, metadata(i).name);
  return events;
}

try {
  for (let i = 0; i < watchers; i++) {
    await store.create(resource, object(i, 0));
  }
  if (values.http) {
    const { KubeApiServer } = await load("server/kube-api-server");
    server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "benchmark",
      shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
    await server.listen();
  }
  for (let i = 0; i < watchers; i++) {
    readers.push(await open(i));
  }
  const samples = [], cpuSamples = [];
  for (let batch = 1; batch <= batches + 2; batch++) {
    if (batch === 3) {
      global.gc?.();
    }
    const writes = readers.map((_, i) => object(i, batch));
    const cpu = process.cpuUsage(), start = performance.now();
    const versions = [];
    for (const write of writes) {
      versions.push((await store.update(resource, write)).metadata.resourceVersion);
    }
    const results = await Promise.all(readers.map(reader => reader.next()));
    if (batch > 2) {
      samples.push(performance.now() - start);
      const used = process.cpuUsage(cpu);
      cpuSamples.push((used.user + used.system) / 1000);
    }
    for (const [i, result] of results.entries()) {
      assert.equal(result.done, false);
      const event = values.http ? JSON.parse(result.value) : result.value;
      assert.equal(event.type, "MODIFIED");
      assert.equal(event.object.metadata.name, writes[i].metadata.name);
      assert.equal(event.object.metadata.namespace, writes[i].metadata.namespace);
      assert.equal(event.object.metadata.resourceVersion, versions[i]);
    }
    assert.equal(store.watchMetrics().overflows, 0);
  }
  const percentile = (values, p) => +values.sort((a, b) => a - b)[Math.ceil(p * batches) - 1].toFixed(3);
  console.log(JSON.stringify({ http: values.http, watchers, writesPerBatch: watchers, batches,
    p50Ms: percentile(samples, 0.5), p95Ms: percentile(samples, 0.95), p50CpuMs: percentile(cpuSamples, 0.5) }));
} finally {
  controller.abort();
  await server?.close();
  await store.close();
}
