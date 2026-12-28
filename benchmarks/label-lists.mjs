import assert from "node:assert/strict";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "30000" },
  buckets: { type: "string", default: "1000" },
  iterations: { type: "string", default: "100" },
  limit: { type: "string", default: "64" },
  http: { type: "boolean", default: false },
  build: { type: "string" },
} });
const count = Number(values.pods), buckets = Number(values.buckets);
const iterations = Number(values.iterations), limit = Number(values.limit);
if (![count, buckets, iterations, limit].every(n => Number.isSafeInteger(n) && n > 0) || buckets > count) {
  throw new Error("Use positive integer sizes with at least one Pod per bucket");
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = file => import(new URL(file + (values.build ? ".js" : ".ts"), root));
const { ResourceRegistry } = await load("api/resources");
const { MemoryObjectStore } = await load("storage/memory-object-store");
const registry = new ResourceRegistry(), store = new MemoryObjectStore(0);
const pods = registry.getByPlural("pods");
const name = i => "pod-" + String(i).padStart(10, "0");
let server;
async function list(bucket) {
  const labelSelector = "app=" + bucket;
  if (!server) return store.listPage(pods, "default", { limit, labelSelector });
  const query = new URLSearchParams({ labelSelector, limit: String(limit) });
  const response = await fetch(`http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/pods?${query}`, {
    headers: { authorization: "Bearer benchmark" },
  });
  assert.equal(response.status, 200);
  const result = await response.json();
  return { items: result.items, more: Boolean(result.metadata.continue) };
}

try {
  for (let i = count - 1; i >= 0; i--) await store.create(pods, {
    apiVersion: "v1", kind: "Pod",
    metadata: { namespace: "default", name: name(i), labels: { app: String(i % buckets) } },
    spec: { containers: [{ name: "app", image: "example" }] }, status: { phase: "Running" },
  });
  if (values.http) {
    const { KubeApiServer } = await load("server/kube-api-server");
    server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "benchmark", shutdownGracePeriodMs: 0 });
    await server.listen();
  }
  const samples = [];
  let returned = 0;
  for (let i = 0; i < iterations + 10; i++) {
    if (i === 10) global.gc?.();
    const bucket = i % buckets;
    const start = performance.now();
    const { items, more } = await list(bucket);
    if (i >= 10) {
      samples.push(performance.now() - start);
      returned += items.length;
    }
    const matches = Math.ceil((count - bucket) / buckets);
    assert.equal(more, matches > limit);
    assert.equal(items.length, Math.min(matches, limit));
    for (const [position, item] of items.entries()) assert.equal(item.metadata.name, name(bucket + position * buckets));
  }
  samples.sort((a, b) => a - b);
  const round = n => +n.toFixed(3);
  console.log(JSON.stringify({ pods: count, buckets, limit, iterations, http: values.http, returned,
    totalMs: round(samples.reduce((sum, ms) => sum + ms, 0)),
    p50Ms: round(samples[Math.ceil(iterations * 0.50) - 1]), p95Ms: round(samples[Math.ceil(iterations * 0.95) - 1]) }));
} finally {
  await server?.close();
  await store.close();
}
