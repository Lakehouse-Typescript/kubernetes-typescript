import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  updates: { type: "string", default: "200" }, pods: { type: "string", default: "64" },
  env: { type: "string", default: "32" }, clients: { type: "string", default: "8" },
  managed: { type: "boolean", default: false }, build: { type: "string" },
} });
const updates = Number(values.updates), podCount = Number(values.pods);
const env = Number(values.env), clients = Number(values.clients);
if (![updates, podCount, clients].every((n) => Number.isSafeInteger(n) && n > 0) ||
  !Number.isSafeInteger(env) || env < 0 || podCount < clients) throw new Error("Use valid workload sizes");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (name) => import(new URL(name + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { KubeApiServer }, { trackUpdateManagedFields }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("server/kube-api-server"), load("api/patch"),
]);
const registry = new ResourceRegistry(), resource = registry.getByPlural("pods");
if (resource === undefined) throw new Error("Pods are required");
const store = new MemoryObjectStore();
const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store,
  bearerToken: "benchmark", shutdownGracePeriodMs: 0 });
const containers = Array.from({ length: 3 }, (_, c) => ({
  name: "container-" + c, image: "example/image",
  env: Array.from({ length: env }, (_, i) => ({ name: "VAR_" + i, value: "value-" + i })),
  resources: { requests: { cpu: "100m", memory: "128Mi" } },
}));

try {
  const template = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "default" },
    spec: { nodeName: "node-0", containers }, status: { phase: "Running" } };
  if (values.managed) trackUpdateManagedFields(undefined, template, resource, "workload");
  for (let i = 0; i < podCount; i++) await store.create(resource, { ...template,
    metadata: { ...template.metadata, name: "pod-" + i, uid: "uid-" + i },
    spec: { ...template.spec, nodeName: "node-" + i % 20 } });
  await server.listen();
  const address = server.address ?? server.server?.address();
  if (address === undefined || address === null || typeof address === "string") throw new Error("The API server did not listen");
  const base = `http://127.0.0.1:${address.port}/api/v1/namespaces/default/pods/`;
  if (global.gc) { global.gc(); global.gc(); }
  const cpu = process.cpuUsage(), start = performance.now(), latencies = [], results = new Array(updates);
  let bytes = 0;
  await Promise.all(Array.from({ length: clients }, async (_, client) => {
    const assigned = Math.ceil((podCount - client) / clients);
    for (let i = client; i < updates; i += clients) {
      const index = client + (Math.floor(i / clients) % assigned) * clients;
      const before = performance.now();
      const response = await fetch(base + "pod-" + index + "/status", { method: "PATCH", headers: {
        authorization: "Bearer benchmark", "content-type": "application/merge-patch+json",
      }, body: JSON.stringify({ status: { phase: "Running", containerStatuses: containers.map((container) => ({
        name: container.name, ready: true, restartCount: i, image: "example/image", imageID: "example/image",
        state: { running: { startedAt: "2026-01-01T00:00:00Z" } },
      })) } }) });
      const body = await response.text();
      if (response.status !== 200) throw new Error(`HTTP ${response.status} ${body.slice(0, 1000)}`);
      const pod = JSON.parse(body);
      if (pod.metadata.name !== "pod-" + index || pod.status?.containerStatuses?.[0]?.restartCount !== i ||
        pod.spec?.containers?.length !== containers.length) throw new Error("Unexpected Pod status");
      bytes += Buffer.byteLength(body);
      results[i] = [pod.metadata.name, i];
      latencies.push(performance.now() - before);
    }
  }));
  const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
  latencies.sort((a, b) => a - b);
  const signature = createHash("sha256").update(JSON.stringify(results)).digest("hex");
  console.log(JSON.stringify({ updates, pods: podCount, env, clients, managed: values.managed, bytes, signature,
    cpuMs: +((used.user + used.system) / 1000).toFixed(2), elapsedMs: +elapsed.toFixed(2),
    p50Ms: +latencies[Math.floor(updates / 2)].toFixed(2), p95Ms: +latencies[Math.ceil(updates * .95) - 1].toFixed(2),
    peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(2) }));
} finally { await server.close(); await store.close(); }
