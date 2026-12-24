// Creates Pods while many clients watch them over HTTP, and reports the time until every client has every event.
import { get } from "node:http";
import { cpus } from "node:os";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";

const { values } = parseArgs({ options: {
  watchers: { type: "string", default: "100" }, changes: { type: "string", default: "200" },
  batches: { type: "string", default: "7" }, dist: { type: "string", default: "../src" },
} });
const [watchers, changes, batches] = [values.watchers, values.changes, values.batches].map(Number);
const extension = values.dist === "../src" ? ".ts" : ".js";
const load = (path) => import((values.dist.startsWith("/") ? "file://" : "") + values.dist + "/" + path + extension);
const { KubeApiServer } = await load("server/kube-api-server");
const { MemoryObjectStore } = await load("storage/memory-object-store");
const { ResourceRegistry } = await load("api/resources");

const pods = new ResourceRegistry().getByPlural("pods"), store = new MemoryObjectStore();
const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "local",
  shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
await server.listen();
const { port } = server.server.address();
let received = 0, expected = 0, finish = () => {};
await Promise.all(Array.from({ length: watchers }, () => new Promise((resolve, reject) => {
  get({ host: "127.0.0.1", port, path: "/api/v1/pods?watch=1", agent: false, headers: { authorization: "Bearer local" } }, (response) => {
    response.on("data", (chunk) => {
      for (const byte of chunk) if (byte === 10) received++;
      if (received >= expected) finish();
    });
    resolve();
  }).on("error", reject);
})));
const env = Array.from({ length: 30 }, (_, index) => ({ name: "NAME_" + index, value: "value " + index }));
const pod = (name) => ({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", labels: { app: "web" } },
  spec: { containers: [{ name: "app", image: "example/app:1", env }] }, status: { phase: "Pending" } });
const samples = [];
for (let batch = 0; batch < batches; batch++) {
  received = 0;
  expected = watchers * changes;
  const complete = new Promise((resolve) => { finish = resolve; });
  const cpu = process.cpuUsage(), startedAt = performance.now();
  for (let index = 0; index < changes; index++) await store.create(pods, pod(`pod-${batch}-${index}`));
  await complete;
  const used = process.cpuUsage(cpu);
  samples.push({ ms: performance.now() - startedAt, cpuMs: (used.user + used.system) / 1_000 });
}
await server.close();
await store.close();
const best = (key) => Math.round(Math.min(...samples.map((sample) => sample[key])) * 10) / 10;
console.log(JSON.stringify({ watchers, changes, batches, node: process.version, cpu: cpus()[0].model, ms: best("ms"), cpuMs: best("cpuMs") }));
process.exit(0);
