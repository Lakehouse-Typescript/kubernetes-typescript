import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { parseArgs } from "node:util";
import { ClusterDnsServer } from "../src/node/cluster-dns-server.ts";
import { KubernetesApiClient } from "../src/node/kubernetes-api-client.ts";

const { values } = parseArgs({ options: {
  pods: { type: "string", default: "10000" },
  bytes: { type: "string", default: "4096" },
} });
const pods = Number(values.pods), bytes = Number(values.bytes);
if (!Number.isSafeInteger(pods) || pods < 1 || pods > 65536 || !Number.isSafeInteger(bytes) || bytes < 0) {
  throw new Error("Use 1 to 65536 Pods and a nonnegative payload size");
}
if (!global.gc) throw new Error("Run with --expose-gc");

const payload = "x".repeat(bytes);
const ip = (i) => `10.1.${i >> 8}.${i & 255}`;
let requests = 0, largestPage = 0;
// Serve the same Pod data to both revisions without keeping a second cluster in memory.
const server = createServer(async (request, response) => {
  const { searchParams } = new URL(request.url, "http://localhost");
  const start = Number(searchParams.get("continue"));
  const end = Math.min(pods, start + Number(searchParams.get("limit") ?? pods));
  requests++;
  largestPage = Math.max(largestPage, end - start);
  response.setHeader("content-type", "application/json");
  const metadata = { resourceVersion: "42", continue: end < pods ? String(end) : "" };
  response.write('{"metadata":' + JSON.stringify(metadata) + ',"items":[');
  for (let i = start; i < end; i++) {
    const pod = { apiVersion: "v1", kind: "Pod", metadata: { namespace: "default", name: `pod-${i}` },
      spec: { containers: [{ name: "app", env: [{ name: "DATA", value: payload }] }] },
      status: { podIP: ip(i), podIPs: [{ ip: ip(i) }] } };
    if (!response.write((i === start ? "" : ",") + JSON.stringify(pod))) await once(response, "drain");
  }
  response.end("]}");
});
server.listen(0, "127.0.0.1");
await once(server, "listening");
const client = new KubernetesApiClient(`http://127.0.0.1:${server.address().port}`, "benchmark", 120_000);
const dns = new ClusterDnsServer(client, { bindAddresses: ["127.0.0.1"], podMode: "verified" });
const path = "/api/v1/pods";
try {
  await client.list(path + "?limit=1");
  requests = largestPage = 0;
  global.gc();
  global.gc();
  const before = process.memoryUsage().heapUsed;
  const start = performance.now();
  const revision = await dns.refreshCache(path, dns.pods);
  const elapsedMs = performance.now() - start;
  assert.equal(revision, "42");
  assert.equal(dns.pods.size, pods);
  for (let i = 0; i < pods; i++) assert.ok(dns.clientAccess.allows(ip(i)));
  await new Promise((resolve) => setImmediate(resolve));
  global.gc();
  global.gc();
  console.log(JSON.stringify({ pods, bytes, requests, largestPage, elapsedMs: +elapsedMs.toFixed(1),
    retainedHeapMiB: +((process.memoryUsage().heapUsed - before) / 1048576).toFixed(2) }));
} finally {
  dns.close();
  server.close();
}
