import assert from "node:assert/strict";
import { createServer, type ServerResponse } from "node:http";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { ResourceMetricsHandler } from "../src/server/resource-metrics-handler.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("resource metrics aggregate node samples, cache requests and filter Pod containers", async (context) => {
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  let sampleTime = "2024-01-01T00:00:00Z", cumulative = "1000000000", requests = 0, unavailable = false;
  const server = createServer((request, response) => {
    requests++;
    assert.equal(request.url, "/stats/summary?only_cpu_and_memory=true");
    assert.equal(request.headers.authorization, "Bearer local-metrics-token");
    if (unavailable) { response.writeHead(503).end(); return; }
    const cpu = { time: sampleTime, usageCoreNanoSeconds: cumulative, usageNanoCores: "25" };
    const memory = { time: sampleTime, workingSetBytes: "1024" };
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify({ node: { startTime: "2023-01-01T00:00:00Z", cpu, memory }, pods: [{
      podRef: { uid: "pod-uid", namespace: "default", name: "web" }, containers: [
        { name: "app", startTime: "2023-01-01T00:00:00Z", cpu, memory },
        { name: "finished", cpu, memory },
      ],
    }] }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const nodeMetrics = registry.getByPlural("nodes", "metrics.k8s.io", "v1beta1")!;
  const podMetrics = registry.getByPlural("pods", "metrics.k8s.io", "v1beta1")!;
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node-1", uid: "node-uid", labels: { zone: "a" } },
    status: { addresses: [{ type: "InternalIP", address: "127.0.0.1" }], daemonEndpoints: { kubeletEndpoint: { Port: address.port } } } };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "pod-uid", labels: { app: "web" } },
    spec: { nodeName: "node-1" }, status: { containerStatuses: [{ name: "app", state: { running: {} } },
      { name: "finished", state: { terminated: { exitCode: 0 } } }] } };
  const results: unknown[] = [];
  const handler = new ResourceMetricsHandler({ store, registry, nodeStreamScheme: "http", nodeStreamPreferredAddressTypes: ["Hostname", "InternalIP"],
    nodeStreamBearerToken: "local-metrics-token", sendJson: (_response, status, value) => { assert.equal(status, 200); results.push(value); } });
  const response = {} as ServerResponse;
  try {
    await store.create(nodes, node);
    await store.create(pods, pod);
    await Promise.all([
      handler.handleMetricsResource(response, new URL("http://localhost/"), {}, nodeMetrics, "GET"),
      handler.handleMetricsResource(response, new URL("http://localhost/?labelSelector=app%3Dweb"), { namespace: "default" }, podMetrics, "GET"),
    ]);
    assert.equal(requests, 1);
    const metrics = await handler.podMetricsFor([pod]);
    assert.deepEqual(metrics.get("default/web")?.containers, [{ name: "app", usage: { cpu: "25n", memory: "1024" } }]);
    assert.equal(results.length, 2);
    now += 6000;
    sampleTime = "2024-01-01T00:00:10Z";
    cumulative = "2000000000";
    const updated = await handler.podMetricsFor([pod]);
    assert.deepEqual(updated.get("default/web")?.containers, [{ name: "app", usage: { cpu: "100000000n", memory: "1024" } }]);
    assert.equal(updated.get("default/web")?.window, "10s");
    assert.equal(requests, 2);
    await assert.rejects(handler.handleMetricsResource(response, new URL("http://localhost/"), {}, podMetrics, "POST"));
    await assert.rejects(handler.handleMetricsResource(response, new URL("http://localhost/?watch=true"), {}, podMetrics, "GET"));
    now += 6000;
    unavailable = true;
    assert.equal((await handler.podMetricsFor([pod])).size, 0);
    await assert.rejects(handler.handleMetricsResource(response, new URL("http://localhost/"), { namespace: "default", name: "web" }, podMetrics, "GET"));
  } finally {
    await store.close();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});
