import assert from "node:assert/strict";
import { createServer } from "node:net";
import test from "node:test";
import { mockNodeInterfaces } from "../helpers/node-interfaces.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { KubernetesServiceProxy, ServiceHealthCheckServer, parseIpCidr, topologyPreferredTargets, trafficPolicyTargets } from "../../src/node/service-proxy.js";

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test("Service health checks reflect proxy health and distinct ready local endpoints", async (context) => {
  mockNodeInterfaces(context);
  const port = await freePort();
  let nextPort = await freePort();
  while (nextPort === port) nextPort = await freePort();
  const server = new ServiceHealthCheckServer([parseIpCidr("127.0.0.1/32")!]);
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "ns" },
    spec: { type: "LoadBalancer", externalTrafficPolicy: "Local", healthCheckNodePort: port } };
  const slice = (name: string, endpoints: unknown[]): KubernetesObject => ({ apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name, namespace: "ns", labels: { "kubernetes.io/service-name": "web" } }, endpoints });
  const slices = [
    slice("ipv4", [{ nodeName: "worker", addresses: ["10.0.0.1"], targetRef: { uid: "one" } },
      { nodeName: "worker", addresses: ["10.0.0.2"], targetRef: { uid: "two" } },
      { nodeName: "other", addresses: ["10.0.0.3"] }, { nodeName: "worker", addresses: ["10.0.0.4"], conditions: { ready: false } }]),
    slice("ipv6", [{ nodeName: "worker", addresses: ["2001:db8::1"], targetRef: { uid: "one" } }]),
    { ...slice("other", []), metadata: { namespace: "other", labels: { "kubernetes.io/service-name": "web" } },
      get endpoints() { return assert.fail("unrelated endpoints should not be scanned"); } },
  ];
  const health = (target: number) => fetch(`http://127.0.0.1:${target}/healthz`);
  try {
    await server.sync([service], slices, "worker");
    let response = await health(port);
    assert.equal(response.status, 503);
    assert.equal(response.headers.get("x-load-balancing-endpoint-weight"), "2");
    assert.deepEqual(await response.json(), { service: { namespace: "ns", name: "web" }, localEndpoints: 2, serviceProxyHealthy: false });
    server.setProxyHealthy(true);
    response = await health(port);
    assert.equal(response.status, 200); await response.text();
    await server.sync([service], [], "worker");
    response = await health(port);
    assert.equal(response.status, 503); await response.text();
    await server.sync([{ ...service, spec: { ...service.spec, healthCheckNodePort: nextPort } }], slices, "worker");
    response = await health(nextPort);
    assert.equal(response.status, 200); await response.text();
    const unassigned = { ...service, metadata: { ...service.metadata, labels: { "service.kubernetes.io/service-proxy-name": "other" } } };
    const unused = { ...slice("unused", []), get metadata() { return assert.fail("no health checks remain"); } };
    await server.sync([unassigned], [unused], "worker");
    await assert.rejects(health(nextPort));
  } finally { await server.stop(); }
});

test("traffic policy prefers complete topology hints and falls back to serving terminating endpoints", () => {
  const local = { address: "10.0.0.1", port: 80, nodeName: "worker", nodeHints: ["worker"], topologyHints: ["zone-a"] };
  const remote = { address: "10.0.0.2", port: 80, nodeName: "other", nodeHints: ["other"], topologyHints: ["zone-b"] };
  const partial = { address: "10.0.0.3", port: 80, nodeName: "other" };
  assert.deepEqual(topologyPreferredTargets([local, remote], "worker", "zone-b"), [local]);
  assert.deepEqual(topologyPreferredTargets([local, remote], "missing", "zone-b"), [remote]);
  assert.deepEqual(topologyPreferredTargets([local, partial], "worker", "zone-a"), [local, partial]);
  assert.deepEqual(trafficPolicyTargets({ ready: [], serving: [local, remote], terminatingServing: [local, remote] }, "worker", undefined),
    { cluster: [local, remote], local: [local] });
});

test("Service proxy retries synchronization and relists expired watches", { timeout: 10_000 }, async () => {
  const stop = new AbortController(), errors: unknown[] = [], queries: Record<string, string>[] = [];
  const seen: number[] = [];
  let syncs = 0, serviceLists = 0, serviceWatches = 0, stopped = false;
  let ready!: () => void;
  const relisted = new Promise<void>((resolve) => { ready = resolve; });
  const api = {
    async list(path: string) {
      if (new URL(path, "http://localhost").pathname === "/api/v1/services") serviceLists++;
      return { items: [], metadata: { resourceVersion: String(serviceLists + 10) } };
    },
    async get() { throw new KubernetesApiError(404, "NotFound", "node is not registered"); },
    async *watch(path: string, query: Record<string, string>, signal: AbortSignal) {
      if (path === "/api/v1/services") {
        queries.push(query);
        if (++serviceWatches === 1) {
          yield { type: "MODIFIED", object: { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default", resourceVersion: "12" } } };
          throw new KubernetesApiError(410, "Expired", "watch expired");
        }
        ready();
      }
      if (!signal.aborted) await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
    },
  } as unknown as KubernetesApiClient;
  const proxy = new KubernetesServiceProxy(api, {
    async sync(services, _slices, _node, _zone, _signal, addresses) {
      syncs++;
      assert.deepEqual(addresses, []);
      seen.push(services.length);
      if (syncs === 1 || syncs === 3) throw new Error("temporary sync failure");
    },
    async stop() { stopped = true; },
  }, { nodeName: "worker", minSyncPeriodMs: 1, onError: (error) => errors.push(error) });
  const running = proxy.run(stop.signal);
  try {
    await relisted;
    while (errors.length < 2 || syncs < 4) await new Promise((resolve) => setTimeout(resolve, 5));
    assert.equal(errors.length, 2);
    assert.equal(queries[0]?.resourceVersion, "12");
    assert.equal(queries[1]?.resourceVersion, "13");
    assert.equal(serviceLists, 3);
    assert.equal(seen.at(-1), 0);
  } finally {
    stop.abort(); await running; await proxy.stop();
  }
  assert.equal(stopped, true);
});
