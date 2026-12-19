import assert from "node:assert/strict";
import test from "node:test";
import type { IncomingMessage, ServerResponse } from "node:http";
import { initializeApiServiceStatus } from "../src/api/api-service-status.js";
import { ResourceRegistry } from "../src/api/resources.js";
import { ApiServiceProxy } from "../src/server/api-service-proxy.js";
import { legacyResourcesToDiscovery, remoteVersionDiscovery } from "../src/server/aggregated-discovery.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("APIService backend discovery resolves ready EndpointSlice targets", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const endpointSlices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
  assert.ok(services);
  assert.ok(endpointSlices);

  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: services.apiVersion,
    kind: services.kind,
    metadata: { name: "metrics", namespace: "monitoring" },
    spec: { ports: [{ name: "https", port: 443, targetPort: 8443 }] },
  });
  await store.create(endpointSlices, {
    apiVersion: endpointSlices.apiVersion,
    kind: endpointSlices.kind,
    metadata: {
      name: "metrics-1",
      namespace: "monitoring",
      labels: { "kubernetes.io/service-name": "metrics" },
    },
    ports: [{ name: "https", port: 8443 }],
    endpoints: [{ addresses: ["10.0.0.5"], conditions: { ready: true } }],
  });

  const proxy = new ApiServiceProxy(store, registry);
  const target = await proxy.backendTarget({
    apiVersion: "apiregistration.k8s.io/v1",
    kind: "APIService",
    metadata: { name: "v1.metrics.example.com" },
    spec: {
      group: "metrics.example.com",
      version: "v1",
      service: { name: "metrics", namespace: "monitoring", port: 443 },
      insecureSkipTLSVerify: false,
    },
  });

  assert.equal(target.hostname, "10.0.0.5");
  assert.equal(target.port, 8443);
  assert.equal(target.servername, "metrics.monitoring.svc");
  assert.equal(target.rejectUnauthorized, true);
});

test("local APIService checks follow the registered group versions", async () => {
  const registry = new ResourceRegistry();
  const proxy = new ApiServiceProxy(new MemoryObjectStore(), registry);
  const result = await proxy.checkApiService({
    apiVersion: "apiregistration.k8s.io/v1",
    kind: "APIService",
    metadata: { name: "v1.apps" },
    spec: { group: "apps", version: "v1" },
  });

  assert.deepEqual(result, { available: true, reason: "Local", message: "Local APIServices are always available" });
});

test("remote APIService requests wait for availability and local services start available", async (context) => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;
  const service = { apiVersion: resource.apiVersion, kind: resource.kind, metadata: { name: "v1.example.com" },
    spec: { group: "example.com", version: "v1", service: { name: "backend", namespace: "default" } } };
  initializeApiServiceStatus(resource, service);
  assert.deepEqual((service as { status?: unknown }).status, {});
  const proxy = new ApiServiceProxy(new MemoryObjectStore(), registry);
  const target = context.mock.method(proxy, "backendTarget", async () => { throw new Error("backend reached"); });
  const failures: string[] = [];
  const sendFailure = (_response: ServerResponse, message: string): void => { failures.push(message); };
  const identity = { username: "test", groups: [] };
  await proxy.proxyRequest({} as IncomingMessage, {} as ServerResponse, "/apis/example.com/v1", identity, service, sendFailure);
  assert.equal(target.mock.callCount(), 0);
  assert.deepEqual(failures, ["service unavailable"]);
  const available = { ...service, status: { conditions: [{ type: "Available", status: "True" }] } };
  await proxy.proxyRequest({} as IncomingMessage, {} as ServerResponse, "/apis/example.com/v1", identity, available, sendFailure);
  assert.equal(target.mock.callCount(), 1);
  assert.equal(failures[1], "backend reached");
  const local = { ...service, spec: { group: "example.com", version: "v1" } };
  initializeApiServiceStatus(resource, local);
  assert.equal((local as { status?: { conditions: Array<{ reason: string }> } }).status?.conditions[0]?.reason, "Local");
});

test("legacy discovery preserves subresources and checks scope", () => {
  const resources = legacyResourcesToDiscovery([
    { name: "widgets", namespaced: true, kind: "Widget", verbs: ["get"], singularName: "widget" },
    { name: "widgets/status", namespaced: true, kind: "Widget", verbs: ["update"] },
  ]);
  assert.equal(resources?.[0]?.scope, "Namespaced");
  assert.deepEqual(resources?.[0]?.subresources, [{ subresource: "status", verbs: ["update"],
    responseKind: { group: "", version: "", kind: "Widget" } }]);
  assert.equal(legacyResourcesToDiscovery([{ name: "widgets", namespaced: true }, { name: "widgets/status" }]), undefined);
  assert.equal(remoteVersionDiscovery({ kind: "APIGroupDiscoveryList", items: [] }, "example.com", "v1"), undefined);
});

test("remote discovery falls back to legacy and retains stale resources after failure", async (context) => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;
  const store = new MemoryObjectStore();
  await store.create(services, { apiVersion: services.apiVersion, kind: services.kind,
    metadata: { name: "v1.example.com" }, spec: { group: "example.com", version: "v1" } });
  const proxy = new ApiServiceProxy(store, registry);
  context.mock.method(proxy, "backendTarget", async () => ({ hostname: "localhost", port: 443,
    servername: "localhost", host: "localhost", rejectUnauthorized: true }));
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  let failed = false;
  const paths: string[] = [];
  context.mock.method(proxy, "requestBody", async (_target, path) => {
    paths.push(path);
    if (failed) return { statusCode: 503, body: Buffer.alloc(0) };
    if (path === "/apis") return { statusCode: 404, body: Buffer.alloc(0) };
    return { statusCode: 200, body: Buffer.from(JSON.stringify({ groupVersion: "example.com/v1",
      resources: [{ name: "widgets", namespaced: true, kind: "Widget", verbs: ["get"] }] })) };
  });
  const current = await proxy.aggregatedRemoteVersion("example.com", "v1");
  assert.equal(current.freshness, "Current");
  assert.deepEqual(paths, ["/apis", "/apis/example.com/v1"]);
  await proxy.aggregatedRemoteVersion("example.com", "v1");
  assert.equal(paths.length, 2);
  failed = true;
  now += 61_000;
  const stale = await proxy.aggregatedRemoteVersion("example.com", "v1");
  assert.equal(stale.freshness, "Stale");
  assert.deepEqual(stale.resources, current.resources);
});

test("native aggregated discovery is shared across concurrent requests", async (context) => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;
  const store = new MemoryObjectStore();
  await store.create(services, { apiVersion: services.apiVersion, kind: services.kind,
    metadata: { name: "v1.example.com" }, spec: { group: "example.com", version: "v1" } });
  const proxy = new ApiServiceProxy(store, registry);
  context.mock.method(proxy, "backendTarget", async () => ({ hostname: "localhost", port: 443,
    servername: "localhost", host: "localhost", rejectUnauthorized: true }));
  const version = { version: "v1", freshness: "Current", resources: [{ resource: "widgets", scope: "Namespaced" }] };
  const requests = context.mock.method(proxy, "requestBody", async () => ({ statusCode: 200,
    contentType: "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
    body: Buffer.from(JSON.stringify({ kind: "APIGroupDiscoveryList", items: [{ metadata: { name: "example.com" }, versions: [version] }] })) }));
  const results = await Promise.all([proxy.aggregatedRemoteVersion("example.com", "v1"), proxy.aggregatedRemoteVersion("example.com", "v1")]);
  assert.deepEqual(results, [version, version]);
  assert.equal(requests.mock.callCount(), 1);
});
