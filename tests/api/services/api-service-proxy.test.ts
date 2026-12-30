import assert from "node:assert/strict";
import test from "node:test";
import type { IncomingMessage, ServerResponse } from "node:http";
import { initializeApiServiceStatus } from "../../../src/api/api-service-status.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { ApiServiceProxy, type ApiServiceBackendTarget } from "../../../src/server/api-service-proxy.js";
import { legacyResourcesToDiscovery, remoteVersionDiscovery } from "../../../src/server/aggregated-discovery.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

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

test("APIService backend discovery skips unusable EndpointSlices and uses legacy Endpoints", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const endpointSlices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
  const endpoints = registry.getByPlural("endpoints");
  assert.ok(services && endpointSlices && endpoints);
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: services.apiVersion,
    kind: services.kind,
    metadata: { name: "metrics", namespace: "monitoring" },
    spec: { ports: [{ name: "https", port: 443, targetPort: "backend" }] },
  });
  await store.create(endpointSlices, {
    apiVersion: endpointSlices.apiVersion,
    kind: endpointSlices.kind,
    metadata: { name: "metrics-other", namespace: "monitoring", labels: { "kubernetes.io/service-name": "other" } },
    ports: [{ name: "backend", port: 8443 }],
    endpoints: [{ addresses: ["10.0.0.1"] }],
  });
  await store.create(endpointSlices, {
    apiVersion: endpointSlices.apiVersion,
    kind: endpointSlices.kind,
    metadata: { name: "metrics-unready", namespace: "monitoring", labels: { "kubernetes.io/service-name": "metrics" } },
    ports: [{ name: "backend", port: 8443 }],
    endpoints: [
      { addresses: ["10.0.0.2"], conditions: { ready: false } },
      { addresses: ["10.0.0.3"], conditions: { terminating: true } },
      { addresses: [] },
    ],
  });
  await store.create(endpoints, {
    apiVersion: endpoints.apiVersion,
    kind: endpoints.kind,
    metadata: { name: "metrics", namespace: "monitoring" },
    subsets: [{ addresses: [{ ip: "10.0.0.9" }], ports: [{ name: "backend", port: 9443 }] }],
  });
  try {
    const target = await new ApiServiceProxy(store, registry).backendTarget({
      apiVersion: "apiregistration.k8s.io/v1",
      kind: "APIService",
      metadata: { name: "v1.metrics.example.com" },
      spec: { group: "metrics.example.com", version: "v1", service: { name: "metrics", namespace: "monitoring", port: 443 } },
    });
    assert.equal(target.hostname, "10.0.0.9");
    assert.equal(target.port, 9443);
    assert.equal(target.servername, "metrics.monitoring.svc");
  } finally {
    await store.close();
  }
});

test("APIService backend discovery validates service references and registry resources", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  assert.ok(services);
  const store = new MemoryObjectStore();
  const proxy = new ApiServiceProxy(store, registry);
  try {
    for (const apiService of [
      { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v1.example.com" } },
      { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v1.example.com" }, spec: { service: null } },
      { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v1.example.com" }, spec: { service: { namespace: "monitoring" } } },
      { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v1.example.com" }, spec: { service: { name: "metrics" } } },
    ]) {
      await assert.rejects(proxy.backendTarget(apiService), /no valid Service reference/);
    }

    const withoutCoreServices = new ApiServiceProxy(store, registry, undefined, undefined, {
      getByPlural: () => undefined,
    } as unknown as ResourceRegistry);
    await assert.rejects(withoutCoreServices.backendTarget({
      apiVersion: "apiregistration.k8s.io/v1",
      kind: "APIService",
      metadata: { name: "v1.example.com" },
      spec: { service: { name: "metrics", namespace: "monitoring" } },
    }), /core Service API is not registered/);

    const baseApiService = {
      apiVersion: "apiregistration.k8s.io/v1",
      kind: "APIService",
      metadata: { name: "v1.example.com" },
      spec: { service: { name: "metrics", namespace: "monitoring" } },
    };
    await assert.rejects(proxy.backendTarget(baseApiService), /backing Service was not found/);

    await store.create(services, {
      apiVersion: services.apiVersion,
      kind: services.kind,
      metadata: { name: "metrics", namespace: "monitoring" },
      spec: { ports: [{ port: 8443 }] },
    });
    await assert.rejects(proxy.backendTarget(baseApiService), /backing Service port was not found/);
  } finally {
    await store.close();
  }
});

test("APIService backend discovery matches numeric EndpointSlice ports and applies TLS settings", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const endpointSlices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
  assert.ok(services && endpointSlices);
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: services.apiVersion,
    kind: services.kind,
    metadata: { name: "metrics", namespace: "monitoring" },
    spec: { ports: [{ port: 443 }] },
  });
  await store.create(endpointSlices, {
    apiVersion: endpointSlices.apiVersion,
    kind: endpointSlices.kind,
    metadata: {
      name: "metrics-1",
      namespace: "monitoring",
      labels: { "kubernetes.io/service-name": "metrics" },
    },
    ports: [{ port: 443 }],
    endpoints: [{ addresses: ["", 7, "10.0.0.8"] }],
  });

  try {
    const target = await new ApiServiceProxy(store, registry).backendTarget({
      apiVersion: "apiregistration.k8s.io/v1",
      kind: "APIService",
      metadata: { name: "v1.metrics.example.com" },
      spec: {
        service: { name: "metrics", namespace: "monitoring", port: 0.5 },
        caBundle: Buffer.from("test-ca").toString("base64"),
        insecureSkipTLSVerify: true,
      },
    });
    assert.equal(target.hostname, "10.0.0.8");
    assert.equal(target.port, 443);
    assert.deepEqual(target.ca, Buffer.from("test-ca"));
    assert.equal(target.rejectUnauthorized, false);
  } finally {
    await store.close();
  }
});

test("APIService group discovery merges priorities and ignores malformed or local versions", async () => {
  const registry = new ResourceRegistry();
  const resource = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1");
  assert.ok(resource);
  const store = new MemoryObjectStore();
  const add = async (name: string, spec: unknown): Promise<void> => {
    await store.create(resource, {
      apiVersion: resource.apiVersion,
      kind: resource.kind,
      metadata: { name },
      spec: spec as Record<string, unknown> | undefined,
    });
  };
  try {
    await add("local-apps", { group: "apps", version: "v1", groupPriorityMinimum: 100, versionPriority: 100 });
    await add("missing-group", { version: "v1" });
    await add("empty-group", { group: "", version: "v1" });
    await add("missing-version", { group: "ignored.example" });
    await add("empty-version", { group: "ignored.example", version: "" });
    await add("external-v1", { group: "external.example", version: "v1", groupPriorityMinimum: 20, versionPriority: 10 });
    await add("external-v1alpha1", { group: "external.example", version: "v1alpha1", groupPriorityMinimum: 10, versionPriority: 10 });
    await add("external-v1alpha2", { group: "external.example", version: "v1alpha2", groupPriorityMinimum: 10, versionPriority: 10 });
    await add("external-v1beta1", { group: "external.example", version: "v1beta1", groupPriorityMinimum: 10, versionPriority: 10 });
    await add("external-v1beta2", { group: "external.example", version: "v1beta2", groupPriorityMinimum: 10, versionPriority: 10 });
    await add("external-v2", { group: "external.example", version: "v2", groupPriorityMinimum: "invalid", versionPriority: 20 });
    await add("external-alpha", { group: "alpha.example", version: "v1", groupPriorityMinimum: 20, versionPriority: 1 });
    await add("external-beta", { group: "beta.example", version: "v1", groupPriorityMinimum: 5, versionPriority: 1 });

    const groups = await new ApiServiceProxy(store, registry).groupsForDiscovery();
    const external = groups.find((group) => group.name === "external.example");
    assert.equal(external?.priority, 20);
    assert.deepEqual(external?.versions.map((version) => version.version), [
      "v2", "v1", "v1beta2", "v1beta1", "v1alpha2", "v1alpha1",
    ]);
    assert.equal(groups.some((group) => group.name === "ignored.example"), false);
    assert.ok(groups.find((group) => group.name === "alpha.example")!.priority >
      groups.find((group) => group.name === "beta.example")!.priority);
    assert.deepEqual(groups.find((group) => group.name === "apps")?.versions.map((version) => version.version), ["v1"]);
  } finally {
    await store.close();
  }
});

test("APIService backend discovery ignores malformed endpoint data", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const endpointSlices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
  const endpoints = registry.getByPlural("endpoints");
  assert.ok(services && endpointSlices && endpoints);
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: services.apiVersion,
    kind: services.kind,
    metadata: { name: "metrics", namespace: "monitoring" },
    spec: { ports: [{ port: 443, targetPort: 8080 }] },
  });
  await store.create(endpointSlices, {
    apiVersion: endpointSlices.apiVersion,
    kind: endpointSlices.kind,
    metadata: { name: "unlabeled", namespace: "monitoring" },
    ports: "invalid",
    endpoints: "invalid",
  });
  await store.create(endpointSlices, {
    apiVersion: endpointSlices.apiVersion,
    kind: endpointSlices.kind,
    metadata: {
      name: "malformed",
      namespace: "monitoring",
      labels: { "kubernetes.io/service-name": "metrics" },
    },
    ports: [{ port: "8080" }],
    endpoints: [
      { conditions: "invalid", addresses: "invalid" },
      { conditions: { ready: false }, addresses: ["10.0.0.7"] },
    ],
  });
  await store.create(endpoints, {
    apiVersion: endpoints.apiVersion,
    kind: endpoints.kind,
    metadata: { name: "metrics", namespace: "monitoring" },
    subsets: "invalid",
  });

  try {
    await assert.rejects(new ApiServiceProxy(store, registry).backendTarget({
      apiVersion: "apiregistration.k8s.io/v1",
      kind: "APIService",
      metadata: { name: "v1.metrics.example.com" },
      spec: { service: { name: "metrics", namespace: "monitoring" } },
    }), /no ready endpoints/);
  } finally {
    await store.close();
  }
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

test("APIService probes handle malformed specs and core group discovery", async (context) => {
  const registry = new ResourceRegistry();
  const proxy = new ApiServiceProxy(new MemoryObjectStore(), registry);
  assert.deepEqual(await proxy.checkApiService({
    apiVersion: "apiregistration.k8s.io/v1",
    kind: "APIService",
    metadata: { name: "malformed" },
    spec: "invalid" as unknown as Record<string, unknown>,
  }), { available: false, reason: "FailedDiscoveryCheck", message: "APIService must declare a version" });
  assert.deepEqual(await proxy.checkApiService({
    apiVersion: "apiregistration.k8s.io/v1",
    kind: "APIService",
    metadata: { name: "local-core-v1" },
    spec: { group: 42, version: "v1", service: null },
  }), { available: true, reason: "Local", message: "Local APIServices are always available" });

  const coreProxy = new ApiServiceProxy(new MemoryObjectStore(), registry);
  context.mock.method(coreProxy, "backendTarget", async () => ({
    hostname: "localhost",
    port: 443,
    servername: "localhost",
    host: "localhost",
    rejectUnauthorized: true,
  }));
  const request = context.mock.method(coreProxy, "requestBody", async (_target: ApiServiceBackendTarget, path: string) => {
    assert.equal(path, "/api/v1");
    return { statusCode: 200, body: Buffer.from(JSON.stringify({ groupVersion: "v1" })) };
  });
  assert.deepEqual(await coreProxy.checkApiService({
    apiVersion: "apiregistration.k8s.io/v1",
    kind: "APIService",
    metadata: { name: "v1.core" },
    spec: { version: "v1", service: { name: "backend", namespace: "default" } },
  }), { available: true, reason: "Passed", message: "all checks passed" });
  assert.equal(request.mock.callCount(), 1);
});

test("APIService probes classify backend configuration and discovery failures", async (context) => {
  const registry = new ResourceRegistry();
  const apiService = { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService",
    metadata: { name: "v1.example.com" }, spec: { group: "example.com", version: "v1", service: { name: "backend", namespace: "default" } } };
  const failures = [
    ["Service port was not found", "ServicePortError"],
    ["Service has no ready endpoints", "MissingEndpoints"],
    ["Service was not found", "ServiceNotFound"],
    ["Service reference is invalid", "ServiceNotFound"],
    ["backend setup failed", "FailedDiscoveryCheck"],
  ] as const;
  for (const [message, reason] of failures) {
    const proxy = new ApiServiceProxy(new MemoryObjectStore(), registry);
    context.mock.method(proxy, "backendTarget", async () => { throw new Error(message); });
    const result = await proxy.checkApiService(apiService);
    assert.equal(result.available, false);
    assert.equal(result.reason, reason);
    assert.equal(result.message, message);
  }

  const untypedProxy = new ApiServiceProxy(new MemoryObjectStore(), registry);
  context.mock.method(untypedProxy, "backendTarget", () => Promise.reject("offline"));
  assert.deepEqual(await untypedProxy.checkApiService(apiService), {
    available: false, reason: "FailedDiscoveryCheck", message: "APIService backing Service is unavailable",
  });

  const failedRequestProxy = new ApiServiceProxy(new MemoryObjectStore(), registry);
  context.mock.method(failedRequestProxy, "backendTarget", async () => ({
    hostname: "localhost", port: 443, servername: "backend.default.svc", host: "backend.default.svc", rejectUnauthorized: true,
  }));
  context.mock.method(failedRequestProxy, "requestBody", async () => { throw new Error("connection reset"); });
  const failedRequest = await failedRequestProxy.checkApiService(apiService);
  assert.equal(failedRequest.available, false);
  assert.equal(failedRequest.reason, "FailedDiscoveryCheck");
  assert.match(failedRequest.message, /connection reset/);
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
  assert.deepEqual(legacyResourcesToDiscovery([{ name: "widgets/status", namespaced: true }]), [{
    resource: "widgets", scope: "Namespaced", responseKind: { group: "", version: "", kind: "" },
    subresources: [{ subresource: "status", verbs: [], responseKind: { group: "", version: "", kind: "" } }],
  }]);
  assert.equal(legacyResourcesToDiscovery([{ name: "widgets", namespaced: true }, { name: "widgets/status" }]), undefined);
  assert.equal(remoteVersionDiscovery({ kind: "APIGroupDiscoveryList", items: [] }, "example.com", "v1"), undefined);
});

test("aggregated discovery conversion validates malformed inputs and preserves optional metadata", () => {
  assert.equal(legacyResourcesToDiscovery({}), undefined);
  assert.equal(legacyResourcesToDiscovery([null]), undefined);
  assert.equal(legacyResourcesToDiscovery([{ name: 7 }]), undefined);
  assert.deepEqual(legacyResourcesToDiscovery([
    { name: "widgets", namespaced: false, group: "example.com", version: "v1", kind: "Widget", verbs: ["list"],
      singularName: "widget", shortNames: ["w"], categories: ["all"] },
    { name: "widgets/status", group: "example.com", version: "v1", kind: "Widget", verbs: ["update"] },
    { name: "widgets/scale", group: "autoscaling", version: "v1", kind: "Scale" },
  ]), [{ resource: "widgets", scope: "Cluster", responseKind: { group: "example.com", version: "v1", kind: "Widget" },
    verbs: ["list"], singularResource: "widget", shortNames: ["w"], categories: ["all"], subresources: [
      { subresource: "status", verbs: ["update"], responseKind: { group: "example.com", version: "v1", kind: "Widget" } },
      { subresource: "scale", verbs: [], responseKind: { group: "autoscaling", version: "v1", kind: "Scale" } },
    ] }]);

  for (const value of [null, {}, { kind: "Other", items: [] }, { kind: "APIGroupDiscoveryList", items: {} }]) {
    assert.equal(remoteVersionDiscovery(value, "example.com", "v1"), undefined);
  }
  const unmatched = { kind: "APIGroupDiscoveryList", items: [null, {},
    { metadata: { name: "other.com" }, versions: [] },
    { metadata: { name: "example.com" }, versions: {} },
    { metadata: { name: "example.com" }, versions: [null, { version: "v2" }, { version: "v1", resources: {} }] },
  ] };
  assert.equal(remoteVersionDiscovery(unmatched, "example.com", "v1"), undefined);
  assert.deepEqual(remoteVersionDiscovery({ kind: "APIGroupDiscoveryList", items: [
    { metadata: { name: "example.com" }, versions: [{ version: "v1" }] },
  ] }, "example.com", "v1"), { version: "v1", resources: [] });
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
  context.mock.method(proxy, "requestBody", async (_target: ApiServiceBackendTarget, path: string) => {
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
