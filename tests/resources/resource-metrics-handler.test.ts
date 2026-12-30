import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import http from "node:http";
import { execFile, spawnSync } from "node:child_process";
import { createServer, type ServerResponse } from "node:http";
import { createServer as createSecureServer } from "node:https";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { syncBuiltinESMExports } from "node:module";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ResourceMetricsHandler } from "../../src/server/resource-metrics-handler.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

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

test("resource metrics convert string response chunks into bytes", async () => {
  const originalRequest = http.request;
  const response = new EventEmitter() as import("node:http").IncomingMessage;
  response.statusCode = 200;
  const outgoing = Object.assign(new EventEmitter(), {
    setTimeout: () => outgoing,
    end: () => outgoing,
    destroy: () => outgoing,
  }) as unknown as import("node:http").ClientRequest;
  http.request = ((
    _options: unknown,
    onResponse: (value: import("node:http").IncomingMessage) => void,
  ) => {
    queueMicrotask(() => {
      onResponse(response);
      response.emit("data", JSON.stringify({ node: { usage: "available" } }));
      response.emit("end");
    });
    return outgoing;
  }) as typeof http.request;
  syncBuiltinESMExports();
  const store = new MemoryObjectStore();
  try {
    const handler = new ResourceMetricsHandler({ store, registry: new ResourceRegistry(), nodeStreamScheme: "http",
      nodeStreamPreferredAddressTypes: ["InternalIP"], sendJson: () => undefined });
    const summary = await (handler as unknown as {
      fetchNodeStatsSummary(node: KubernetesObject): Promise<Record<string, unknown>>;
    }).fetchNodeStatsSummary({ apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { addresses: [{ type: "InternalIP", address: "node.test" }] } });
    assert.deepEqual(summary, { node: { usage: "available" } });
  } finally {
    http.request = originalRequest;
    syncBuiltinESMExports();
    await store.close();
  }
});

test("resource metrics fetch node summaries over verified HTTPS", { skip: !opensslAvailable }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "resource-metrics-tls-"));
  const certificatePath = join(directory, "server.crt"), keyPath = join(directory, "server.key");
  await promisify(execFile)("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", keyPath, "-out", certificatePath, "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"]);
  const certificate = await readFile(certificatePath);
  const server = createSecureServer({ cert: certificate, key: await readFile(keyPath) }, (_request, response) => {
    response.end(JSON.stringify({ node: { startTime: "2023-01-01T00:00:00Z",
      cpu: { time: "2024-01-01T00:00:00Z", usageCoreNanoSeconds: "1000000000", usageNanoCores: "25" },
      memory: { time: "2024-01-01T00:00:00Z", workingSetBytes: "128" } }, pods: [] }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "tls-node" },
    status: { addresses: [{ type: "InternalIP", address: "localhost" }] } };
  const options = { store, registry, nodeStreamScheme: "https" as const, nodeStreamPort: address.port,
    nodeStreamPreferredAddressTypes: ["InternalIP"], sendJson: () => undefined };
  const fetchSummary = (handler: ResourceMetricsHandler) => (handler as unknown as {
    fetchNodeStatsSummary(value: KubernetesObject): Promise<Record<string, unknown>>;
  }).fetchNodeStatsSummary(node);
  try {
    const namelessNode = { apiVersion: "v1", kind: "Node", metadata: {}, status: {} } as KubernetesObject;
    await assert.rejects((new ResourceMetricsHandler(options) as unknown as {
      fetchNodeStatsSummary(value: KubernetesObject): Promise<Record<string, unknown>>;
    }).fetchNodeStatsSummary(namelessNode), /Node\s+has no usable address for metrics/);
    await assert.rejects(fetchSummary(new ResourceMetricsHandler(options)), /metrics are unavailable/);
    const summary = await fetchSummary(new ResourceMetricsHandler({ ...options, nodeStreamTlsCa: certificate }));
    assert.ok(summary.node);
  } finally {
    await store.close();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("resource metrics handle selectors, malformed summaries, cache pruning and unassigned Pods", async (context) => {
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  let mode: "valid" | "status" | "invalid-json" | "scalar" | "large" | "no-node-sample" = "valid";
  let requests = 0;
  const server = createServer((_request, response) => {
    requests += 1;
    if (mode === "status") { response.writeHead(503).end(); return; }
    if (mode === "invalid-json") { response.end("{invalid"); return; }
    if (mode === "scalar") { response.end("[]"); return; }
    if (mode === "large") { response.end(Buffer.alloc(16 * 1024 * 1024 + 1)); return; }
    const sample = { time: "2024-01-01T00:00:00Z", usageCoreNanoSeconds: "1000000000", usageNanoCores: "25" };
    response.end(JSON.stringify({
      node: mode === "no-node-sample" ? {} : { startTime: "2023-01-01T00:00:00Z", cpu: sample, memory: { ...sample, workingSetBytes: "128" } },
      pods: [
        { podRef: { uid: "pod-uid", namespace: "default", name: "web" }, containers: [
          { name: "app", startTime: "2023-01-01T00:00:00Z", cpu: sample, memory: { ...sample, workingSetBytes: "64" } },
          { name: "waiting", cpu: sample, memory: { ...sample, workingSetBytes: "32" } },
          { name: "finished", cpu: sample, memory: { ...sample, workingSetBytes: "16" } },
          { name: "untracked", cpu: sample, memory: { ...sample, workingSetBytes: "8" } },
        ] },
        { podRef: { namespace: "default", name: "legacy" }, containers: [
          { name: "legacy-app", cpu: sample, memory: { ...sample, workingSetBytes: "4" } },
        ] },
        { podRef: { uid: "nameless-uid" }, containers: [
          { name: "nameless-app", cpu: sample, memory: { ...sample, workingSetBytes: "2" } },
        ] },
        { podRef: { uid: "skipped-uid" }, containers: [
          { name: "pending", cpu: sample, memory: { ...sample, workingSetBytes: "1" } },
        ] },
      ],
    }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!;
  const podsResource = registry.getByPlural("pods")!;
  const nodeMetrics = registry.getByPlural("nodes", "metrics.k8s.io", "v1beta1")!;
  const podMetrics = registry.getByPlural("pods", "metrics.k8s.io", "v1beta1")!;
  const node = (name: string, uid?: string, withAddress = true): KubernetesObject => ({
    apiVersion: "v1", kind: "Node", metadata: { name, ...(uid === undefined ? {} : { uid }), labels: { zone: name } },
    status: withAddress ? { addresses: [{ type: "Hostname", address: "" }, { type: "InternalIP", address: "127.0.0.1" }] } : {},
  });
  const node1 = node("node-1", "node-uid");
  const pod = (metadata: KubernetesObject["metadata"], nodeName?: string, status?: unknown): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata,
    spec: nodeName === undefined ? {} : { nodeName },
    ...(status === undefined ? {} : { status: status as Record<string, unknown> }),
  });
  const web = pod({ name: "web", namespace: "default", uid: "pod-uid", creationTimestamp: "2024-01-01T00:00:00Z", labels: { app: "web" } }, "node-1", {
    initContainerStatuses: [{ name: "ignored-init", state: { waiting: {} } }],
    containerStatuses: [{ name: "app", state: { running: {} } }, { name: "waiting", state: { waiting: {} } },
      { name: "finished", state: { terminated: { exitCode: 0 } } }, { name: 4 }],
    ephemeralContainerStatuses: "invalid",
  });
  const legacy = pod({ name: "legacy", namespace: "default" }, "node-1", { containerStatuses: [], ephemeralContainerStatuses: [] });
  const nameless = pod({ uid: "nameless-uid" }, "node-1");
  const skipped = pod({ name: "skipped", namespace: "default", uid: "skipped-uid" }, "node-1", {
    containerStatuses: [{ name: "pending", state: { waiting: {} } }],
  });
  const sent: unknown[] = [];
  const metricsHandler = new ResourceMetricsHandler({
    store, registry, nodeStreamScheme: "http", nodeStreamPort: address.port,
    nodeStreamPreferredAddressTypes: ["Hostname", "InternalIP"],
    sendJson: (_response, _status, value) => { sent.push(value); },
  });
  try {
    await store.create(nodes, node1);
    await store.create(podsResource, { apiVersion: "v1", kind: "Pod", metadata: { name: "missing-sample", namespace: "default" }, spec: { nodeName: "node-1" } });
    await store.create(podsResource, { apiVersion: "v1", kind: "Pod", metadata: { name: "invalid-spec", namespace: "default" }, spec: "invalid" as unknown as Record<string, unknown> });
    await store.create(podsResource, { apiVersion: "v1", kind: "Pod", metadata: { name: "empty-node", namespace: "default" }, spec: { nodeName: "" } });
    const metrics = await metricsHandler.podMetricsFor([web, legacy, nameless, skipped,
      { apiVersion: "v1", kind: "Pod", metadata: { name: "malformed-spec", namespace: "default" }, spec: "invalid" as unknown as Record<string, unknown> },
      { apiVersion: "v1", kind: "Pod", metadata: {}, spec: { nodeName: "node-1" } },
      pod({ name: "unassigned", namespace: "default" }), pod({ name: "unknown-node", namespace: "default" }, "missing")]);
    assert.deepEqual(metrics.get("default/web")?.containers, [
      { name: "app", usage: { cpu: "25n", memory: "64" } },
      { name: "untracked", usage: { cpu: "25n", memory: "8" } },
    ]);
    assert.ok(metrics.has("default/legacy"));
    assert.equal(metrics.has("default/skipped"), false);
    assert.equal(metrics.has("undefined/undefined"), false);

    await metricsHandler.handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), { name: "node-1" }, nodeMetrics, "HEAD");
    await metricsHandler.handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), {}, { ...podMetrics, listKind: undefined }, "HEAD");
    assert.equal((sent.at(-1) as { kind?: string } | undefined)?.kind, "PodMetricsList");
    await metricsHandler.handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), {}, podMetrics, "GET");
    await assert.rejects(metricsHandler.handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), { name: "absent" }, nodeMetrics, "GET"), /not found/);
    await assert.rejects(metricsHandler.handleMetricsResource({} as ServerResponse, new URL("http://localhost/?watch=1"), {}, podMetrics, "GET"), /watch requests/);
    await assert.rejects(metricsHandler.handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), { subresource: "status" }, podMetrics, "GET"), /subresources or watch/);

    const noMetricsRegistry = {
      getByPlural(plural: string, group?: string) {
        return group === "metrics.k8s.io" ? undefined : registry.getByPlural(plural);
      },
    };
    await assert.rejects(new ResourceMetricsHandler({
      store, registry: noMetricsRegistry as unknown as ResourceRegistry, nodeStreamScheme: "http",
      nodeStreamPreferredAddressTypes: [], sendJson: () => undefined,
    }).podMetricsFor([]), /resource metrics are not configured/);
    const noNodeDiscoveryRegistry = {
      getByPlural(plural: string, group?: string) {
        if (plural === "pods" && group === "metrics.k8s.io") return podMetrics;
        if (plural === "pods" && group === undefined) return podsResource;
        return undefined;
      },
    };
    await assert.rejects(new ResourceMetricsHandler({
      store, registry: noNodeDiscoveryRegistry as unknown as ResourceRegistry, nodeStreamScheme: "http",
      nodeStreamPreferredAddressTypes: [], sendJson: () => undefined,
    }).handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), {}, podMetrics, "GET"), /Node discovery is unavailable/);
    const noBaseResourceRegistry = {
      getByPlural(_plural: string, group?: string) { return group === "metrics.k8s.io" ? podMetrics : undefined; },
    };
    await assert.rejects(new ResourceMetricsHandler({
      store, registry: noBaseResourceRegistry as unknown as ResourceRegistry, nodeStreamScheme: "http",
      nodeStreamPreferredAddressTypes: [], sendJson: () => undefined,
    }).handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), {}, podMetrics, "GET"), /metrics source resource is unavailable/);

    mode = "no-node-sample";
    now += 6000;
    await assert.rejects(metricsHandler.handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), { name: "node-1" }, nodeMetrics, "GET"), /not found/);
    mode = "valid";
    now += 6000;

    now += 100_000;
    const node2 = node("node-2");
    await store.create(nodes, node2);
    await metricsHandler.podMetricsFor([pod({ name: "second", namespace: "default" }, "node-2")]);
    now += 201_000;
    const requestsBeforePrune = requests;
    await metricsHandler.podMetricsFor([web, pod({ name: "second", namespace: "default" }, "node-2")]);
    assert.equal(requests, requestsBeforePrune + 2);

    const badAddressNode = node("node-no-address", undefined, false);
    await store.create(nodes, badAddressNode);
    assert.equal((await metricsHandler.podMetricsFor([pod({ name: "no-address", namespace: "default" }, "node-no-address")])).size, 0);
    const malformedStore = {
      async get() { return { apiVersion: "v1", kind: "Node", metadata: {}, status: {} }; },
    };
    assert.equal((await new ResourceMetricsHandler({
      store: malformedStore as unknown as MemoryObjectStore, registry, nodeStreamScheme: "http",
      nodeStreamPreferredAddressTypes: ["InternalIP"], sendJson: () => undefined,
    }).podMetricsFor([pod({ name: "missing-node-name", namespace: "default" }, "nameless-node")])).size, 0);
    const malformedStatusStore = {
      async get() { return { apiVersion: "v1", kind: "Node", metadata: { name: "bad-status" }, status: "invalid" }; },
    };
    assert.equal((await new ResourceMetricsHandler({
      store: malformedStatusStore as unknown as MemoryObjectStore, registry, nodeStreamScheme: "http",
      nodeStreamPreferredAddressTypes: ["InternalIP"], sendJson: () => undefined,
    }).podMetricsFor([pod({ name: "bad-status", namespace: "default" }, "bad-status")])).size, 0);
    const invalidPortStore = {
      async get() {
        return { apiVersion: "v1", kind: "Node", metadata: { name: "bad-port" },
          status: { addresses: [{ type: "InternalIP", address: "127.0.0.1" }], daemonEndpoints: { kubeletEndpoint: { port: "invalid" } } } };
      },
    };
    assert.equal((await new ResourceMetricsHandler({
      store: invalidPortStore as unknown as MemoryObjectStore, registry, nodeStreamScheme: "http",
      nodeStreamPreferredAddressTypes: ["InternalIP"], sendJson: () => undefined,
    }).podMetricsFor([pod({ name: "bad-port", namespace: "default" }, "bad-port")])).size, 0);

    for (const badMode of ["invalid-json", "scalar", "status", "large"] as const) {
      mode = badMode;
      now += 6000;
      assert.equal((await metricsHandler.podMetricsFor([web])).size, 0);
    }
    const missingResourceStore = {
      async list() { return { revision: "1", items: [{ apiVersion: "v1", kind: "Node", metadata: {} }] }; },
      async currentRevision() { return "1"; },
    };
    await new ResourceMetricsHandler({
      store: missingResourceStore as unknown as MemoryObjectStore, registry, nodeStreamScheme: "http",
      nodeStreamPreferredAddressTypes: [], sendJson: () => undefined,
    }).handleMetricsResource({} as ServerResponse, new URL("http://localhost/"), {}, nodeMetrics, "GET");
  } finally {
    await store.close();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});
