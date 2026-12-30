import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer, type Server } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import { WebhookClient } from "../../src/server/webhook-client.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

test("webhook targets resolve ready Service endpoints with the Service TLS name", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
  assert.ok(services && slices);
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: "v1", kind: "Service", metadata: { name: "webhook", namespace: "system" },
    spec: { ports: [{ name: "https", port: 443, targetPort: "tls" }] },
  });
  await store.create(slices, {
    apiVersion: slices.apiVersion, kind: slices.kind,
    metadata: { name: "webhook-1", namespace: "system", labels: { "kubernetes.io/service-name": "webhook" } },
    ports: [{ name: "tls", port: 8443 }],
    endpoints: [{ addresses: ["10.0.0.1"], conditions: { ready: false } }, { addresses: ["10.0.0.2"], conditions: { ready: true } }],
  });
  const client = new WebhookClient(store, registry);
  const target = await client.target({ service: { name: "webhook", namespace: "system", path: "/review" },
    caBundle: Buffer.from("service CA").toString("base64") });
  assert.equal(target.hostname, "10.0.0.2");
  assert.equal(target.port, 8443);
  assert.equal(target.servername, "webhook.system.svc");
  assert.equal(target.path, "/review");
  assert.deepEqual(target.ca, Buffer.from("service CA"));
});

test("webhook URLs require HTTPS and reject embedded credentials", async () => {
  const client = new WebhookClient(new MemoryObjectStore(), new ResourceRegistry());
  await assert.rejects(client.target({ url: "http://example.com" }));
  await assert.rejects(client.target({ url: "https://user@example.com" }));
  await assert.rejects(client.target({ url: "https://example.com/?token=value" }));
  await assert.rejects(client.target({ url: "https://example.com/#fragment" }));
  await assert.rejects(client.target({ url: "https://" }));
  assert.equal((await client.target({ url: "https://example.com/review" })).path, "/review");
  assert.deepEqual(await client.target({ url: "https://127.0.0.1:8443" }), {
    hostname: "127.0.0.1", port: 8443, path: "/",
  });
  assert.deepEqual(await client.target({
    url: "https://127.0.0.1", caBundle: Buffer.from("webhook CA").toString("base64"),
  }), {
    hostname: "127.0.0.1", port: 443, path: "/", ca: Buffer.from("webhook CA"),
  });
  assert.deepEqual(await client.target({ url: "https://localhost:9443" }), {
    hostname: "localhost", port: 9443, path: "/", servername: "localhost",
  });
});

test("webhook Service targets report missing configuration and ports", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  assert.ok(services);
  const store = new MemoryObjectStore();
  const client = new WebhookClient(store, registry);

  await assert.rejects(client.target({}), /Service is not configured/);
  await assert.rejects(client.target({ service: { name: "missing", namespace: "system" } }), /Service was not found/);

  await store.create(services, {
    apiVersion: "v1", kind: "Service", metadata: { name: "webhook", namespace: "system" }, spec: {},
  });
  await assert.rejects(client.target({ service: { name: "webhook", namespace: "system" } }), /Service port was not found/);

  const unavailableRegistry = new ResourceRegistry();
  unavailableRegistry.getByPlural = (() => undefined) as typeof unavailableRegistry.getByPlural;
  await assert.rejects(
    new WebhookClient(store, unavailableRegistry).target({ service: { name: "webhook", namespace: "system" } }),
    /core Service API is not registered/,
  );
});

test("webhook Service targets fall back to ready legacy Endpoints", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const endpoints = registry.getByPlural("endpoints");
  assert.ok(services && endpoints);
  const getByPlural = registry.getByPlural.bind(registry);
  registry.getByPlural = ((plural: string, group = "", version = "v1") =>
    plural === "endpointslices" ? undefined : getByPlural(plural, group, version)) as typeof registry.getByPlural;
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: "v1", kind: "Service", metadata: { name: "webhook", namespace: "system" },
    spec: { ports: [{ port: 443, targetPort: "tls" }] },
  });
  await store.create(endpoints, {
    apiVersion: "v1", kind: "Endpoints", metadata: { name: "webhook", namespace: "system" },
    subsets: [
      { ports: [{ name: "other", port: 8080 }], addresses: [] },
      { ports: [{ name: "tls", port: 8443 }], addresses: [{ ip: "10.0.0.4" }] },
    ],
  });
  const target = await new WebhookClient(store, registry).target({
    service: { name: "webhook", namespace: "system" },
  });
  assert.deepEqual(target, {
    hostname: "10.0.0.4", port: 8443, path: "/", servername: "webhook.system.svc", host: "webhook.system.svc",
  });
});

test("webhook legacy Endpoints match numeric target ports and skip unusable addresses", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const endpoints = registry.getByPlural("endpoints");
  assert.ok(services && endpoints);
  const getByPlural = registry.getByPlural.bind(registry);
  registry.getByPlural = ((plural: string, group = "", version = "v1") =>
    plural === "endpointslices" ? undefined : getByPlural(plural, group, version)) as typeof registry.getByPlural;
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: "v1", kind: "Service", metadata: { name: "webhook", namespace: "system" },
    spec: { ports: [{ port: 443, targetPort: 8443 }] },
  });
  await store.create(endpoints, {
    apiVersion: "v1", kind: "Endpoints", metadata: { name: "webhook", namespace: "system" },
    subsets: [
      { ports: [{ port: 8443 }], addresses: [{ ip: 42 }] },
      { addresses: [{ ip: "10.0.0.5" }] },
    ],
  });
  const target = await new WebhookClient(store, registry).target({
    service: { name: "webhook", namespace: "system" },
  });
  assert.deepEqual(target, {
    hostname: "10.0.0.5", port: 8443, path: "/", servername: "webhook.system.svc", host: "webhook.system.svc",
  });
});

test("webhook Service target errors when no ready endpoint can be resolved", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
  const endpoints = registry.getByPlural("endpoints");
  assert.ok(services && slices && endpoints);
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: "v1", kind: "Service", metadata: { name: "webhook", namespace: "system" },
    spec: { ports: [{ port: 443 }] },
  });
  await store.create(slices, {
    apiVersion: slices.apiVersion, kind: slices.kind,
    metadata: { name: "webhook-1", namespace: "system", labels: { "kubernetes.io/service-name": "webhook" } },
    endpoints: [
      { addresses: ["10.0.0.1"], conditions: { ready: false } },
      { addresses: ["", 1] },
    ],
  });
  await assert.rejects(
    new WebhookClient(store, registry).target({ service: { name: "webhook", namespace: "system" } }),
    /no ready endpoints/,
  );

  const emptyStore = new MemoryObjectStore();
  await emptyStore.create(services, {
    apiVersion: "v1", kind: "Service", metadata: { name: "webhook", namespace: "system" },
    spec: { ports: [{ port: 443 }] },
  });
  await assert.rejects(
    new WebhookClient(emptyStore, registry).target({ service: { name: "webhook", namespace: "system" } }),
    /no ready endpoints/,
  );
});

test("webhook HTTPS requests parse responses and enforce response limits and deadlines", {
  skip: !opensslAvailable, timeout: 30_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "webhook-client-"));
  const certPath = join(directory, "webhook.crt");
  const keyPath = join(directory, "webhook.key");
  let server: Server | undefined;
  try {
    execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", keyPath, "-out", certPath, "-days", "1", "-subj", "/CN=localhost",
      "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
    const cert = await readFile(certPath);
    const requests: Array<{ url: string | undefined; host: string | undefined; method: string | undefined; body: string }> = [];
    server = createServer({ key: await readFile(keyPath), cert }, (request, response) => {
      let body = "";
      request.on("data", (chunk: Buffer | string) => { body += chunk.toString(); });
      request.on("end", () => {
        requests.push({ url: request.url, host: request.headers.host, method: request.method, body });
        const path = new URL(request.url ?? "/", "https://webhook.test").pathname;
        if (path === "/hang") return;
        if (path === "/drop") {
          request.socket.destroy();
          return;
        }
        if (path === "/large") {
          response.writeHead(200, { "content-type": "application/json" });
          response.end(Buffer.alloc(16 * 1024 * 1024 + 1, 32));
          return;
        }
        if (path === "/status") {
          response.writeHead(503);
          response.end();
          return;
        }
        response.writeHead(200, { "content-type": "application/json" });
        response.end(path === "/invalid" ? "not-json" : JSON.stringify({ accepted: true }));
      });
    });
    await new Promise<void>((resolve) => server!.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const client = new WebhookClient(new MemoryObjectStore(), new ResourceRegistry());
    const target = { hostname: "127.0.0.1", port: address.port, path: "/review?mode=fast", ca: cert };
    assert.deepEqual(await client.postReview(target, { request: "test" }, 2), { accepted: true });
    assert.deepEqual(requests[0], {
      url: "/review?mode=fast&timeout=2s", host: `127.0.0.1:${address.port}`, method: "POST",
      body: JSON.stringify({ request: "test" }),
    });

    assert.deepEqual(await client.postReview({ ...target, path: "/custom-host", servername: "localhost", host: "webhook.system.svc" }, {}),
      { accepted: true });
    assert.equal(requests[1]?.host, "webhook.system.svc");
    await assert.rejects(client.postReview({ ...target, path: "/without-ca", ca: undefined }, {}));
    await assert.rejects(client.postReview({ ...target, path: "/status" }, {}), /HTTP 503/);
    await assert.rejects(client.postReview({ ...target, path: "/invalid" }, {}), /invalid JSON/);
    await assert.rejects(client.postReview({ ...target, path: "/drop" }, {}));
    await assert.rejects(client.postReview({ ...target, path: "/hang" }, {}, 0.01), /context deadline exceeded/);
    await assert.rejects(client.postReview({ ...target, path: "/large" }, {}), /16 MiB limit/);
    await assert.rejects(client.postReview(target, { payload: "x".repeat(16 * 1024 * 1024) }), /16 MiB limit/);
  } finally {
    if (server) await new Promise<void>((resolve) => {
      server!.close(() => resolve());
      server!.closeAllConnections();
    });
    await rm(directory, { recursive: true, force: true });
  }
});
