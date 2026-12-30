import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer as createHttpServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { createServer as createHttpsServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ApiServiceProxy } from "../../../src/server/api-service-proxy.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const execute = promisify(execFile);

async function listen(server: Server): Promise<number> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  return address.port;
}

async function close(server: Server): Promise<void> {
  server.closeAllConnections();
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("APIService discovery and requests use ready endpoints and stream through TLS", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "api-service-transport-"));
  const servers: Server[] = [];
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  let apiServer: KubeApiServer | undefined;
  let discovery: "valid" | "invalid" | "mismatch" | "unavailable" = "valid";
  let remoteUser: string | string[] | undefined;
  let forwardedRequest: { method: string | undefined; headers: Record<string, string | string[] | undefined>; body: string } | undefined;
  try {
    const keyPath = join(directory, "key.pem"), certPath = join(directory, "cert.pem");
    await execute("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", keyPath, "-out", certPath, "-days", "1", "-subj", "/CN=metrics.monitoring.svc",
      "-addext", "subjectAltName=DNS:metrics.monitoring.svc"]);
    const cert = await readFile(certPath);
    const upstream = createHttpsServer({ key: await readFile(keyPath), cert }, (request, response) => {
      if (request.url?.startsWith("/apis/")) remoteUser = request.headers["x-remote-user"];
      if (request.url === "/apis/example.com/v1") {
        if (discovery === "unavailable") { response.writeHead(503).end(); return; }
        response.setHeader("content-type", "application/json");
        response.end(discovery === "invalid" ? "{" : JSON.stringify({ groupVersion: discovery === "mismatch" ? "other/v1" : "example.com/v1" }));
      } else if (request.url === "/request-body") {
        const chunks: Buffer[] = [];
        request.on("data", (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
        request.on("end", () => {
          forwardedRequest = {
            method: request.method,
            headers: request.headers,
            body: Buffer.concat(chunks).toString("utf8"),
          };
        });
        response.writeHead(304, { "content-type": "application/json", etag: '"remote-v1"' }).end();
      } else if (request.url === "/slow") {
        return;
      } else if (request.url === "/interrupt") {
        response.writeHead(200);
        response.write("partial");
        response.socket?.destroy();
      } else if (request.url === "/large") response.end("x".repeat(100));
      else { response.setHeader("content-type", "application/json"); response.end(JSON.stringify({ path: request.url })); }
    });
    servers.push(upstream);
    const port = await listen(upstream);
    await store.create(registry.getByPlural("services")!, { apiVersion: "v1", kind: "Service", metadata: { name: "metrics", namespace: "monitoring" },
      spec: { ports: [{ name: "https", port: 443, targetPort: "backend" }] } });
    await store.create(registry.getByPlural("endpoints")!, { apiVersion: "v1", kind: "Endpoints", metadata: { name: "metrics", namespace: "monitoring" },
      subsets: [{ addresses: [{ ip: "127.0.0.1" }], ports: [{ name: "backend", port }] }] });
    const apiService: KubernetesObject = { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService",
      metadata: { name: "v1.example.com" }, spec: { group: "example.com", version: "v1",
        service: { name: "metrics", namespace: "monitoring" }, caBundle: cert.toString("base64") },
      status: { conditions: [{ type: "Available", status: "True" }] } };
    const proxy = new ApiServiceProxy(store, registry);
    proxy.setClientCredentials(cert, await readFile(keyPath));
    assert.equal((await proxy.checkApiService(apiService)).available, true);
    assert.equal(remoteUser, "system:kube-aggregator");
    for (const [mode, message] of [["invalid", /invalid JSON/], ["mismatch", /other\/v1/], ["unavailable", /503/]] as const) {
      discovery = mode;
      const result = await proxy.checkApiService(apiService);
      assert.equal(result.available, false);
      assert.match(result.message, message);
    }
    const target = await proxy.backendTarget(apiService);
    const body = Buffer.from('{"query":"ready"}');
    const bodyResponse = await proxy.requestBody(target, "/request-body", 256, 1_000, {
      username: "reader",
      groups: ["developers"],
      uid: "user-42",
      extra: { "example.com/project": ["metrics"], "": ["ignored"] },
    }, "application/json", '"cached-v1"', "PUT", body);
    assert.equal(bodyResponse.statusCode, 304);
    assert.equal(bodyResponse.etag, '"remote-v1"');
    assert.equal(bodyResponse.contentType, "application/json");
    assert.equal(forwardedRequest?.method, "PUT");
    assert.equal(forwardedRequest?.headers["if-none-match"], '"cached-v1"');
    assert.equal(forwardedRequest?.headers["content-type"], "application/json");
    assert.equal(forwardedRequest?.headers["content-length"], String(body.byteLength));
    assert.equal(forwardedRequest?.headers["x-remote-user"], "reader");
    assert.equal(forwardedRequest?.headers["x-remote-group"], "developers");
    assert.equal(forwardedRequest?.headers["x-remote-uid"], "user-42");
    assert.equal(forwardedRequest?.headers["x-remote-extra-example.com%2fproject"], "metrics");
    assert.equal(forwardedRequest?.body, body.toString("utf8"));
    const withoutCa = await proxy.requestBody({ ...target, ca: undefined, rejectUnauthorized: false }, "/request-body");
    assert.equal(withoutCa.statusCode, 304);
    await assert.rejects(proxy.requestBody(target, "/large", 8), /exceeded/);
    await assert.rejects(proxy.requestBody(target, "/slow", 256, 10), /timed out after 10 ms/);
    await assert.rejects(proxy.requestBody(target, "/interrupt"), Error);
    await assert.rejects(proxy.requestBody({ ...target, port: 0 }, "/offline"), Error);
    const front = createHttpServer((request, response) => {
      void proxy.proxyRequest(request, response, request.url ?? "/", { username: "reader", groups: [] }, apiService,
        (result, message) => { result.writeHead(503).end(message); });
    });
    servers.push(front);
    const frontPort = await listen(front);
    const response = await fetch(`http://127.0.0.1:${frontPort}/widgets?limit=2`);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { path: "/widgets?limit=2" });
    discovery = "valid";
    const apiServices = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;
    await store.create(apiServices, apiService);
    const metricsService: KubernetesObject = { ...apiService, metadata: { name: "v1beta1.external.metrics.k8s.io" },
      spec: { ...apiService.spec, group: "external.metrics.k8s.io", version: "v1beta1" } };
    await store.create(apiServices, metricsService);
    apiServer = new KubeApiServer({ host: "127.0.0.1", port: 0, store, registry, bearerToken: "test-token" });
    await apiServer.listen();
    const address = (apiServer as unknown as { server: { address(): AddressInfo } }).server.address();
    const proxied = await fetch(`http://127.0.0.1:${address.port}/apis/example.com/v1/widgets?limit=2`, {
      headers: { authorization: "Bearer test-token" },
    });
    assert.equal(proxied.status, 200);
    assert.deepEqual(await proxied.json(), { path: "/apis/example.com/v1/widgets?limit=2" });
    const proxiedDiscovery = await fetch(`http://127.0.0.1:${address.port}/apis/example.com/v1`, {
      headers: { authorization: "Bearer test-token" },
    });
    assert.equal(proxiedDiscovery.status, 200);
    assert.deepEqual(await proxiedDiscovery.json(), { groupVersion: "example.com/v1" });
    assert.equal((await apiServer.checkApiService(apiService)).available, true);
    assert.deepEqual(await apiServer.fetchAutoscalingMetric("external.metrics.k8s.io", "/namespaces/default/queue"), {
      path: "/apis/external.metrics.k8s.io/v1beta1/namespaces/default/queue",
    });
  } finally {
    await apiServer?.close();
    for (const server of servers.reverse()) await close(server);
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
