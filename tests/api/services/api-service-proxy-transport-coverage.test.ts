import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer as createHttpsServer, type Server as HttpsServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ApiServiceProxy } from "../../../src/server/api-service-proxy.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

test("APIService HTTPS requests forward safely and enforce response limits and deadlines", {
  skip: !opensslAvailable,
  timeout: 20_000,
}, async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "api-service-proxy-"));
  const certificatePath = join(directory, "service.crt");
  const keyPath = join(directory, "service.key");
  let upstream: HttpsServer | undefined;
  let frontend: ReturnType<typeof createHttpServer> | undefined;
  try {
    execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", keyPath, "-out", certificatePath, "-days", "1", "-subj", "/CN=localhost",
      "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
    const certificate = await readFile(certificatePath);
    const key = await readFile(keyPath);
    const observedHeaders: Array<Record<string, string | string[] | undefined>> = [];
    upstream = createHttpsServer({ key, cert: certificate }, (request, response) => {
      observedHeaders.push(request.headers);
      const path = new URL(request.url ?? "/", "https://localhost").pathname;
      if (path === "/large") {
        response.writeHead(200);
        response.end(Buffer.alloc(128, 97));
      } else if (path === "/drop") {
        response.writeHead(200);
        response.flushHeaders();
        response.write("partial");
        request.socket.destroy();
      } else if (path === "/hang") {
        // The client-side request timeout ends this connection.
      } else if (path === "/forward") {
        response.writeHead(201, { connection: "x-private, close", "x-private": "hidden", "x-visible": "yes" });
        response.end("forwarded");
      } else {
        response.writeHead(200, { "content-type": "application/json", etag: '"remote-v1"' });
        response.end(JSON.stringify({ accepted: true }));
      }
    });
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const address = upstream.address();
    assert.ok(address && typeof address !== "string");
    const target = { hostname: "127.0.0.1", port: address.port, servername: "localhost", host: "widgets.ns.svc",
      rejectUnauthorized: true, ca: certificate };
    const proxy = new ApiServiceProxy(new MemoryObjectStore(), new ResourceRegistry(), certificate, key);
    const identity = { username: "system:aggregator", groups: ["system:masters"], uid: "user-1",
      extra: { "example.com/team": ["blue"] } };
    const body = await proxy.requestBody(target, "/success", 1024, 1_000, identity);
    assert.equal(body.statusCode, 200);
    assert.deepEqual(JSON.parse(body.body.toString()), { accepted: true });
    assert.equal(body.etag, '"remote-v1"');
    assert.equal(observedHeaders[0]?.host, "widgets.ns.svc");
    assert.equal(observedHeaders[0]?.["x-remote-user"], identity.username);
    assert.equal(observedHeaders[0]?.["x-remote-uid"], identity.uid);
    assert.equal(observedHeaders[0]?.["x-remote-extra-example.com%2fteam"], "blue");

    await assert.rejects(proxy.requestBody(target, "/large", 64, 1_000), /response exceeded 64 bytes/);
    await assert.rejects(proxy.requestBody(target, "/drop", 1_024, 1_000), /response was interrupted/);
    await assert.rejects(proxy.requestBody(target, "/hang", 1_024, 25), /request timed out after 25 ms/);

    const apiService: KubernetesObject = { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService",
      metadata: { name: "v1.widgets.example.com" }, spec: { group: "widgets.example.com", version: "v1" },
      status: { conditions: [{ type: "Available", status: "False" }] } };
    let backendFailure = true;
    context.mock.method(proxy, "backendTarget", async () => {
      if (backendFailure) throw "backend unavailable";
      return target;
    });
    let responseStarted = 0;
    frontend = createHttpServer((request, response) => {
      void proxy.proxyRequest(request, response, "/fallback", { username: "alice", groups: ["team"] }, apiService,
        (failedResponse, message) => { failedResponse.writeHead(502); failedResponse.end(message); }, () => { responseStarted++; });
    });
    frontend.listen(0, "127.0.0.1");
    await once(frontend, "listening");
    const frontendAddress = frontend.address();
    assert.ok(frontendAddress && typeof frontendAddress !== "string");
    const unavailable = await fetch(`http://127.0.0.1:${frontendAddress.port}/forward`);
    assert.equal(unavailable.status, 502);
    assert.equal(await unavailable.text(), "service unavailable");
    (apiService.status!.conditions as Array<Record<string, unknown>>)[0]!.status = "True";
    const failedBackend = await fetch(`http://127.0.0.1:${frontendAddress.port}/forward`);
    assert.equal(failedBackend.status, 502);
    assert.equal(await failedBackend.text(), "APIService backing Service is unavailable");
    backendFailure = false;
    const forwarded = await fetch(`http://127.0.0.1:${frontendAddress.port}/forward`);
    assert.equal(forwarded.status, 201);
    assert.equal(await forwarded.text(), "forwarded");
    assert.equal(forwarded.headers.get("x-visible"), "yes");
    assert.equal(forwarded.headers.get("x-private"), null);
    assert.equal(responseStarted, 1);
  } finally {
    frontend?.closeAllConnections();
    upstream?.closeAllConnections();
    if (frontend?.listening) await new Promise<void>((resolve) => frontend!.close(() => resolve()));
    if (upstream?.listening) await new Promise<void>((resolve) => upstream!.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
