import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { createServer as createHttp2Server } from "node:http2";
import type { Server } from "node:net";
import test from "node:test";
import { ProbeRunner } from "../../src/node/probe-runner.js";
import type { CriV1Client } from "../../src/runtime/cri-client.js";

async function listen(server: Server): Promise<number> {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("server has no TCP address");
  return address.port;
}

async function close(server: Server): Promise<void> {
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("HTTP probes and lifecycle hooks follow same-host redirects with a limit", async () => {
  const paths: string[] = [];
  const server = createServer((request, response) => {
    const path = request.url ?? "/";
    paths.push(path);
    if (path === "/same") response.writeHead(302, { location: "/failure" });
    else if (path === "/loop") response.writeHead(307, { location: "/loop" });
    else if (path === "/external") response.writeHead(302, { location: "http://localhost:" + port + "/not-followed" });
    else if (path === "/failure") response.writeHead(503);
    else response.writeHead(200);
    response.end();
  });
  const port = await listen(server);
  const runner = new ProbeRunner({} as CriV1Client);
  const action = (path: string) => ({ httpGet: { path, port } });
  const common = { container: {}, containerId: "container", podIp: "127.0.0.1" };
  const probe = (path: string) => runner.run({ ...common, action: action(path), timeoutSeconds: 2 });
  const lifecycle = (path: string) => runner.runLifecycle({ ...common, action: action(path), timeoutMs: 2_000 });
  try {
    assert.equal(await probe("/same"), false);
    assert.deepEqual(paths.splice(0), ["/same", "/failure"]);
    assert.equal(await lifecycle("/same"), true);
    assert.deepEqual(paths.splice(0), ["/same", "/failure"]);
    assert.equal(await probe("/external"), true);
    assert.equal(await lifecycle("/external"), true);
    assert.deepEqual(paths.splice(0), ["/external", "/external"]);
    assert.equal(await probe("/loop"), false);
    assert.equal(paths.splice(0).length, 10);
    assert.equal(await lifecycle("/loop"), false);
    assert.equal(paths.splice(0).length, 10);
  } finally { await close(server); }
});

test("HTTP/2 probes follow same-host redirects", async () => {
  const paths: string[] = [];
  const server = createHttp2Server();
  server.on("stream", (stream, headers) => {
    const path = String(headers[":path"]);
    paths.push(path);
    stream.respond(path === "/start" ? { ":status": 302, location: "/end" } : { ":status": 200 });
    stream.end();
  });
  const port = await listen(server);
  const runner = new ProbeRunner({} as CriV1Client, { h2c: true });
  try {
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 2,
      action: { httpGet: { port, path: "/start", protocol: "HTTP2" } } }), true);
    assert.deepEqual(paths, ["/start", "/end"]);
  } finally { await close(server); }
});

test("HTTP/2 probes follow the feature gate while lifecycle hooks use HTTP", async () => {
  const server = createServer((_request, response) => response.end("ok"));
  const port = await listen(server);
  const common = { container: {}, containerId: "container", podIp: "127.0.0.1",
    action: { httpGet: { port, path: "/", protocol: "HTTP2" } } };
  try {
    const disabled = new ProbeRunner({} as CriV1Client);
    const enabled = new ProbeRunner({} as CriV1Client, { h2c: true });
    assert.equal(await disabled.run({ ...common, timeoutSeconds: 2 }), true);
    assert.equal(await enabled.runLifecycle({ ...common, timeoutMs: 2_000 }), true);
  } finally { await close(server); }
});

test("HTTP probes wait for response bodies up to the upstream limit", async () => {
  const server = createServer((request, response) => {
    response.writeHead(200);
    if (request.url === "/large") {
      response.write(Buffer.alloc(10 * 1024, "x"));
    } else {
      response.write("partial");
    }
    const timer = setTimeout(() => response.end("done"), 1_500);
    response.once("close", () => clearTimeout(timer));
  });
  const port = await listen(server);
  const runner = new ProbeRunner({} as CriV1Client);
  const common = { container: {}, containerId: "container", podIp: "127.0.0.1" };
  const action = (path: string) => ({ httpGet: { port, path } });
  try {
    assert.equal(await runner.run({ ...common, action: action("/partial"), timeoutSeconds: 1 }), false);
    assert.equal(await runner.run({ ...common, action: action("/large"), timeoutSeconds: 2 }), true);
    assert.equal(await runner.runLifecycle({ ...common, action: action("/partial"), timeoutMs: 100 }), true);
  } finally { await close(server); }
});

test("HTTPS lifecycle hooks fall back to HTTP without forwarding authorization", async () => {
  const authorization: Array<string | undefined> = [];
  const server = createServer((request, response) => {
    authorization.push(request.headers.authorization);
    response.end("ok");
  });
  const port = await listen(server);
  const runner = new ProbeRunner({} as CriV1Client);
  try {
    assert.equal(await runner.runLifecycle({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutMs: 2_000,
      action: { httpGet: { port, scheme: "HTTPS", httpHeaders: [{ name: "Authorization", value: "sample" }] } } }), true);
    assert.deepEqual(authorization, [undefined]);
  } finally { await close(server); }
});
