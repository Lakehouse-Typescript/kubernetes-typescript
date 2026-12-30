import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createSecureServer as createSecureHttp2Server, createServer as createHttp2Server } from "node:http2";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { ProbeRunner } from "../../src/node/probe-runner.js";
import type { CriV1Client } from "../../src/runtime/cri-client.js";

async function listen(server: { listen(port: number, host: string): unknown; once(event: string, listener: () => void): unknown; address(): unknown }): Promise<number> {
  server.listen(0, "127.0.0.1");
  await once(server as never, "listening");
  const address = server.address();
  if (address === null || typeof address !== "object" || !("port" in address) || typeof address.port !== "number") {
    throw new Error("server has no TCP port");
  }
  return address.port;
}

async function close(server: { close(callback: (error?: Error) => void): unknown; closeAllConnections?: () => void }): Promise<void> {
  server.closeAllConnections?.();
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

function frame(body: Buffer, flags = 0, declaredLength = body.length): Buffer {
  const result = Buffer.alloc(5 + body.length);
  result[0] = flags;
  result.writeUInt32BE(declaredLength, 1);
  body.copy(result, 5);
  return result;
}

function signalAbortedOnRead(readNumber: number): AbortSignal {
  let reads = 0;
  return {
    get aborted() { reads++; return reads >= readNumber; },
    addEventListener() {},
    removeEventListener() {},
  } as unknown as AbortSignal;
}

test("HTTP probe headers and URL validation preserve safe request boundaries", async () => {
  const observations: Array<{ path: string | undefined; userAgent: string | undefined; accept: string | undefined; trace: string | string[] | undefined }> = [];
  let expireAtRedirect = false;
  const server = createHttpServer((request, response) => {
    observations.push({
      path: request.url,
      userAgent: request.headers["user-agent"],
      accept: request.headers.accept,
      trace: request.headers["x-trace"],
    });
    if (request.url === "/invalid-url") response.writeHead(302, { location: "http://[" });
    else if (request.url === "/unsupported") response.writeHead(302, { location: "ftp://127.0.0.1/check" });
    else if (request.url === "/abort-redirect") response.writeHead(302, { location: "/never" });
    else if (request.url === "/deadline-redirect") {
      expireAtRedirect = true;
      response.writeHead(302, { location: "/deadline-result" });
    }
    else response.writeHead(200);
    response.end();
  });
  const port = await listen(server);
  const runner = new ProbeRunner({} as CriV1Client);
  const container = { ports: [{ name: "health", containerPort: port }] };
  try {
    assert.equal(await runner.run({
      container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { httpGet: { port: "health", host: "", scheme: "unknown", path: "?check=1", httpHeaders: [
        { name: "X-Trace", value: "one" }, { name: "x-trace", value: "two" }, { name: "X-TRACE", value: "three" },
        { name: "Accept", value: "" }, { name: "accept", value: "application/json" },
        { name: 2, value: "skip" }, { name: "X-Bad", value: 2 }, null,
      ] } },
    }), true);
    assert.deepEqual(observations[0], {
      path: "/?check=1", userAgent: "kube-probe/1.37", accept: undefined, trace: "one, two, three",
    });
    assert.equal(await runner.run({ container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { httpGet: { port, httpHeaders: [{ name: "Accept", value: "application/json" }] } } }), true);
    assert.equal(observations[1]?.accept, "application/json");
    assert.equal(await runner.run({ container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { httpGet: { port, path: "http://example.org/elsewhere" } } }), false);
    assert.equal(await runner.run({ container, containerId: "container", podIp: "", timeoutSeconds: 1,
      action: { httpGet: { port, host: "" } } }), false);
    assert.equal(await runner.run({ container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { httpGet: { port: 0 } } }), false);
    assert.equal(await runner.run({ container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { httpGet: { port, path: "/invalid-url" } } }), false);
    assert.equal(await runner.run({ container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { httpGet: { port, path: "/unsupported" } } }), false);
    assert.equal(await runner.run({ container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      signal: signalAbortedOnRead(3), action: { httpGet: { port, path: "/abort-before-listener" } } }), false);
    const pathsBeforeAbortRedirect = observations.length;
    assert.equal(await runner.run({ container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      signal: signalAbortedOnRead(4), action: { httpGet: { port, path: "/abort-redirect" } } }), false);
    assert.equal(observations.length, pathsBeforeAbortRedirect + 1);
    const originalNow = Date.now;
    Date.now = () => originalNow() + (expireAtRedirect ? 5_000 : 0);
    try {
      assert.equal(await runner.run({ container, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
        action: { httpGet: { port, path: "/deadline-redirect" } } }), false);
    } finally {
      Date.now = originalNow;
    }
    assert.equal(await runner.run({ container, containerId: "container", podIp: "::1", timeoutSeconds: 1,
      action: { httpGet: { port, host: "[::1]" } } }), false);
    assert.equal(await runner.runLifecycle({ container, containerId: "container", podIp: "127.0.0.1", timeoutMs: 0,
      action: { httpGet: { port, path: "/zero-timeout" } } }), true);
    assert.equal(await runner.runLifecycle({ container, containerId: "container", podIp: "127.0.0.1", timeoutMs: 0,
      action: { httpGet: { port, path: "http://example.org/elsewhere" } } }), false);
  } finally {
    await close(server);
  }
});

test("HTTP and TCP probes abort pending connections and reject unusable ports", async () => {
  let receivedRequest!: () => void;
  const requestArrived = new Promise<void>((resolve) => { receivedRequest = resolve; });
  const httpServer = createHttpServer((_request, _response) => receivedRequest());
  const httpPort = await listen(httpServer);
  const runner = new ProbeRunner({} as CriV1Client);
  const stop = new AbortController();
  const closedServer = createHttpServer();
  const refusedPort = await listen(closedServer);
  await close(closedServer);
  try {
    const pending = runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 10,
      signal: stop.signal, action: { httpGet: { port: httpPort, path: "/wait" } } });
    await requestArrived;
    stop.abort();
    assert.equal(await pending, false);
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { tcpSocket: { port: 0 } } }), false);
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { tcpSocket: { port: "missing" } } }), false);
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "", timeoutSeconds: 1,
      action: { tcpSocket: { port: 8080, host: "" } } }), false);
    const racedAbort = new AbortController();
    const refusedConnection = runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      signal: racedAbort.signal, action: { tcpSocket: { port: refusedPort } } });
    racedAbort.abort();
    assert.equal(await refusedConnection, false);
    await new Promise<void>((resolve) => setImmediate(resolve));
  } finally {
    await close(httpServer);
  }
});

test("gRPC probes parse supported wire fields and reject malformed health frames", async () => {
  let current = { value: frame(Buffer.from([0x08, 0x01])), status: "0" };
  const server = createHttp2Server();
  server.on("stream", (stream) => {
    stream.respond({ ":status": 200, "content-type": "application/grpc", "grpc-status": current.status });
    stream.end(current.value);
  });
  const port = await listen(server);
  const runner = new ProbeRunner({} as CriV1Client);
  const run = async () => runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
    action: { grpc: { port, service: "health" } } });
  try {
    const cases: Array<{ value: Buffer; status: string; expected: boolean }> = [
      { value: frame(Buffer.from([0x08, 0x01])), status: "0", expected: true },
      { value: frame(Buffer.from([0x10, 0x7f, 0x08, 0x01])), status: "0", expected: true },
      { value: frame(Buffer.concat([Buffer.from([0x11]), Buffer.alloc(8), Buffer.from([0x08, 0x01])])), status: "0", expected: true },
      { value: frame(Buffer.from([0x12, 0x01, 0x00, 0x08, 0x01])), status: "0", expected: true },
      { value: frame(Buffer.from([0x15, 0x00, 0x00, 0x00, 0x00, 0x08, 0x01])), status: "0", expected: true },
      { value: frame(Buffer.from([0x10, 0x01])), status: "0", expected: false },
      { value: frame(Buffer.from([0x08, 0x02])), status: "0", expected: false },
      { value: Buffer.from([0, 0, 0]), status: "0", expected: false },
      { value: frame(Buffer.from([0x08, 0x01]), 1), status: "0", expected: false },
      { value: frame(Buffer.from([0x08, 0x01]), 0, 3), status: "0", expected: false },
      { value: frame(Buffer.from([0x80, 0x80, 0x80, 0x80, 0x80])), status: "0", expected: false },
      { value: frame(Buffer.from([0x10, 0x80])), status: "0", expected: false },
      { value: frame(Buffer.from([0x12, 0x80])), status: "0", expected: false },
      { value: frame(Buffer.from([0x13])), status: "0", expected: false },
      { value: frame(Buffer.from([0x11, 0x00, 0x08])), status: "0", expected: false },
      { value: frame(Buffer.from([0x08, 0x01])), status: "1", expected: false },
    ];
    for (const scenario of cases) {
      current = { value: scenario.value, status: scenario.status };
      assert.equal(await run(), scenario.expected);
    }
    current = { value: frame(Buffer.from([0x08, 0x01])), status: "0" };
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { grpc: { port: "50051" } } }), false);
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "", timeoutSeconds: 1,
      action: { grpc: { port } } }), false);
  } finally {
    await close(server);
  }
});

test("HTTP/2 probes reject invalid redirects and complete large responses", async () => {
  const server = createHttp2Server();
  let expireAtRedirect = false;
  server.on("stream", (stream, headers) => {
    if (headers[":path"] === "/unsupported") {
      stream.respond({ ":status": 302, location: "ftp://127.0.0.1/check" });
      stream.end();
      return;
    }
    if (headers[":path"] === "/deadline-redirect") {
      expireAtRedirect = true;
      stream.respond({ ":status": 302, location: "/deadline-result" });
      stream.end();
      return;
    }
    stream.respond({ ":status": 200 });
    stream.end(Buffer.alloc(10 * 1024, "x"));
  });
  const port = await listen(server);
  const runner = new ProbeRunner({} as CriV1Client, { h2c: true });
  const run = (path: string) => runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
    action: { httpGet: { port, path, protocol: "HTTP2" } } });
  try {
    assert.equal(await run("/unsupported"), false);
    assert.equal(await run("/large"), true);
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      signal: signalAbortedOnRead(2), action: { httpGet: { port, protocol: "HTTP2" } } }), false);
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      signal: signalAbortedOnRead(3), action: { httpGet: { port, protocol: "HTTP2" } } }), false);
    const originalNow = Date.now;
    Date.now = () => originalNow() + (expireAtRedirect ? 5_000 : 0);
    try {
      assert.equal(await run("/deadline-redirect"), false);
    } finally {
      Date.now = originalNow;
    }
  } finally {
    await close(server);
  }
});

test("HTTP/2 HTTPS probes connect with permissive probe TLS options", async () => {
  const directory = await mkdtemp(join(tmpdir(), "probe-http2-tls-"));
  const key = join(directory, "key.pem"), cert = join(directory, "cert.pem");
  let server: ReturnType<typeof createSecureHttp2Server> | undefined;
  try {
    await promisify(execFile)("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
      "-nodes", "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=localhost"]);
    server = createSecureHttp2Server({ key: await readFile(key), cert: await readFile(cert) });
    server.on("stream", (stream) => {
      stream.respond({ ":status": 200 });
      stream.end();
    });
    const port = await listen(server);
    const runner = new ProbeRunner({} as CriV1Client, { h2c: true });
    assert.equal(await runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1,
      action: { httpGet: { port, scheme: "HTTPS", protocol: "HTTP2" } } }), true);
  } finally {
    if (server?.listening) await close(server);
    await rm(directory, { recursive: true, force: true });
  }
});

test("probe dispatch filters commands and preserves optional lifecycle arguments", async () => {
  const calls: Array<{ command: string[]; timeout: number; signal?: AbortSignal; timeoutMs?: number }> = [];
  const runner = new ProbeRunner({ async execSync(request: { cmd: string[]; timeout: number }, options?: { signal?: AbortSignal; timeoutMs?: number }) {
    calls.push({ command: request.cmd, timeout: request.timeout, signal: options?.signal, timeoutMs: options?.timeoutMs });
    return { exit_code: 0 };
  } } as unknown as CriV1Client);
  const common = { container: {}, containerId: "container", podIp: "127.0.0.1" };
  assert.equal(await runner.run({ ...common, timeoutSeconds: 0, action: { exec: { command: ["check", 2, null] } } }), true);
  assert.equal(await runner.run({ ...common, timeoutSeconds: 1, action: { exec: { command: "malformed" } } }), false);
  const stop = new AbortController();
  assert.equal(await runner.runLifecycle({ ...common, signal: stop.signal, action: { exec: { command: ["stop", false] } } }), true);
  assert.equal(await runner.runLifecycle({ ...common, action: { exec: { command: "malformed" } } }), false);
  assert.deepEqual(calls.map((entry) => [entry.command, entry.timeout, entry.timeoutMs, entry.signal !== undefined]), [
    [["check"], 1, undefined, false], [["stop"], 0, undefined, true],
  ]);
  assert.equal(await runner.run({ ...common, timeoutSeconds: 1, action: { unknown: {} } }), false);
  assert.equal(await runner.runLifecycle({ ...common, action: { sleep: { seconds: "1" } } }), false);
  assert.equal(await runner.runLifecycle({ ...common, signal: AbortSignal.abort(), action: { sleep: { seconds: 0 } } }), false);
  assert.equal(await runner.runLifecycle({ ...common, signal: signalAbortedOnRead(2), action: { sleep: { seconds: 1 } } }), false);
  const failureRunner = new ProbeRunner({ async execSync() { throw new Error("runtime failure"); } } as unknown as CriV1Client);
  assert.equal(await failureRunner.runLifecycle({ ...common, action: { exec: { command: ["fail"] } } }), false);
});

test("long lifecycle sleeps continue in bounded timer intervals", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const runner = new ProbeRunner({} as CriV1Client);
  const pending = runner.runLifecycle({ container: {}, containerId: "container", podIp: "127.0.0.1",
    action: { sleep: { seconds: 2_147_001 } } });
  context.mock.timers.tick(2_147_000_000);
  context.mock.timers.tick(1_000);
  assert.equal(await pending, true);
});

test("gRPC cancellation terminates an open HTTP/2 probe", async () => {
  let requestArrived!: () => void;
  const arrived = new Promise<void>((resolve) => { requestArrived = resolve; });
  const server = createHttp2Server();
  server.on("stream", () => requestArrived());
  const port = await listen(server);
  const runner = new ProbeRunner({} as CriV1Client);
  const stop = new AbortController();
  try {
    const pending = runner.run({ container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 10,
      signal: stop.signal, action: { grpc: { port } } });
    await arrived;
    stop.abort();
    assert.equal(await pending, false);
  } finally {
    await close(server);
  }
});
