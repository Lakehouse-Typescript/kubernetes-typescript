import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { appendFile, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer as createHttp2Server } from "node:http2";
import { connect, createServer, type AddressInfo, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { NodeStatsServer } from "../../../src/node/node-stats-server.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { ProbeRunner } from "../../../src/node/probe-runner.js";
import { serveSystemLogs } from "../../../src/node/system-log-server.js";
import type { CriV1Client } from "../../../src/runtime/cri-client.js";

const runFile = promisify(execFile);

async function listen(context: TestContext, server: Server): Promise<number> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  context.after(() => { server.close(); });
  return (server.address() as AddressInfo).port;
}

async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

function uncaughtErrors(context: TestContext): Error[] {
  const errors: Error[] = [];
  const listeners = process.listeners("uncaughtException");
  process.removeAllListeners("uncaughtException");
  process.on("uncaughtException", (error) => { errors.push(error); });
  context.after(() => {
    process.removeAllListeners("uncaughtException");
    for (const listener of listeners) process.on("uncaughtException", listener);
  });
  return errors;
}

const target = { container: {}, containerId: "container", podIp: "127.0.0.1", timeoutSeconds: 1 };

test("clients that reset an upgrade connection cannot stop the node agent", { timeout: 20_000 }, async (context) => {
  const errors = uncaughtErrors(context);
  const port = await closedPort();
  const server = new NodeStatsServer({ port, bearerToken: "secret" }, () => ({}), () => [], async () => {
    await delay(50);
    return "http://127.0.0.1:1/";
  });
  await server.listen();
  context.after(() => server.close());
  for (const authorization of ["", "Authorization: Bearer secret\r\n"]) {
    for (let attempt = 0; attempt < 20; attempt++) {
      const client = connect(port, "127.0.0.1");
      client.on("error", () => undefined);
      await new Promise<void>((resolve) => client.once("connect", resolve));
      client.write(`GET /exec/ns/pod/uid/app HTTP/1.1\r\nHost: node\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n${authorization}\r\n`);
      await delay(3);
      client.resetAndDestroy();
    }
  }
  await delay(150);
  assert.deepEqual(errors, []);
});

test("system logs that grow while they are read stay within the announced length", { timeout: 20_000 }, async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "node-logs-"));
  context.after(() => rm(directory, { recursive: true, force: true }));
  const size = 8 * 1024 * 1024, file = join(directory, "growing.log");
  await writeFile(file, Buffer.alloc(size, "a"));
  await writeFile(join(directory, "empty.log"), "");
  const port = await listen(context, createHttpServer((request, response) => {
    void serveSystemLogs(request, response, new URL(request.url!, "http://node"), directory);
  }));
  const client = connect(port, "127.0.0.1");
  context.after(() => { client.destroy(); });
  client.write("GET /logs/growing.log HTTP/1.1\r\nHost: node\r\n\r\n");
  let headLength = 0, received = 0;
  client.on("data", (chunk: Buffer) => {
    received += chunk.length;
    if (headLength > 0) return;
    headLength = chunk.indexOf("\r\n\r\n") + 4;
    client.pause();
    void appendFile(file, "HTTP/1.1 200 OK\r\n\r\nforged").then(() => client.resume());
  });
  while (headLength === 0 || received < headLength + size) await delay(10);
  await delay(100);
  assert.equal(received - headLength, size);
  assert.equal((await fetch(`http://127.0.0.1:${port}/logs/empty.log`).then((response) => response.text())), "");
});

test("HTTP probes settle when a container switches protocols", { timeout: 5_000 }, async (context) => {
  const port = await listen(context, createServer((socket) => {
    socket.on("error", () => undefined);
    socket.write("HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: other\r\n\r\n");
  }));
  const runner = new ProbeRunner({} as CriV1Client);
  assert.equal(await runner.run({ ...target, action: { httpGet: { port } } }), false);
  assert.equal(await runner.runLifecycle({ ...target, action: { httpGet: { port } } }), true);
});

test("every HTTP probe opens its own connection", async (context) => {
  let connections = 0;
  const server = createHttpServer((_request, response) => { response.end("ok"); });
  server.on("connection", () => { connections++; });
  const port = await listen(context, server);
  const runner = new ProbeRunner({} as CriV1Client);
  for (let attempt = 0; attempt < 3; attempt++) assert.equal(await runner.run({ ...target, action: { httpGet: { port } } }), true);
  assert.equal(connections, 3);
});

test("HTTP/2 probes drop connection headers and report failed connections", async (context) => {
  const errors = uncaughtErrors(context);
  const runner = new ProbeRunner({} as CriV1Client, { h2c: true });
  const action = (port: number) => ({ httpGet: { port, protocol: "HTTP2", httpHeaders: [
    { name: "Connection", value: "close" }, { name: "Host", value: "app.example" }] } });
  assert.equal(await runner.run({ ...target, action: action(await closedPort()) }), false);
  const server = createHttp2Server();
  let authority: string | undefined;
  server.on("stream", (stream, headers) => { authority = headers[":authority"]; stream.respond({ ":status": 200 }); stream.end(); });
  assert.equal(await runner.run({ ...target, action: action(await listen(context, server as unknown as Server)) }), true);
  assert.equal(authority, "app.example");
  await delay(50);
  assert.deepEqual(errors, []);
});

test("gRPC probes stop reading oversized responses", { timeout: 20_000 }, async (context) => {
  const server = createHttp2Server();
  server.on("sessionError", () => undefined);
  server.on("stream", (stream) => {
    const chunk = Buffer.alloc(64 * 1024);
    const write = (): void => {
      while (!stream.destroyed) {
        if (!stream.write(chunk)) { stream.once("drain", write); return; }
      }
    };
    stream.on("error", () => undefined);
    stream.respond({ ":status": 200, "content-type": "application/grpc" });
    write();
  });
  const port = await listen(context, server as unknown as Server);
  const startedAt = Date.now();
  assert.equal(await new ProbeRunner({} as CriV1Client).run({ ...target, timeoutSeconds: 5, action: { grpc: { port } } }), false);
  assert.ok(Date.now() - startedAt < 4_000, "the probe read until its timeout");
});

test("exec probes tell a timeout from an unavailable runtime", async () => {
  let failure: Error & { code?: number };
  const runner = new ProbeRunner({ async execSync() { throw failure; } } as unknown as CriV1Client);
  const run = () => runner.run({ ...target, action: { exec: { command: ["check"] } } });
  failure = Object.assign(new Error("command timed out"), { code: 4 });
  assert.equal(await run(), false);
  failure = Object.assign(new Error("runtime is restarting"), { code: 14 });
  assert.equal(await run(), undefined);
});

test("a probe that could not run leaves the container alone, and slow probes keep their period", async () => {
  let result: boolean | undefined = undefined, duration = 0;
  const reconciler = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    probeRunner: { async run() { await delay(duration); return result; } },
  }) as unknown as { evaluateProbe(state: object, signal: AbortSignal): Promise<void> };
  const state = { containerId: "app", nextProbeAt: 0, consecutiveSuccesses: 0, consecutiveFailures: 1, passed: true, failed: false,
    target: { container: {}, runtimeId: "app", podIp: "127.0.0.1", type: "liveness", probe: { failureThreshold: 2, periodSeconds: 1 } } };
  const evaluate = () => reconciler.evaluateProbe(state, new AbortController().signal);
  await evaluate();
  assert.deepEqual([state.consecutiveFailures, state.passed, state.failed], [1, true, false]);
  result = false;
  duration = 300;
  const startedAt = Date.now();
  await evaluate();
  assert.equal(state.failed, true);
  assert.ok(state.nextProbeAt - startedAt < 1_200, String(state.nextProbeAt - startedAt));
});

test("child processes that cannot start do not stop the node agent", { skip: process.platform !== "linux", timeout: 30_000 }, async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "node-descriptors-"));
  context.after(() => rm(directory, { recursive: true, force: true }));
  const script = join(directory, "script.mts");
  await writeFile(script, `
    import { openSync } from "node:fs";
    import { LinuxNetlinkTransport } from ${JSON.stringify(join(process.cwd(), "src/node/linux-netlink.ts"))};
    try { for (;;) openSync("/dev/null", "r"); } catch {}
    const netlink = new LinuxNetlinkTransport("python3", new AbortController().signal);
    const error = await netlink.rawRequest(0, Buffer.alloc(0), false).then(() => undefined, (error) => error);
    netlink.close();
    await new Promise((resolve) => setTimeout(resolve, 50));
    process.exit(error instanceof Error ? 0 : 3);
  `);
  await runFile("sh", ["-c", 'ulimit -n 256; exec "$0" --import tsx "$1"', process.execPath, script], { cwd: process.cwd() });
});
