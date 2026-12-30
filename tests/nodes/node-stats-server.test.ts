import assert from "node:assert/strict";
import { once } from "node:events";
import { request as httpRequest } from "node:http";
import { createServer as createTcpServer } from "node:net";
import test from "node:test";
import { WebSocket, WebSocketServer } from "ws";
import { ApiError } from "../../src/api/errors.js";
import { KubernetesApiError } from "../../src/node/kubernetes-api-client.js";
import { NodeStatsServer } from "../../src/node/node-stats-server.js";
import { PodStreamError } from "../../src/node/pod-runtime-reconciler.js";

async function freePort(): Promise<number> {
  const server = createTcpServer();
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error === undefined ? resolve() : reject(error)));
  return address.port;
}

function unauthorizedUpgrade(port: number): Promise<number> {
  return new Promise((resolve, reject) => {
    const request = httpRequest({
      host: "127.0.0.1",
      port,
      path: "/exec/default/example-pod/pod-uid/container",
      method: "GET",
      headers: {
        connection: "Upgrade",
        upgrade: "websocket",
        "sec-websocket-key": Buffer.from("0123456789abcdef").toString("base64"),
        "sec-websocket-version": "13",
      },
    }, (response) => {
      response.resume();
      response.once("end", () => resolve(response.statusCode ?? 500));
    });
    request.once("upgrade", () => resolve(101));
    request.once("error", reject);
    request.end();
  });
}

function upgradeResponse(port: number, path: string, method = "GET"): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const request = httpRequest({ host: "127.0.0.1", port, path, method, headers: {
      authorization: "Bearer node-secret", connection: "Upgrade", upgrade: "websocket",
    } }, (response) => {
      let body = "";
      response.setEncoding("utf8");
      response.on("data", (chunk: string) => { body += chunk; });
      response.once("end", () => resolve({ status: response.statusCode ?? 500, body }));
    });
    request.once("upgrade", (_response, socket) => {
      socket.destroy();
      resolve({ status: 101, body: "" });
    });
    request.once("error", reject);
    request.end();
  });
}

function protocolUpgradeResponse(port: number, path: string, protocol: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const request = httpRequest({ host: "127.0.0.1", port, path, headers: {
      authorization: "Bearer node-secret", connection: "Upgrade", upgrade: "websocket", "sec-websocket-protocol": protocol,
      "sec-websocket-version": "13", "sec-websocket-key": Buffer.from("0123456789abcdef").toString("base64"),
    } }, (response) => {
      let body = "";
      response.setEncoding("utf8");
      response.on("data", (chunk: string) => { body += chunk; });
      response.once("end", () => resolve({ status: response.statusCode ?? 500, body }));
    });
    request.once("upgrade", (_response, socket) => {
      socket.destroy();
      resolve({ status: 101, body: "" });
    });
    request.once("error", reject);
    request.end();
  });
}

test("loopback Pod streaming requires a bearer token", async () => {
  const port = await freePort();
  let streamResolutionCalls = 0;
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" },
    () => ({}),
    () => [],
    async () => {
      streamResolutionCalls += 1;
      return "http://127.0.0.1:1/";
    });
  await server.listen();

  try {
    assert.equal(await unauthorizedUpgrade(port), 401);
    assert.equal(streamResolutionCalls, 0);
  } finally {
    server.close();
  }
});

test("node Pod lists require authentication and distinguish desired and running Pods", async () => {
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" }, () => ({}), () => [],
    undefined, undefined, (running) => running ? [{ metadata: { name: "running" } }] : [{ metadata: { name: "desired" } }]);
  await server.listen();
  try {
    const base = `http://127.0.0.1:${port}`;
    assert.equal((await fetch(base + "/pods")).status, 401);
    for (const [path, name] of [["/pods", "desired"], ["/runningpods/", "running"]]) {
      const response = await fetch(base + path, { headers: { authorization: "Bearer node-secret" } });
      assert.equal(response.status, 200);
      assert.deepEqual(await response.json(), { apiVersion: "v1", kind: "PodList", metadata: {}, items: [{ metadata: { name } }] });
    }
    assert.equal((await fetch(base + "/pods", { method: "POST", headers: { authorization: "Bearer node-secret" } })).status, 405);
  } finally { server.close(); }
});

test("node summaries share collection and expose resource and volume metrics", async () => {
  const port = await freePort();
  const time = "2026-01-01T00:00:00Z";
  let collections = 0;
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token" }, async () => {
    collections++;
    await new Promise((resolve) => setTimeout(resolve, 20));
    return { node: { nodeName: "worker", startTime: time, cpu: { usageCoreNanoSeconds: 2_000_000_000n },
      memory: { workingSetBytes: 1024n }, fs: { capacityBytes: 999n } },
    pods: [{ podRef: { name: "web", namespace: "default" }, startTime: time, cpu: { usageCoreNanoSeconds: 500_000_000n },
      network: { rxBytes: 22n }, containers: [{ name: "app", startTime: time, memory: { workingSetBytes: 512n },
        rootfs: { usedBytes: 10n } }] }] };
  }, () => [
    { name: "volume", time, pvcRef: { namespace: "default", name: "claim" }, capacityBytes: 1024n, usedBytes: 200n, inodes: 50n },
    { name: "duplicate", time, pvcRef: { namespace: "default", name: "claim" }, capacityBytes: 9999n },
    { name: "ephemeral", time, capacityBytes: 123n },
  ]);
  await server.listen();
  const base = `http://127.0.0.1:${port}`, headers = { authorization: "Bearer node-token" };
  try {
    const [full, limited, metrics] = await Promise.all([
      fetch(base + "/stats/summary", { headers }),
      fetch(base + "/stats/summary?only_cpu_and_memory=true", { headers, method: "POST" }),
      fetch(base + "/metrics/resource", { headers }),
    ]);
    assert.equal(full.status, 200);
    const fullBody = await full.json() as { node: { fs: unknown }; pods: Array<{ network: unknown }> };
    assert.deepEqual(fullBody.node.fs, { capacityBytes: 999 });
    assert.deepEqual(fullBody.pods[0]?.network, { rxBytes: 22 });
    const limitedBody = await limited.json() as { node: Record<string, unknown>; pods: Array<Record<string, unknown>> };
    assert.equal(limitedBody.node.fs, undefined);
    assert.equal(limitedBody.pods[0]?.network, undefined);
    assert.deepEqual(limitedBody.pods[0]?.containers, [{ name: "app", startTime: time, memory: { workingSetBytes: 512 } }]);
    const resource = await metrics.text();
    assert.match(resource, /node_cpu_usage_seconds_total 2/);
    assert.match(resource, /container_memory_working_set_bytes\{container="app",namespace="default",pod="web"\} 512/);
    assert.equal(collections, 1);
    const volumes = await (await fetch(base + "/metrics", { headers })).text();
    assert.match(volumes, /kubelet_volume_stats_capacity_bytes\{namespace="default",persistentvolumeclaim="claim"\} 1024/);
    assert.doesNotMatch(volumes, /9999|123/);
    assert.equal((await fetch(base + "/healthz", { headers })).status, 200);
    assert.equal((await fetch(base + "/missing", { headers })).status, 404);
  } finally { server.close(); }
});

test("node container logs stream data and return resolver errors", async () => {
  const port = await freePort();
  const calls: unknown[] = [];
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token" }, () => ({}), () => [], undefined,
    async (namespace, name, uid, container, query) => {
      calls.push({ namespace, name, uid, container, follow: query.get("follow") });
      if (container === "missing") throw new PodStreamError(404, "container not found");
      return (async function* () { yield Buffer.from("first\n"); yield Buffer.from("second\n"); })();
    });
  await server.listen();
  const base = `http://127.0.0.1:${port}`, headers = { authorization: "Bearer node-token" };
  try {
    const logs = await fetch(base + "/containerLogs/default/web/app?uid=pod-uid&follow=true", { headers });
    assert.equal(logs.status, 200);
    assert.equal(await logs.text(), "first\nsecond\n");
    assert.deepEqual(calls[0], { namespace: "default", name: "web", uid: "pod-uid", container: "app", follow: "true" });
    const missing = await fetch(base + "/containerLogs/default/web/missing", { headers });
    assert.equal(missing.status, 404);
    assert.equal(await missing.text(), "container not found");
  } finally { server.close(); }
});

test("node streaming forwards exec, attach and port-forward sessions", { timeout: 15_000 }, async () => {
  const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(upstream, "listening");
  const address = upstream.address();
  assert.ok(address !== null && typeof address !== "string");
  upstream.on("connection", (socket) => socket.on("message", (data) => socket.send(data)));
  const port = await freePort();
  const requests: unknown[] = [];
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token" }, () => ({}), () => [],
    async ({ operation, namespace, podName, podUid, containerName, query }) => {
      requests.push({ operation, namespace, podName, podUid, containerName, command: query.get("command") });
      return `http://127.0.0.1:${address.port}/stream`;
    });
  try {
    await server.listen();
    for (const [path, operation, containerName] of [
      ["/exec/default/web/uid/app", "exec", "app"],
      ["/attach/default/web/uid/app", "attach", "app"],
      ["/portForward/default/web/uid", "portforward", undefined],
    ] as const) {
      const socket = new WebSocket(`ws://127.0.0.1:${port}${path}?command=hello`, { headers: { authorization: "Bearer node-token" } });
      await once(socket, "open");
      const message = once(socket, "message");
      socket.send("stream data");
      const [data] = await message as [Buffer];
      assert.equal(data.toString(), "stream data");
      const closed = once(socket, "close");
      socket.close();
      await closed;
      assert.deepEqual(requests.at(-1), { operation, namespace: "default", podName: "web", podUid: "uid", containerName, command: "hello" });
    }
  } finally {
    server.close();
    for (const socket of upstream.clients) socket.terminate();
    await new Promise<void>((resolve) => upstream.close(() => resolve()));
  }
});

test("node streaming reports a missing Pod as a Kubernetes status", async () => {
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token" }, () => ({}), () => [],
    async () => { throw new PodStreamError(404, "Pod not found"); });
  await server.listen();
  try {
    const result = await new Promise<{ status: number; body: string }>((resolve, reject) => {
      const request = httpRequest({ host: "127.0.0.1", port, path: "/exec/default/web/uid/app", headers: {
        authorization: "Bearer node-token", connection: "Upgrade", upgrade: "websocket",
      } }, (response) => {
        let body = "";
        response.setEncoding("utf8");
        response.on("data", (chunk: string) => { body += chunk; });
        response.once("end", () => resolve({ status: response.statusCode ?? 0, body }));
      });
      request.once("error", reject);
      request.end();
    });
    assert.equal(result.status, 404);
    assert.deepEqual(JSON.parse(result.body), { apiVersion: "v1", kind: "Status", metadata: {}, status: "Failure",
      message: "Pod not found", reason: "NotFound", code: 404 });
  } finally { server.close(); }
});

test("node streaming validates paths and methods before resolving a Pod", async () => {
  const port = await freePort();
  let resolutions = 0;
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" }, () => ({}), () => [],
    async () => { resolutions += 1; return "http://127.0.0.1:1/"; });
  await server.listen();
  try {
    const incomplete = await upgradeResponse(port, "/exec//pod/uid/app");
    assert.equal(incomplete.status, 404);
    assert.match(incomplete.body, /streaming endpoint was not found/);
    const malformed = await upgradeResponse(port, "/exec/%ZZ/pod/uid/app");
    assert.equal(malformed.status, 400);
    assert.match(malformed.body, /invalid encoding/);
    const missing = await upgradeResponse(port, "/unknown");
    assert.equal(missing.status, 404);
    const method = await upgradeResponse(port, "/exec/ns/pod/uid/app", "DELETE");
    assert.equal(method.status, 405);
    assert.equal(resolutions, 0);
  } finally { server.close(); }

  const missingResolverPort = await freePort();
  const missingResolver = new NodeStatsServer({ host: "127.0.0.1", port: missingResolverPort, bearerToken: "node-secret" },
    () => ({}), () => []);
  await missingResolver.listen();
  try {
    const result = await upgradeResponse(missingResolverPort, "/exec/ns/pod/uid/app");
    assert.equal(result.status, 404);
    assert.match(result.body, /streaming endpoint was not found/);
  } finally { missingResolver.close(); }
});

test("node stats routes distinguish missing handlers, malformed identities, and resolver errors", async () => {
  const port = await freePort();
  const missingHandlers = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token" }, () => ({}), () => []);
  await missingHandlers.listen();
  const base = `http://127.0.0.1:${port}`, headers = { authorization: "Bearer node-token" };
  try {
    assert.equal((await fetch(base + "/pods", { headers })).status, 404);
    assert.equal((await fetch(base + "/containerLogs/ns/pod/app", { headers })).status, 404);
    assert.equal((await fetch(base + "/containerLogs/ns/pod/app/extra", { headers })).status, 404);
  } finally { missingHandlers.close(); }

  const errorPort = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port: errorPort, bearerToken: "node-token" }, () => ({}), () => [], undefined,
    async (_namespace, _name, _uid, container) => {
      if (container === "api-error") throw new ApiError("Forbidden", "Pod log access denied");
      if (container === "kubernetes-error") throw new KubernetesApiError(502, "BadGateway", "node API unavailable");
      if (container === "non-error") throw "unknown log failure";
      return (async function* () { yield Buffer.from("partial"); throw new Error("stream broke"); })();
    });
  await server.listen();
  const errorBase = `http://127.0.0.1:${errorPort}`;
  try {
    const malformed = await fetch(errorBase + "/containerLogs/%ZZ/pod/app", { headers });
    assert.equal(malformed.status, 400);
    for (const [container, status, message] of [
      ["api-error", 403, "Pod log access denied"],
      ["kubernetes-error", 502, "node API unavailable"],
      ["non-error", 400, "unable to read Pod logs"],
    ] as const) {
      const response = await fetch(`${errorBase}/containerLogs/ns/pod/${container}`, { headers });
      assert.equal(response.status, status);
      assert.equal(await response.text(), message);
    }
    const streamError = await fetch(errorBase + "/containerLogs/ns/pod/stream-error", { headers });
    await assert.rejects(streamError.text());
  } finally { server.close(); }
});

test("node stats validates listener and secure binding configuration", () => {
  const create = (options: ConstructorParameters<typeof NodeStatsServer>[0]) => new NodeStatsServer(options, () => ({}), () => []);
  for (const port of [0, -1, 65_536, 1.5]) assert.throws(() => create({ port }));
  assert.throws(() => create({ systemLogDirectory: "relative/logs" }));
  assert.throws(() => create({ tlsCertificateFile: "/tmp/cert.pem" }));
  assert.throws(() => create({ tlsKeyFile: "/tmp/key.pem" }));
  assert.throws(() => create({ bearerToken: "  " }));
  assert.throws(() => create({ host: "192.0.2.10", bearerToken: "secret" }));
  for (const host of ["localhost", "::1", "[::1]", "127.4.5.6", "::ffff:127.0.0.1"]) {
    assert.doesNotThrow(() => create({ host }));
  }
  assert.doesNotThrow(() => create({ host: "192.0.2.10", tlsCertificateFile: "/tmp/cert.pem",
    tlsKeyFile: "/tmp/key.pem", bearerToken: "secret" }));
  assert.doesNotThrow(() => create({ host: "::ffff:192.0.2.10", tlsCertificateFile: "/tmp/cert.pem",
    tlsKeyFile: "/tmp/key.pem", bearerToken: "secret" }));
});

test("node stats reports duplicate startup and releases failed startup state", async () => {
  const runningPort = await freePort();
  const running = new NodeStatsServer({ host: "127.0.0.1", port: runningPort }, () => ({}), () => []);
  await running.listen();
  try { await assert.rejects(running.listen(), /already running/); }
  finally { running.close(); }

  const port = await freePort();
  const blocker = createTcpServer();
  await new Promise<void>((resolve, reject) => {
    blocker.once("error", reject);
    blocker.listen(port, "127.0.0.1", resolve);
  });
  const failed = new NodeStatsServer({ host: "127.0.0.1", port }, () => ({}), () => []);
  try {
    await assert.rejects(failed.listen());
  } finally {
    failed.close();
    await new Promise<void>((resolve, reject) => blocker.close((error) => error === undefined ? resolve() : reject(error)));
  }
});

test("node debug routes respect endpoint gates and Pod log identity", async () => {
  const port = await freePort();
  const disabled = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token", enableDebuggingHandlers: false },
    () => ({}), () => []);
  await disabled.listen();
  try {
    const base = `http://127.0.0.1:${port}`, headers = { authorization: "Bearer node-token" };
    for (const path of ["/logs", "/runningpods", "/containerLogs/ns/pod/app"]) {
      const response = await fetch(base + path, { headers });
      assert.equal(response.status, 405);
      assert.equal(await response.text(), "Debug endpoints are disabled.\n");
    }
  } finally { disabled.close(); }

  const logsPort = await freePort();
  const logsDisabled = new NodeStatsServer({ host: "127.0.0.1", port: logsPort, bearerToken: "node-token",
    enableSystemLogHandler: false }, () => ({}), () => []);
  await logsDisabled.listen();
  try {
    const response = await fetch(`http://127.0.0.1:${logsPort}/logs`, { headers: { authorization: "Bearer node-token" } });
    assert.equal(response.status, 405);
    assert.equal(await response.text(), "logs endpoint is disabled.\n");
  } finally { logsDisabled.close(); }

  const identityPort = await freePort();
  const identity = new NodeStatsServer({ host: "127.0.0.1", port: identityPort, bearerToken: "node-token" }, () => ({}), () => [],
    undefined, async () => (async function* () { yield Buffer.from("unused"); })());
  await identity.listen();
  try {
    const response = await fetch(`http://127.0.0.1:${identityPort}/containerLogs//pod/app`, {
      headers: { authorization: "Bearer node-token" },
    });
    assert.equal(response.status, 400);
    assert.equal(await response.text(), "Pod log identity is required");
  } finally { identity.close(); }
});

test("node streaming maps resolver failures to status responses", async () => {
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" }, () => ({}), () => [],
    async ({ containerName }) => {
      if (containerName === "invalid-url") return "not a valid URL";
      if (containerName === "plain-rejection") throw "upstream rejected";
      const status = Number(containerName);
      throw new PodStreamError(status, `stream failed with ${status}`);
    });
  await server.listen();
  try {
    for (const [status, reason] of [[400, "BadRequest"], [403, "Forbidden"], [405, "MethodNotAllowed"], [500, "InternalError"]] as const) {
      const result = await upgradeResponse(port, `/exec/ns/pod/uid/${status}`);
      assert.equal(result.status, status);
      assert.equal((JSON.parse(result.body) as { reason: string }).reason, reason);
    }
    for (const [name, message] of [["invalid-url", "Invalid URL"], ["plain-rejection", "node streaming request failed"]] as const) {
      const result = await upgradeResponse(port, `/exec/ns/pod/uid/${name}`);
      assert.equal(result.status, 502);
      assert.equal((JSON.parse(result.body) as { message: string }).message, message);
    }
  } finally { server.close(); }

  const disabledPort = await freePort();
  const disabled = new NodeStatsServer({ host: "127.0.0.1", port: disabledPort, bearerToken: "node-secret",
    enableDebuggingHandlers: false }, () => ({}), () => [], async () => "http://127.0.0.1:1/");
  await disabled.listen();
  try {
    const result = await upgradeResponse(disabledPort, "/exec/ns/pod/uid/app");
    assert.equal(result.status, 405);
    assert.match(result.body, /Debug endpoints are disabled/);
  } finally { disabled.close(); }
});

test("node streaming routes SPDY tunnels and remote command V5 upgrades", { timeout: 15_000 }, async () => {
  const runtime = createTcpServer((socket) => socket.once("data", (chunk) => {
    const status = chunk.toString().startsWith("POST /good ")
      ? "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n"
      : "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    socket.end(status);
  }));
  await new Promise<void>((resolve, reject) => {
    runtime.once("error", reject);
    runtime.listen(0, "127.0.0.1", resolve);
  });
  const address = runtime.address();
  assert.ok(address !== null && typeof address !== "string");
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" }, () => ({}), () => [],
    async ({ podName }) => `http://127.0.0.1:${address.port}/${podName === "good" ? "good" : "stream"}`);
  await server.listen();
  try {
    const spdy = await protocolUpgradeResponse(port, "/portForward/ns/pod/uid", "SPDY/3.1+portforward.k8s.io");
    assert.equal(spdy.status, 502);
    assert.match(spdy.body, /rejected the SPDY upgrade with status 503/);
    const acceptedSpdy = await protocolUpgradeResponse(port, "/portForward/ns/good/uid", "SPDY/3.1+portforward.k8s.io");
    assert.equal(acceptedSpdy.status, 101);

    const socket = new WebSocket(`ws://127.0.0.1:${port}/exec/ns/pod/uid/container`, "v5.channel.k8s.io", {
      headers: { authorization: "Bearer node-secret" },
    });
    await once(socket, "open");
    const [raw] = await once(socket, "message") as [Buffer];
    assert.match(raw.toString(), /rejected the SPDY upgrade with status 503/);
    await once(socket, "close");
  } finally {
    server.close();
    await new Promise<void>((resolve) => runtime.close(() => resolve()));
  }
});

test("summary filtering tolerates sparse values and metrics report scrape failures", async () => {
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token" },
    () => ({ node: null, pods: [{}, { containers: "invalid" }] }), () => [], undefined, undefined, undefined, () => false);
  await server.listen();
  try {
    const base = `http://127.0.0.1:${port}`, headers = { authorization: "Bearer node-token" };
    const limited = await fetch(base + "/stats/summary?only_cpu_and_memory=true", { headers });
    assert.equal(limited.status, 200);
    assert.deepEqual(await limited.json(), { node: {}, pods: [
      { containers: [] }, { containers: [] },
    ] });
    const metrics = await fetch(base + "/metrics/resource", { headers });
    assert.equal(metrics.status, 200);
    assert.match(await metrics.text(), /scrape_error 1/);
  } finally { server.close(); }

  let collections = 0;
  const errorPort = await freePort();
  const errors = new NodeStatsServer({ host: "127.0.0.1", port: errorPort, bearerToken: "node-token" }, () => {
    collections += 1;
    throw new Error("summary unavailable");
  }, () => [], undefined, undefined, () => { throw new Error("pod listing failed"); });
  await errors.listen();
  try {
    const base = `http://127.0.0.1:${errorPort}`, headers = { authorization: "Bearer node-token" };
    assert.equal((await fetch(base + "/stats/summary", { headers })).status, 500);
    const metrics = await fetch(base + "/metrics/resource", { headers });
    assert.equal(metrics.status, 200);
    assert.match(await metrics.text(), /scrape_error 1/);
    assert.equal((await fetch(base + "/pods", { headers })).status, 500);
    assert.equal(collections, 2);
  } finally { errors.close(); }
});

test("debug Pod endpoints require an explicit bearer token when authentication is otherwise disabled", async () => {
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port }, () => ({}), () => [], undefined, undefined, () => []);
  await server.listen();
  try {
    const base = `http://127.0.0.1:${port}`;
    assert.equal((await fetch(base + "/pods")).status, 401);
    assert.equal((await fetch(base + "/runningpods")).status, 401);
    assert.equal((await fetch(base + "/containerLogs/ns/pod/app")).status, 401);
    assert.equal((await fetch(base + "/logs/containers")).status, 401);
  } finally { server.close(); }
});

test("node stats server contains unexpected HTTP and upgrade handler failures", async (context) => {
  const port = await freePort();
  context.mock.method(console, "error", () => {});
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" }, () => ({}), () => []);
  const internal = server as unknown as {
    handle: (request: unknown, response: { writeHead: (statusCode: number, headers?: Record<string, string>) => unknown }) => Promise<void>;
    handleUpgrade: () => Promise<void>;
  };
  internal.handle = async () => { throw new Error("request handler broke"); };
  internal.handleUpgrade = async () => { throw new Error("upgrade handler broke"); };
  await server.listen();
  try {
    const response = await fetch(`http://127.0.0.1:${port}/healthz`, { headers: { authorization: "Bearer node-secret" } });
    assert.equal(response.status, 500);
    const upgrade = await upgradeResponse(port, "/exec/default/web/uid/app");
    assert.equal(upgrade.status, 500);
    assert.match(upgrade.body, /node stats server could not process the request/);

    internal.handle = async (_request, response) => {
      response.writeHead(200, { "content-length": "10" });
      throw new Error("request handler broke after sending headers");
    };
    await assert.rejects(async () => {
      const partialResponse = await fetch(`http://127.0.0.1:${port}/healthz`, { headers: { authorization: "Bearer node-secret" } });
      await partialResponse.arrayBuffer();
    });
  } finally { server.close(); }
});

test("node stats returns a client error for malformed absolute request targets", async () => {
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-secret" }, () => ({}), () => []);
  await server.listen();
  try {
    const status = await new Promise<number>((resolve, reject) => {
      const request = httpRequest({ host: "127.0.0.1", port, path: "http://[", headers: { authorization: "Bearer node-secret" } },
        (response) => {
          response.resume();
          response.once("end", () => resolve(response.statusCode ?? 0));
        });
      request.once("error", reject);
      request.end();
    });
    assert.equal(status, 400);
    const upgrade = await upgradeResponse(port, "http://[");
    assert.equal(upgrade.status, 400);
    assert.match(upgrade.body, /streaming request URL is invalid/);
  } finally { server.close(); }
});
