import assert from "node:assert/strict";
import { once } from "node:events";
import { request as httpRequest } from "node:http";
import { createServer as createTcpServer } from "node:net";
import test from "node:test";
import { WebSocket, WebSocketServer } from "ws";
import { ApiError } from "../src/api/errors.js";
import { KubernetesApiError } from "../src/node/kubernetes-api-client.js";
import { NodeStatsServer } from "../src/node/node-stats-server.js";
import { PodStreamError } from "../src/node/pod-runtime-reconciler.js";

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
