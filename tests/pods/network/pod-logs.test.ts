import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { mkdtemp, mkdir, rename, rm, writeFile, appendFile, readFile, stat, utimes, readdir } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { request as requestHttp } from "node:http";
import { createServer as createSecureServer, type Server as SecureServer } from "node:https";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { gunzipSync } from "node:zlib";
import { WebSocket } from "ws";
import { parsePodLogOptions } from "../../../src/api/pod-log-options.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { openContainerLogs } from "../../../src/node/container-logs.js";
import { rotateContainerLog } from "../../../src/node/container-log-rotation.js";
import { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { DRANodePluginManager } from "../../../src/node/dra-node-plugins.js";
import { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { NodeStatsServer } from "../../../src/node/node-stats-server.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import { CriV1Client } from "../../../src/runtime/cri-client.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

const execute = promisify(execFile);
const kubectlAvailable = spawnSync("kubectl", ["version", "--client"], { stdio: "ignore" }).status === 0;
const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

async function collect(source: AsyncGenerator<Buffer>): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of source) chunks.push(chunk);
  return Buffer.concat(chunks);
}

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test("CRI log records honor tails, timestamps, time filters and byte limits", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-logs-"));
  const path = join(directory, "0.log");
  const signal = new AbortController().signal;
  try {
    await writeFile(path, [
      "2026-01-01T00:00:00.123456789Z stdout P hel\n",
      "2026-01-01T00:00:00.123456790Z stdout F lo\n",
      "2026-01-01T00:00:01Z stderr F error\n",
    ].join(""));
    const read = async (query: string) => collect(await openContainerLogs(path,
      parsePodLogOptions(new URLSearchParams(query)), async () => false, signal));
    assert.equal((await read("timestamps=true")).toString(),
      "2026-01-01T00:00:00.123456789Z hello\n2026-01-01T00:00:01.000000000Z error\n");
    assert.equal((await read("tailLines=1")).toString(), "error\n");
    assert.equal((await read("tailLines=0")).length, 0);
    assert.equal((await read("sinceTime=2026-01-01T00%3A00%3A01Z&limitBytes=3")).toString(), "err");
    assert.throws(() => parsePodLogOptions(new URLSearchParams("sinceSeconds=1&sinceTime=2026-01-01T00:00:00Z")));
    assert.throws(() => parsePodLogOptions(new URLSearchParams("tailLines=-1")));
    await writeFile(path, '{"log":"docker\\n","stream":"stdout","time":"2026-01-01T00:00:00Z"}\n');
    assert.equal((await read("")).toString(), "docker\n");
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("following logs handles rotation and stops after the container exits", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-follow-"));
  const path = join(directory, "0.log");
  const controller = new AbortController();
  let running = true;
  try {
    await writeFile(path, "2026-01-01T00:00:00Z stdout F one\n");
    const source = await openContainerLogs(path, parsePodLogOptions(new URLSearchParams("follow=true")),
      async () => running, controller.signal);
    const first = await source.next();
    assert.equal(first.value?.toString(), "one\n");
    await rename(path, path + ".old");
    await writeFile(path, "2026-01-01T00:00:01Z stdout F two\n");
    const second = await source.next();
    assert.equal(second.value?.toString(), "two\n");
    await appendFile(path, "2026-01-01T00:00:02Z stdout F three\n");
    running = false;
    assert.equal((await source.next()).value?.toString(), "three\n");
    assert.equal((await source.next()).done, true);
  } finally { controller.abort(); await rm(directory, { recursive: true, force: true }); }
});

test("a non-following tail stays within its record limit while the file grows", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-tail-"));
  const path = join(directory, "0.log"), signal = new AbortController().signal;
  try {
    await writeFile(path, "2026-01-01T00:00:00Z stdout F one\n2026-01-01T00:00:01Z stdout F two\n");
    const source = await openContainerLogs(path, parsePodLogOptions(new URLSearchParams("tailLines=1")), async () => false, signal);
    await appendFile(path, "2026-01-01T00:00:02Z stdout F three\n");
    assert.equal((await collect(source)).toString(), "two\n");
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("node log requests validate Pod identity, container status and log paths", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-runtime-log-validation-"));
  const current = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid", name: "web", namespace: "default" },
    spec: { nodeName: "worker", containers: [] }, status: "malformed" } as unknown as KubernetesObject;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker", podLogsDirectory: directory,
    api: { async get() { return current; } },
    cri: { async listContainers() { return { containers: [] }; } },
  }) as unknown as {
    containerLogs(namespace: string, name: string, uid: string | undefined, container: string, query: URLSearchParams,
      signal: AbortSignal): Promise<AsyncGenerator<Buffer>>;
  };
  const signal = new AbortController().signal;
  const logs = (uid?: string, query = "") => runtime.containerLogs("default", "web", uid, "app", new URLSearchParams(query), signal);
  try {
    await assert.rejects(runtime.containerLogs("bad/name", "web", undefined, "app", new URLSearchParams(), signal), /invalid Pod log path/);
    await assert.rejects(logs(), /container app not found/);

    current.spec = { nodeName: "worker", containers: [{ name: "app" }] };
    await assert.rejects(logs(), /waiting to start - no logs yet/);
    current.status = { containerStatuses: [{ name: "app", restartCount: "invalid", state: "malformed" }] };
    await assert.rejects(logs(), /waiting to start - no logs yet/);
    await assert.rejects(logs("other-uid"), /not assigned to this node/);

    current.metadata.uid = "bad/uid";
    current.status = { containerStatuses: [{ name: "app", state: { running: {} } }] };
    await assert.rejects(logs(), /Pod identity is invalid/);

    current.metadata.uid = "uid";
    await assert.rejects(logs(), /unable to read container log app/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("following node logs caches running state and retries a temporary CRI failure", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "pod-runtime-log-follow-"));
  const logDirectory = join(directory, "default_web_uid", "app");
  await mkdir(logDirectory, { recursive: true });
  await writeFile(join(logDirectory, "0.log"), "2026-01-01T00:00:00Z stdout F line\n");
  const times = [2_000, 2_000, 2_250, 3_000, 3_000];
  context.mock.method(Date, "now", () => times.shift() ?? 3_000);
  let calls = 0;
  const current: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid", name: "web", namespace: "default" },
    spec: { nodeName: "worker", containers: [{ name: "app" }] },
    status: { containerStatuses: [{ name: "app", restartCount: 0, state: { running: {} } }] } };
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker", podLogsDirectory: directory,
    api: { async get() { return current; } },
    cri: { async listContainers() {
      calls++;
      if (calls === 1) throw new Error("runtime is restarting");
      return { containers: [] };
    } },
  }) as unknown as {
    containerLogs(namespace: string, name: string, uid: string | undefined, container: string, query: URLSearchParams,
      signal: AbortSignal): Promise<AsyncGenerator<Buffer>>;
  };
  const signal = new AbortController().signal;
  try {
    const source = await runtime.containerLogs("default", "web", "uid", "app", new URLSearchParams("follow=true"), signal);
    assert.equal((await collect(source)).toString(), "line\n");
    assert.equal(calls, 2);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("following node logs propagate a CRI error after cancellation", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-runtime-log-cancel-"));
  const logDirectory = join(directory, "default_web_uid", "app");
  await mkdir(logDirectory, { recursive: true });
  await writeFile(join(logDirectory, "0.log"), "2026-01-01T00:00:00Z stdout F line\n");
  const current: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid", name: "web", namespace: "default" },
    spec: { nodeName: "worker", containers: [{ name: "app" }] },
    status: { containerStatuses: [{ name: "app", state: { running: {} } }] } };
  const controller = new AbortController();
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker", podLogsDirectory: directory,
    api: { async get() { return current; } },
    cri: { async listContainers() { controller.abort(); throw new Error("request cancelled"); } },
  }) as unknown as {
    containerLogs(namespace: string, name: string, uid: string | undefined, container: string, query: URLSearchParams,
      signal: AbortSignal): Promise<AsyncGenerator<Buffer>>;
  };
  try {
    const source = await runtime.containerLogs("default", "web", "uid", "app", new URLSearchParams("follow=true"), controller.signal);
    assert.equal((await source.next()).value?.toString(), "line\n");
    await assert.rejects(source.next(), /request cancelled/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("Pod log cleanup handles missing paths and retries failed rotations", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "pod-log-maintenance-"));
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const missing = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podLogsDirectory: join(directory, "missing"), activePods: new Map(),
  }) as unknown as {
    cleanupOrphanedPodLogs(active: string[]): Promise<void>;
  };
  const invalidDirectory = join(directory, "file");
  await writeFile(invalidDirectory, "data");
  const invalid = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    podLogsDirectory: invalidDirectory, activePods: new Map(),
  }) as unknown as { cleanupOrphanedPodLogs(active: string[]): Promise<void> };
  const uid = randomUUID();
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid } };
  const logDirectory = join(directory, `default_web_${uid}`, "app");
  await mkdir(logDirectory, { recursive: true });
  const path = join(logDirectory, "0.log");
  await writeFile(path, "old");
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker", podLogsDirectory: directory, activePods: new Map([[uid, pod]]),
    cri: { async listContainers() { return { containers: [
      { labels: {}, metadata: null, id: "invalid" },
      { labels: { "io.kubernetes.pod.uid": uid }, metadata: { name: "app", attempt: 0 }, id: "container" },
    ] }; }, async reopenContainerLog() { throw new Error("reopen failed"); } },
  }) as unknown as { cleanupOrphanedPodLogs(active: string[]): Promise<void>; rotatePodContainerLogs(size: number, files: number): Promise<void> };

  try {
    await missing.cleanupOrphanedPodLogs([]);
    await assert.rejects(invalid.cleanupOrphanedPodLogs([]), { code: "ENOTDIR" });
    await runtime.rotatePodContainerLogs(1, 3);
    assert.equal(await readFile(path, "utf8"), "old");
    assert.equal(errors.length, 1);
    assert.match(String(errors[0]?.[0]), /Container log rotation will retry for default\/web\/app/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("tails start at complete CRI records when the final record is still being written", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-partial-tail-"));
  const path = join(directory, "0.log"), signal = new AbortController().signal;
  try {
    await writeFile(path, "2026-01-01T00:00:00Z stdout F one\n2026-01-01T00:00:01Z stdout F two\n" +
      "2026-01-01T00:00:02Z stdout F thr");
    const tail = await openContainerLogs(path, parsePodLogOptions(new URLSearchParams("tailLines=1")), async () => true, signal);
    assert.equal((await collect(tail)).toString(), "two\n");
    const follow = await openContainerLogs(path, parsePodLogOptions(new URLSearchParams("tailLines=0&follow=true")), async () => true, signal);
    await appendFile(path, "ee\n");
    assert.equal((await follow.next()).value?.toString(), "three\n");
    await follow.return(undefined);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("container log rotation reopens, compresses and retains bounded history", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-rotate-"));
  const path = join(directory, "0.log");
  try {
    await writeFile(path, "first");
    await assert.rejects(rotateContainerLog(path, 1, 3, async () => { throw new Error("reopen failed"); }), /reopen failed/);
    assert.equal(await readFile(path, "utf8"), "first");
    for (const content of ["second", "third", "current"]) {
      await new Promise((resolve) => setTimeout(resolve, 5));
      assert.equal(await rotateContainerLog(path, 1, 3, async () => writeFile(path, content)), true);
    }
    const files = await readdir(directory);
    assert.equal(files.length, 3);
    assert.equal(await readFile(path, "utf8"), "current");
    const compressed = files.find((file) => file.endsWith(".gz"));
    assert.ok(compressed);
    assert.equal(gunzipSync(await readFile(join(directory, compressed))).toString(), "second");
    assert.equal(await rotateContainerLog(path, 100, 3, async () => assert.fail("unexpected reopen")), false);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("Pod log requests cross the authenticated API and node endpoints", { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-log-api-"));
  const port = await freePort();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token",
    nodeStreamScheme: "http", nodeStreamPort: port, nodeStreamBearerToken: "node-token" });
  const cri = new CriV1Client();
  let node: NodeStatsServer | undefined;
  let tlsProxy: SecureServer | undefined;
  try {
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const endpoint = `http://127.0.0.1:${native.address().port}`;
    const api = new KubernetesApiClient(endpoint, "admin-token");
    const discovery = await api.get<{ resources: Array<{ name: string; verbs: string[] }> }>("/api/v1");
    assert.deepEqual(discovery.resources.find((resource) => resource.name === "pods/log")?.verbs, ["get"]);
    const csi = new CsiNodePluginManager(api, "worker", join(directory, "csi"));
    const dra = new DRANodePluginManager(api, join(directory, "dra"), join(directory, "state"));
    const runtime = new PodRuntimeReconciler(api, cri, "worker", "127.0.0.1", csi, dra, join(directory, "pods"),
      undefined, undefined, undefined, undefined, undefined, undefined, undefined, undefined, join(directory, "logs"));
    node = new NodeStatsServer({ host: "127.0.0.1", port, bearerToken: "node-token" }, () => ({}), () => [], undefined,
      (namespace, name, uid, container, query, signal) => runtime.containerLogs(namespace, name, uid, container, query, signal));
    await node.listen();
    const send = (path: string, method: string, body: unknown, patch = false) => fetch(endpoint + path, {
      method, headers: { authorization: "Bearer admin-token", "content-type": patch ? "application/merge-patch+json" : "application/json" },
      body: JSON.stringify(body),
    });
    assert.equal((await send("/api/v1/nodes", "POST", { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } })).status, 201);
    assert.equal((await send("/api/v1/nodes/worker/status", "PATCH", { status: {
      addresses: [{ type: "InternalIP", address: "127.0.0.1" }],
    } }, true)).status, 200);
    const created = await send("/api/v1/namespaces/default/pods", "POST", { apiVersion: "v1", kind: "Pod",
      metadata: { name: "web" }, spec: { nodeName: "worker", containers: [{ name: "web", image: "example:v1" }] } });
    assert.equal(created.status, 201);
    const pod = await created.json() as { metadata: { uid: string } };
    const status = await send("/api/v1/namespaces/default/pods/web/status", "PATCH", { status: {
      containerStatuses: [{ name: "web", restartCount: 1, ready: true, image: "example:v1", imageID: "example",
        state: { running: {} }, lastState: { terminated: { exitCode: 1, containerID: "test://old" } } }],
    } }, true);
    assert.equal(status.status, 200, await status.text());
    const logs = join(directory, "logs", `default_web_${pod.metadata.uid}`, "web");
    await mkdir(logs, { recursive: true });
    await writeFile(join(logs, "0.log"), "2026-01-01T00:00:00Z stderr F old\n");
    await writeFile(join(logs, "1.log"), "2026-01-01T00:00:01Z stdout F current\n");
    const get = (query = "", name = "web") => fetch(endpoint + `/api/v1/namespaces/default/pods/${name}/log` + query,
      { headers: { authorization: "Bearer admin-token" } });
    assert.equal((await get("", "absent")).status, 404);
    const unassigned = await send("/api/v1/namespaces/default/pods", "POST", { apiVersion: "v1", kind: "Pod",
      metadata: { name: "unassigned" }, spec: { containers: [{ name: "web", image: "example:v1" }] } });
    assert.equal(unassigned.status, 201, await unassigned.text());
    assert.equal((await get("", "unassigned")).status, 503);
    assert.equal(await (await get()).text(), "current\n");
    assert.equal(await (await get("?previous=true")).text(), "old\n");
    const logSocket = endpoint.replace("http:", "ws:") + "/api/v1/namespaces/default/pods/web/log";
    for (const protocol of ["", "binary.k8s.io", "base64.binary.k8s.io"]) {
      const messages = await new Promise<Array<{ data: string; binary: boolean }>>((resolve, reject) => {
        const socket = new WebSocket(logSocket, protocol ? [protocol] : [], { headers: { authorization: "Bearer admin-token" } });
        const received: Array<{ data: string; binary: boolean }> = [];
        socket.on("message", (data, binary) => received.push({ data: data.toString(), binary }));
        socket.once("error", reject);
        socket.once("close", (code) => code === 1000 ? resolve(received) : reject(new Error(`WebSocket closed with ${code}`)));
      });
      const binary = protocol !== "base64.binary.k8s.io";
      assert.deepEqual(messages[0], { data: "", binary });
      const content = messages.slice(1).map((entry) => {
        assert.equal(entry.binary, binary);
        return binary ? entry.data : Buffer.from(entry.data, "base64").toString();
      }).join("");
      assert.equal(content, "current\n");
    }
    await new Promise<void>((resolve, reject) => {
      const socket = new WebSocket(logSocket, ["unsupported"], { headers: { authorization: "Bearer admin-token" } });
      socket.once("open", () => reject(new Error("Unsupported protocol was accepted")));
      socket.once("error", (error) => /400/.test(error.message) ? resolve() : reject(error));
    });
    await new Promise<void>((resolve, reject) => {
      const socket = new WebSocket(logSocket, { headers: { authorization: "Bearer invalid-token" } });
      socket.once("open", () => reject(new Error("Unauthenticated log stream was accepted")));
      socket.once("error", (error) => /401/.test(error.message) ? resolve() : reject(error));
    });
    if (kubectlAvailable && opensslAvailable) {
      const cert = join(directory, "server.crt");
      const key = join(directory, "server.key");
      await execute("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
        "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"]);
      tlsProxy = createSecureServer({ key: await readFile(key), cert: await readFile(cert) }, (request, response) => {
        const outgoing = requestHttp(endpoint + request.url, { method: request.method, headers: request.headers }, (incoming) => {
          response.writeHead(incoming.statusCode ?? 502, incoming.headers);
          incoming.pipe(response);
        });
        outgoing.on("error", () => response.destroy());
        request.pipe(outgoing);
      });
      await new Promise<void>((resolve) => tlsProxy!.listen(0, "127.0.0.1", resolve));
      const address = tlsProxy.address();
      assert.ok(address && typeof address !== "string");
      const result = await execute("kubectl", ["--server=https://127.0.0.1:" + address.port, "--token=admin-token",
        "--certificate-authority=" + cert, "--kubeconfig=/dev/null", "--cache-dir=" + directory,
        "logs", "web", "-n", "default", "--previous", "--timestamps"]);
      assert.equal(result.stdout, "2026-01-01T00:00:00.000000000Z old\n");
    }
    await rm(join(logs, "0.log"));
    const missingPreviousLogs = await get("?previous=true");
    assert.equal(missingPreviousLogs.status, 400);
    assert.match(await missingPreviousLogs.text(), /unable to read container log web/);
    assert.equal((await get("?tailLines=-1")).status, 422);
    assert.equal((await get("?container=missing")).status, 400);
    assert.equal((await fetch(`http://127.0.0.1:${port}/containerLogs/default/web/web`)).status, 401);
    assert.equal((await fetch(`http://127.0.0.1:${port}/containerLogs/default/web/web?uid=wrong`,
      { headers: { authorization: "Bearer node-token" } })).status, 404);
    const orphan = join(directory, "logs", "default_old_" + randomUUID());
    const foreign = join(directory, "logs", "other-data");
    await mkdir(orphan);
    await mkdir(foreign);
    const old = new Date(Date.now() - 120_000);
    await Promise.all([utimes(orphan, old, old), utimes(foreign, old, old), utimes(join(directory, "logs", `default_web_${pod.metadata.uid}`), old, old)]);
    await runtime.cleanupOrphanedPodLogs([pod.metadata.uid]);
    await assert.rejects(stat(orphan), { code: "ENOENT" });
    assert.ok((await stat(foreign)).isDirectory());
    assert.equal(await (await get()).text(), "current\n");
  } finally {
    if (tlsProxy) await new Promise<void>((resolve) => { tlsProxy!.close(() => resolve()); tlsProxy!.closeAllConnections(); });
    node?.close(); cri.close(); await server.close(); await rm(directory, { recursive: true, force: true });
  }
});

test("container log readers reject directories, return partial records, and follow truncation", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-log-edge-"));
  const notAFile = join(directory, "directory");
  const partialPath = join(directory, "partial.log");
  const followPath = join(directory, "follow.log");
  const controller = new AbortController();
  try {
    await mkdir(notAFile);
    await assert.rejects(openContainerLogs(notAFile, parsePodLogOptions(new URLSearchParams()), async () => false,
      new AbortController().signal), /not a regular file/);

    await writeFile(partialPath, "2026-01-01T00:00:00Z stdout F final record");
    const partial = await openContainerLogs(partialPath, parsePodLogOptions(new URLSearchParams("tailLines=1")), async () => false,
      new AbortController().signal);
    assert.equal((await collect(partial)).toString(), "final record");

    const recentPath = join(directory, "recent.log");
    await writeFile(recentPath, `${new Date().toISOString()} stdout F recent\n`);
    const recent = await openContainerLogs(recentPath, parsePodLogOptions(new URLSearchParams("sinceSeconds=1")),
      async () => false, new AbortController().signal);
    assert.equal((await collect(recent)).toString(), "recent\n");

    await writeFile(followPath, "2026-01-01T00:00:00Z stdout F original record\n");
    const following = await openContainerLogs(followPath, parsePodLogOptions(new URLSearchParams("follow=true")),
      async () => true, controller.signal);
    assert.equal((await following.next()).value?.toString(), "original record\n");
    await writeFile(followPath, "");
    const afterTruncate = following.next();
    setTimeout(() => { void appendFile(followPath, "2026-01-01T00:00:01Z stdout F replacement\n"); }, 20);
    assert.equal((await afterTruncate).value?.toString(), "replacement\n");

    await rename(followPath, followPath + ".moved");
    const afterRemoval = following.next();
    setTimeout(() => controller.abort(), 20);
    assert.equal((await afterRemoval).done, true);
  } finally {
    controller.abort();
    await rm(directory, { recursive: true, force: true });
  }
});
