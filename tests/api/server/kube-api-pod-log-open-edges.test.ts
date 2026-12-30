import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { IncomingMessage } from "node:http";
import { PassThrough } from "node:stream";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

const pods = new ResourceRegistry().getByPlural("pods")!;

function pod(spec: Record<string, unknown> = { nodeName: "worker", containers: [{ name: "app" }] }, uid?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", ...(uid === undefined ? {} : { uid }) },
    spec };
}

function serverFor(current: KubernetesObject | undefined, nodeStreamTarget?: (...args: unknown[]) => URL) {
  const instance = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    store: { async get() { return current; } },
    nodeStreamBearerToken: "node-secret",
    nodeStreamTarget,
  }) as unknown as KubeApiServer;
  return instance as unknown as {
    openPodLogStream(url: URL, route: never, client: PassThrough): Promise<IncomingMessage>;
  };
}

const route = { resource: pods, namespace: "default", name: "web" };
const request = (query = "") => new URL("http://kubernetes.default/api/v1/namespaces/default/pods/web/log" + query);

test("Pod log stream validation covers paths, container choices and node assignment", async () => {
  await assert.rejects(serverFor(undefined).openPodLogStream(request(), {} as never, new PassThrough()), /namespaced Pod path/);
  await assert.rejects(serverFor(undefined).openPodLogStream(request(), { namespace: "default", name: "web" } as never,
    new PassThrough()), /namespaced Pod path/);
  await assert.rejects(serverFor(undefined).openPodLogStream(request(), route as never, new PassThrough()), /Pod web not found in namespace default/);

  const noContainer = pod({ nodeName: "worker" }, "uid");
  await assert.rejects(serverFor(noContainer).openPodLogStream(request(), route as never, new PassThrough()), /container name must be specified/);
  const malformedSpec = { ...pod({}, "uid"), spec: null } as unknown as KubernetesObject;
  await assert.rejects(serverFor(malformedSpec).openPodLogStream(request(), route as never, new PassThrough()), /container name must be specified/);
  const manyContainers = pod({ nodeName: "worker", containers: [{ name: "app" }, { name: "worker" }],
    initContainers: [{ name: "setup" }], ephemeralContainers: [{ name: "debug" }] }, "uid");
  await assert.rejects(serverFor(manyContainers).openPodLogStream(request(), route as never, new PassThrough()), /choose one of: app, worker, setup, debug/);
  await assert.rejects(serverFor(manyContainers).openPodLogStream(request("?container=missing"), route as never,
    new PassThrough()), /container missing is not valid/);
  await assert.rejects(serverFor(pod({ containers: [{ name: "app" }] }, "uid")).openPodLogStream(request(), route as never,
    new PassThrough()), /not assigned to a node/);
  await assert.rejects(serverFor(pod({ nodeName: "worker", containers: [{ name: "app" }] })).openPodLogStream(request(), route as never,
    new PassThrough()), /not assigned to a node/);
});

test("Pod log streams select HTTP paths, pass node credentials and map upstream errors", async () => {
  const observed: Array<{ path: string | undefined; authorization: string | undefined }> = [];
  const upstream = createServer((incoming, response) => {
    observed.push({ path: incoming.url, authorization: incoming.headers.authorization });
    const path = new URL(incoming.url ?? "/", "http://localhost").pathname;
    if (path === "/ok") { response.writeHead(200); response.end("pod log output\n"); return; }
    const code = path === "/large" ? 503 : path === "/empty" ? 500 : Number(path.slice(1));
    response.writeHead(code);
    if (path === "/large") response.end(Buffer.alloc(65_537, "x"));
    else if (path !== "/empty") response.end("backend detail");
    else response.end();
  });
  await new Promise<void>((resolve, reject) => {
    upstream.once("error", reject);
    upstream.listen(0, "127.0.0.1", () => { upstream.removeListener("error", reject); resolve(); });
  });
  const address = upstream.address();
  assert.ok(address && typeof address !== "string");
  const current = pod({ nodeName: "worker", containers: [{ name: "app" }], initContainers: [{ name: "setup" }],
    ephemeralContainers: [{ name: "debug" }] }, "pod-uid");
  const target = (_node: unknown, _path: unknown, query: unknown) => {
    const rawQuery = typeof query === "string" ? query : "";
    const backend = new URLSearchParams(rawQuery.replace(/^\?/, "")).get("backend") ?? "ok";
    return new URL(`http://127.0.0.1:${address.port}/${backend}${rawQuery}`);
  };
  const api = serverFor(current, target);
  try {
    const client = new PassThrough();
    const logs = await api.openPodLogStream(request("?backend=ok"), route as never, client);
    assert.equal(await new Promise<string>((resolve, reject) => {
      const chunks: Buffer[] = [];
      logs.on("data", (chunk: Buffer) => chunks.push(chunk));
      logs.once("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
      logs.once("error", reject);
    }), "pod log output\n");
    logs.destroy();
    client.destroy();
    assert.equal(observed[0]?.authorization, "Bearer node-secret");
    assert.match(observed[0]?.path ?? "", /uid=pod-uid/);
    assert.doesNotMatch(observed[0]?.path ?? "", /container=app/);

    const unauthenticated = serverFor(current, target) as unknown as {
      nodeStreamBearerToken?: string;
      openPodLogStream(url: URL, route: never, client: PassThrough): Promise<IncomingMessage>;
    };
    unauthenticated.nodeStreamBearerToken = undefined;
    const noTokenClient = new PassThrough();
    const noTokenLogs = await unauthenticated.openPodLogStream(request("?backend=ok"), route as never, noTokenClient);
    noTokenLogs.destroy();
    noTokenClient.destroy();
    assert.equal(observed[1]?.authorization, undefined);

    for (const [code, reason] of [[400, "BadRequest"], [404, "NotFound"], [422, "Invalid"], [503, "ServiceUnavailable"]] as const) {
      await assert.rejects(api.openPodLogStream(request(`?container=setup&backend=${code}`), route as never, new PassThrough()),
        (error: unknown) => (error as { reason?: string }).reason === reason && /backend detail/.test(String(error)));
    }
    await assert.rejects(api.openPodLogStream(request("?container=debug&backend=empty"), route as never, new PassThrough()),
      /Node worker returned HTTP 500/);
    await assert.rejects(api.openPodLogStream(request("?container=app&backend=large"), route as never, new PassThrough()),
      (error: unknown) => (error as { reason?: string }).reason === "ServiceUnavailable");
    const secureApi = serverFor(current, () => new URL("https://127.0.0.1:1"));
    const secureWithCa = secureApi as unknown as {
      nodeStreamTlsCa?: Buffer;
      openPodLogStream(url: URL, route: never, client: PassThrough): Promise<IncomingMessage>;
    };
    secureWithCa.nodeStreamTlsCa = Buffer.from("test CA");
    await assert.rejects(secureWithCa.openPodLogStream(request("?container=app"), route as never, new PassThrough()),
      (error: unknown) => (error as { reason?: string }).reason === "ServiceUnavailable");
  } finally {
    await new Promise<void>((resolve, reject) => upstream.close((error) => error === undefined ? resolve() : reject(error)));
  }
});
