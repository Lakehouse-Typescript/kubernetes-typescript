import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { IncomingMessage, ServerResponse } from "node:http";
import { request as httpRequest } from "node:http";
import { PassThrough } from "node:stream";
import type { Duplex } from "node:stream";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

interface StreamWatchAccess {
  streamWatch(request: IncomingMessage, response: ServerResponse, url: URL, route: object,
    resource: ResourceDefinition, releaseRequestSeat: () => void): Promise<void>;
  shuttingDown: boolean;
}

function streamRequest(aborted: boolean): IncomingMessage {
  const request = new EventEmitter() as unknown as IncomingMessage;
  Object.defineProperties(request, {
    aborted: { value: aborted, writable: true, configurable: true },
    headers: { value: { accept: "application/json" }, configurable: true },
  });
  return request;
}

function streamResponse(failHeaders = false): ServerResponse {
  const emitter = new EventEmitter();
  const response = emitter as unknown as ServerResponse;
  Object.assign(response, { destroyed: false, writableEnded: false, req: { method: "GET" }, statusCode: 0 });
  Object.assign(response, {
    write: (chunk: string | Buffer) => { chunks.push(Buffer.from(chunk)); return true; },
    end: () => { (response as unknown as { writableEnded: boolean }).writableEnded = true; emitter.emit("close"); return response; },
  });
  const chunks: Buffer[] = [];
  Object.assign(response, { chunks });
  response.setHeader = () => {
    if (failHeaders) throw new Error("watch headers failed");
    return response;
  };
  response.flushHeaders = () => {};
  return response;
}

test("watch opening reports shutdown after a client abort", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const resource = registry.getByPlural("events", "events.k8s.io", "v1")!;
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as StreamWatchAccess;
  api.shuttingDown = true;
  try {
    await assert.rejects(api.streamWatch(streamRequest(true), streamResponse(),
      new URL("http://kubernetes.default/apis/events.k8s.io/v1/events?timeoutSeconds=0"),
      { namespace: "default" }, resource, () => {}), (error: unknown) => error instanceof ApiError &&
      error.reason === "ServiceUnavailable");
  } finally { await store.close(); }
});

test("watch closes a subscription when the request disconnects during open", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const resource = registry.getByPlural("events", "events.k8s.io", "v1")!;
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as StreamWatchAccess;
  const request = streamRequest(false);
  let abortedReads = 0;
  Object.defineProperty(request, "aborted", { get: () => ++abortedReads > 1, configurable: true });
  try {
    await api.streamWatch(request, streamResponse(),
      new URL("http://kubernetes.default/apis/events.k8s.io/v1/events?timeoutSeconds=0"),
      { namespace: "default" }, resource, () => {});
    assert.equal(abortedReads, 2);
  } finally { await store.close(); }
});

test("watch opening stops when shutdown begins after the subscription is ready", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const resource = registry.getByPlural("configmaps", "", "v1")!;
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as StreamWatchAccess;
  api.shuttingDown = true;
  try {
    await assert.rejects(api.streamWatch(streamRequest(false), streamResponse(),
      new URL("http://kubernetes.default/api/v1/namespaces/default/configmaps?watch=1"),
      { namespace: "default" }, resource, () => {}), (error: unknown) => error instanceof ApiError &&
      error.reason === "ServiceUnavailable");
  } finally { await store.close(); }
});

test("watch header failures close the subscription and surface the original error", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const resource = registry.getByPlural("configmaps", "", "v1")!;
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as StreamWatchAccess;
  try {
    await assert.rejects(api.streamWatch(streamRequest(false), streamResponse(true),
      new URL("http://kubernetes.default/api/v1/namespaces/default/configmaps?watch=1"),
      { namespace: "default" }, resource, () => {}), /watch headers failed/);
  } finally { await store.close(); }
});

test("ControllerRevision initial watch events use canonical JSON", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const resource = registry.getByPlural("controllerrevisions", "apps", "v1")!;
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store }) as unknown as StreamWatchAccess;
  await store.create(resource, { apiVersion: "apps/v1", kind: "ControllerRevision",
    metadata: { name: "revision", namespace: "default" }, data: { value: 1 }, revision: 1 });
  const response = streamResponse();
  try {
    await api.streamWatch(streamRequest(false), response,
      new URL("http://kubernetes.default/apis/apps/v1/namespaces/default/controllerrevisions?sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true&timeoutSeconds=0"),
      { namespace: "default" }, resource, () => setImmediate(() => response.emit("close")));
    const chunks = (response as unknown as { chunks: Buffer[] }).chunks.map((chunk) => chunk.toString("utf8"));
    assert.ok(chunks.some((chunk) => chunk.startsWith('{"object":') && chunk.includes('"type":"ADDED"')));
    assert.ok(chunks.some((chunk) => chunk.includes('"type":"BOOKMARK"')));
  } finally { await store.close(); }
});

test("node streaming target validates node data and selects a usable address and port", async () => {
  let resourceAvailable = false;
  const currentNode: { value: KubernetesObject | undefined } = { value: undefined };
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    registry: { getByPlural: () => resourceAvailable ? {} : undefined },
    store: { async get() { return currentNode.value; } },
    nodeStreamPreferredAddressTypes: ["InternalIP", "ExternalIP"],
    nodeStreamScheme: "https",
    nodeStreamPort: undefined,
  }) as unknown as {
    nodeStreamTarget(nodeName: string, targetSegments: string[], search: string): Promise<URL>;
    nodeStreamPort?: number;
  };

  await assert.rejects(server.nodeStreamTarget("worker-a", ["exec"], ""), /Node discovery is unavailable/);
  resourceAvailable = true;
  await assert.rejects(server.nodeStreamTarget("worker-a", ["exec"], ""), /not found/);

  currentNode.value = { apiVersion: "v1", kind: "Node", metadata: { name: "worker-a" }, status: { addresses: [] } };
  await assert.rejects(server.nodeStreamTarget("worker-a", ["exec"], ""), /no usable address/);
  currentNode.value.status = { addresses: [{ type: "InternalIP", address: "bad host name" }] };
  await assert.rejects(server.nodeStreamTarget("worker-a", ["exec"], ""), /invalid streaming address/);

  currentNode.value.status = {
    addresses: [
      { type: "ExternalIP", address: "192.0.2.18" },
      { type: "InternalIP", address: "2001:db8::18" },
    ],
    daemonEndpoints: { kubeletEndpoint: { port: 10259 } },
  };
  const target = await server.nodeStreamTarget("worker-a", ["exec", "default", "pod name"], "?stdin=true");
  assert.equal(target.href, "https://[2001:db8::18]:10259/exec/default/pod%20name?stdin=true");

  currentNode.value.status = {
    addresses: [{ type: "ExternalIP", address: "192.0.2.18" }],
    daemonEndpoints: { kubeletEndpoint: { port: 70_000 } },
  };
  const fallbackPort = await server.nodeStreamTarget("worker-a", ["exec"], "");
  assert.equal(fallbackPort.port, "10250");

  server.nodeStreamPort = 7443;
  const overridden = await server.nodeStreamTarget("worker-a", ["portForward", "default", "pod"], "");
  assert.equal(overridden.port, "7443");
});

test("HEAD Pod log requests release their seat and close the upstream without streaming", async () => {
  const upstream = new PassThrough();
  let released = 0, ended = 0;
  let responseCode = 0;
  let responseHeaders: Record<string, string> | undefined;
  const response = {
    destroyed: false,
    writeHead(code: number, headers: Record<string, string>) { responseCode = code; responseHeaders = headers; },
    end() { ended++; },
  } as unknown as ServerResponse;
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    async openPodLogStream() { return upstream; },
  }) as unknown as {
    handlePodLogs(response: ServerResponse, url: URL, route: object, method: string, releaseRequestSeat: () => void): Promise<void>;
  };

  await server.handlePodLogs(response, new URL("http://kubernetes.default/api/v1/namespaces/default/pods/web/log"), {}, "HEAD", () => released++);
  assert.equal(released, 1);
  assert.equal(responseCode, 200);
  assert.deepEqual(responseHeaders, { "content-type": "text/plain; charset=utf-8", "cache-control": "no-cache" });
  assert.equal(ended, 1);
  assert.equal(upstream.destroyed, true);
});

test("Pod log streaming stops quietly after disconnects and preserves pre-header errors", async () => {
  const createServer = (upstream: PassThrough) => Object.assign(Object.create(KubeApiServer.prototype) as object, {
    async openPodLogStream() { return upstream; },
  }) as unknown as {
    handlePodLogs(response: ServerResponse, url: URL, route: object, method: string, releaseRequestSeat: () => void): Promise<void>;
  };
  const url = new URL("http://kubernetes.default/api/v1/namespaces/default/pods/web/log");
  const disconnectedUpstream = new PassThrough();
  const disconnected = {
    destroyed: false,
    headersSent: false,
    writeHead(this: { destroyed: boolean }) { this.destroyed = true; throw new Error("client disconnected"); },
    destroy(this: { destroyed: boolean }) { this.destroyed = true; },
  } as unknown as ServerResponse;
  await createServer(disconnectedUpstream).handlePodLogs(disconnected, url, {}, "GET", () => {});

  const destroyCalls: unknown[] = [];
  const committed = {
    destroyed: false,
    headersSent: false,
    writeHead(this: { headersSent: boolean }) { this.headersSent = true; },
    destroy(error?: Error) { destroyCalls.push(error); },
  } as unknown as ServerResponse;
  await createServer(new PassThrough()).handlePodLogs(committed, url, {}, "GET", () => {});
  assert.equal(destroyCalls.length, 1);

  const headerFailure = new Error("response headers failed");
  const uncommitted = {
    destroyed: false,
    headersSent: false,
    writeHead() { throw headerFailure; },
    destroy() {},
  } as unknown as ServerResponse;
  await assert.rejects(createServer(new PassThrough()).handlePodLogs(uncommitted, url, {}, "GET", () => {}), headerFailure);
});

test("API streaming upgrades return shutdown and malformed-URL errors cleanly", async () => {
  const api = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    rejectingNewRequests: true,
  }) as unknown as {
    handleUpgrade(request: IncomingMessage, socket: Duplex, head: Buffer): Promise<void>;
    rejectingNewRequests: boolean;
  };
  const readResponse = async (requestUrl: string): Promise<string> => {
    const socket = new PassThrough();
    const chunks: Buffer[] = [];
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    const ended = new Promise<void>((resolve) => socket.once("end", resolve));
    await api.handleUpgrade({ url: requestUrl, headers: {} } as IncomingMessage, socket, Buffer.alloc(0));
    await ended;
    return Buffer.concat(chunks).toString("utf8");
  };

  const shutdown = await readResponse("/api/v1/pods/default/pod/exec");
  assert.match(shutdown, /^HTTP\/1\.1 429 Too Many Requests/m);
  assert.match(shutdown, /retry-after: 1/i);
  assert.match(shutdown, /the API server is shutting down/);

  api.rejectingNewRequests = false;
  const malformed = await readResponse("http://[");
  assert.match(malformed, /^HTTP\/1\.1 400 Bad Request/m);
  assert.match(malformed, /request URL is invalid/);
});

test("API streaming upgrades complete audit events when authentication fails", async () => {
  const events: string[] = [];
  const session = {
    setUser(user: unknown) { events.push(user === undefined ? "anonymous" : "user"); },
    record(stage: string) { events.push(stage); },
  };
  const api = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    rejectingNewRequests: false,
    activeRequests: 0,
    activeUpgradeSockets: new Set<Duplex>(),
    auditLogger: { enabled: true, start() { events.push("start"); return session; } },
    async auditRequestContext() { return {}; },
    authenticator: { async authenticate() { throw new Error("authentication unavailable"); } },
    notifyRequestDrainWaiters() {},
  }) as unknown as {
    handleUpgrade(request: IncomingMessage, socket: Duplex, head: Buffer): Promise<void>;
    activeRequests: number;
  };
  const socket = new PassThrough();
  const chunks: Buffer[] = [];
  socket.on("data", (chunk: Buffer) => chunks.push(chunk));
  const ended = new Promise<void>((resolve) => socket.once("end", resolve));

  await api.handleUpgrade({ url: "/api/v1/pods", headers: {} } as IncomingMessage, socket, Buffer.alloc(0));
  await ended;

  assert.match(Buffer.concat(chunks).toString("utf8"), /^HTTP\/1\.1 503 Service Unavailable/m);
  assert.deepEqual(events, ["start", "anonymous", "RequestReceived", "ResponseStarted", "ResponseComplete"]);
  assert.equal(api.activeRequests, 0);
});

test("API streaming upgrades audit client IDs, URL defaults, and impersonation", async () => {
  const authenticatedUser = { username: "front-proxy", groups: ["system:authenticated"] };
  for (const scenario of [
    { name: "preserves a supplied audit ID", url: "/healthz", auditId: "provided-audit-id", impersonate: false },
    { name: "falls back from an empty audit ID and missing URL", url: undefined, auditId: "", impersonate: true },
  ]) {
    const events: string[] = [];
    const contexts: Array<{ auditID: string; path: string }> = [];
    let released = 0;
    const session = {
      setUser(user: unknown) { events.push(user === authenticatedUser ? "authenticated-user" : "anonymous-user"); },
      setImpersonatedUser(user: unknown) { events.push(user === undefined ? "no-impersonation" : "impersonated-user"); },
      record(stage: string) { events.push(stage); },
    };
    const api = Object.assign(Object.create(KubeApiServer.prototype) as object, {
      rejectingNewRequests: false,
      activeRequests: 0,
      activeUpgradeSockets: new Set<Duplex>(),
      auditLogger: { enabled: true, start() { events.push("audit-started"); return session; } },
      async auditRequestContext(_request: IncomingMessage, url: URL, auditID: string) {
        contexts.push({ auditID, path: url.pathname });
        return { auditID };
      },
      authenticator: { async authenticate() { return authenticatedUser; } },
      async impersonateRequestUser() {
        return scenario.impersonate ? { username: "requested-user", groups: [] } : authenticatedUser;
      },
      apiPriorityAndFairness: { async admit() { return { release() { released++; } }; } },
      authorizer: { async authorize() { throw new ApiError("Forbidden", "stream authorization denied"); } },
      notifyRequestDrainWaiters() {},
    }) as unknown as {
      handleUpgrade(request: IncomingMessage, socket: Duplex, head: Buffer): Promise<void>;
    };
    const socket = new PassThrough();
    const chunks: Buffer[] = [];
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    const ended = new Promise<void>((resolve) => socket.once("end", resolve));

    await api.handleUpgrade({ url: scenario.url, headers: { "audit-id": scenario.auditId } } as unknown as IncomingMessage,
      socket, Buffer.alloc(0));
    await ended;

    assert.match(Buffer.concat(chunks).toString("utf8"), /^HTTP\/1\.1 403 Forbidden/m, scenario.name);
    assert.equal(contexts.length, 1);
    assert.equal(contexts[0]?.path, scenario.url ?? "/");
    assert.equal(contexts[0]?.auditID === "provided-audit-id", scenario.auditId !== "", scenario.name);
    assert.ok(events.includes(scenario.impersonate ? "impersonated-user" : "no-impersonation"));
    assert.ok(events.includes("ResponseComplete"));
    assert.equal(released, 1);
  }
});

test("API streaming boundary returns InternalError when upgrade handling fails unexpectedly", async () => {
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const internal = api as unknown as {
    handleUpgrade(request: IncomingMessage, socket: Duplex, head: Buffer): Promise<void>;
    server: { address(): { port: number } | string | null };
  };
  internal.handleUpgrade = async () => { throw new Error("unexpected upgrade failure"); };
  const originalError = console.error;
  console.error = () => {};
  try {
    await api.listen();
    const address = internal.server.address();
    assert.ok(address !== null && typeof address !== "string");
    const response = await new Promise<{ status: number; body: string }>((resolve, reject) => {
      const request = httpRequest({
        host: "127.0.0.1",
        port: address.port,
        path: "/api/v1/namespaces/default/pods/web/exec",
        method: "GET",
        headers: { connection: "Upgrade", upgrade: "websocket", authorization: "Bearer admin-token" },
      }, (incoming) => {
        const chunks: Buffer[] = [];
        incoming.on("data", (chunk: Buffer) => chunks.push(chunk));
        incoming.once("end", () => resolve({
          status: incoming.statusCode ?? 500,
          body: Buffer.concat(chunks).toString("utf8"),
        }));
      });
      request.once("error", reject);
      request.end();
    });
    assert.equal(response.status, 500);
    assert.match(response.body, /InternalError/);
  } finally {
    console.error = originalError;
    await api.close();
  }
});

test("API request boundary respects completed and committed responses after handler failures", async (context) => {
  context.mock.method(console, "error", () => {});
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const internal = api as unknown as {
    handle(request: IncomingMessage, response: ServerResponse): Promise<void>;
    server: { listeners(event: string): unknown[] };
  };
  internal.handle = async () => { throw new Error("unexpected request failure"); };
  try {
    await api.listen();
    const handler = internal.server.listeners("request")[0] as
      ((request: IncomingMessage, response: ServerResponse) => void) | undefined;
    assert.ok(handler);
    const request = { method: "GET", headers: { accept: "application/json" } } as unknown as IncomingMessage;
    const invoke = async (response: ServerResponse): Promise<void> => {
      handler(request, response);
      await new Promise<void>((resolve) => setImmediate(resolve));
    };

    await invoke({ writableEnded: true, destroyed: false } as ServerResponse);
    await invoke({ writableEnded: false, destroyed: true } as ServerResponse);

    let destroyCalls = 0;
    await invoke({
      writableEnded: false,
      destroyed: false,
      headersSent: true,
      destroy() { destroyCalls++; },
    } as unknown as ServerResponse);
    assert.equal(destroyCalls, 1);

    let body = "";
    let ended = false;
    await invoke({
      writableEnded: false,
      destroyed: false,
      headersSent: false,
      req: { method: "GET", headers: { accept: "application/json" } },
      setHeader() {},
      end(value?: string) { body = value ?? ""; ended = true; },
    } as unknown as ServerResponse);
    assert.equal(ended, true);
    assert.match(body, /InternalError/);
  } finally {
    await api.close();
  }
});

test("Pod log upgrade requests accept GET only", async () => {
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await api.listen();
  const nativeServer = (api as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await new Promise<{ status: number; body: string }>((resolve, reject) => {
      const request = httpRequest({
        host: "127.0.0.1",
        port: address.port,
        path: "/api/v1/namespaces/default/pods/web/log",
        method: "POST",
        headers: {
          authorization: "Bearer admin-token",
          connection: "Upgrade",
          upgrade: "websocket",
        },
      }, (incoming) => {
        const chunks: Buffer[] = [];
        incoming.on("data", (chunk: Buffer) => chunks.push(chunk));
        incoming.once("end", () => resolve({
          status: incoming.statusCode ?? 500,
          body: Buffer.concat(chunks).toString("utf8"),
        }));
      });
      request.once("upgrade", (_incoming, socket) => {
        socket.destroy();
        reject(new Error("POST unexpectedly upgraded the Pod log stream"));
      });
      request.once("error", reject);
      request.end();
    });
    assert.equal(response.status, 405);
    assert.match(response.body, /Pod logs accept GET requests/);
  } finally {
    await api.close();
  }
});

test("stream upgrades convert unexpected node failures to ServiceUnavailable", async () => {
  const api = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const access = api as unknown as { proxyPodStream: () => Promise<unknown> };
  access.proxyPodStream = async () => { throw new Error("synthetic node transport failure"); };
  await api.listen();
  const nativeServer = (api as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const response = await new Promise<{ status: number; body: string }>((resolve, reject) => {
      const request = httpRequest({
        host: "127.0.0.1",
        port: address.port,
        path: "/api/v1/namespaces/default/pods/web/exec",
        method: "GET",
        headers: {
          authorization: "Bearer admin-token",
          connection: "Upgrade",
          upgrade: "websocket",
        },
      }, (incoming) => {
        const chunks: Buffer[] = [];
        incoming.on("data", (chunk: Buffer) => chunks.push(chunk));
        incoming.once("end", () => resolve({
          status: incoming.statusCode ?? 500,
          body: Buffer.concat(chunks).toString("utf8"),
        }));
      });
      request.once("upgrade", (_incoming, socket) => {
        socket.destroy();
        reject(new Error("failed node request unexpectedly upgraded"));
      });
      request.once("error", reject);
      request.end();
    });
    assert.equal(response.status, 503);
    assert.match(response.body, /the node streaming endpoint could not be reached/);
  } finally {
    await api.close();
  }
});

test("Pod streaming validates route and Pod state before selecting a container", async () => {
  const resource = { group: "", plural: "pods" };
  const currentPod: { value: KubernetesObject | undefined } = { value: undefined };
  let selectedTarget: string[] | undefined;
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    store: { async get() { return currentPod.value; } },
    async nodeStreamTarget(_nodeName: string, target: string[]) {
      selectedTarget = target;
      throw new Error("stop after target selection");
    },
  }) as unknown as {
    proxyPodStream(request: { method?: string }, socket: Duplex, head: Buffer, url: URL, route: {
      group: string;
      resource?: typeof resource;
      namespace?: string;
      name?: string;
      subresource?: string;
    }): Promise<unknown>;
  };
  const invoke = (route: {
    group: string;
    resource?: typeof resource;
    namespace?: string;
    name?: string;
    subresource?: string;
  }, method = "GET", search = "") => server.proxyPodStream(
    { method }, new PassThrough(), Buffer.alloc(0), new URL("http://kubernetes.default" + search), route,
  );
  const route = { group: "", resource, namespace: "default", name: "web", subresource: "exec" };

  await assert.rejects(invoke({ group: "", subresource: "exec" }), /streaming endpoint not found/);
  await assert.rejects(invoke({ ...route, group: "apps" }), /streaming endpoint not found/);
  await assert.rejects(invoke({ ...route, subresource: "logs" }), /streaming endpoint not found/);
  await assert.rejects(invoke({ ...route, namespace: undefined }), /namespaced Pod path/);
  await assert.rejects(invoke(route, "PUT"), /accepts GET and POST/);
  await assert.rejects(invoke(route), /not found/);

  currentPod.value = { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: { nodeName: "worker-a" } };
  await assert.rejects(invoke(route), /identity is not available/);
  currentPod.value.metadata.uid = "pod-uid";
  currentPod.value.spec = {};
  await assert.rejects(invoke(route), /not assigned to a node/);
  currentPod.value.spec.nodeName = "worker-a";
  await assert.rejects(invoke(route), /no container available/);
  await assert.rejects(invoke(route, "GET", "?container="), /no container available/);

  currentPod.value.metadata.annotations = { "kubectl.kubernetes.io/default-container": "sidecar" };
  currentPod.value.spec.containers = [{ name: "app" }];
  await assert.rejects(invoke(route), /stop after target selection/);
  assert.deepEqual(selectedTarget, ["exec", "default", "web", "pod-uid", "sidecar"]);
  await assert.rejects(invoke(route, "GET", "?container=explicit"), /stop after target selection/);
  assert.deepEqual(selectedTarget, ["exec", "default", "web", "pod-uid", "explicit"]);

  delete currentPod.value.metadata.annotations;
  await assert.rejects(invoke(route), /stop after target selection/);
  assert.deepEqual(selectedTarget, ["exec", "default", "web", "pod-uid", "app"]);

  await assert.rejects(invoke({ ...route, subresource: "portforward" }), /stop after target selection/);
  assert.deepEqual(selectedTarget, ["portForward", "default", "web", "pod-uid"]);
});

test("Pod connect admission rejects invalid routes, methods, and dry-run requests", async () => {
  const server = Object.create(KubeApiServer.prototype) as unknown as {
    admitPodConnect(request: { method?: string }, url: URL, route: unknown, user: unknown): Promise<URL>;
    admitProxyConnect(request: { method?: string }, route: unknown, user: unknown): Promise<unknown>;
    openPodLogStream(url: URL, route: unknown, client: Duplex): Promise<unknown>;
  };
  const user = { username: "admin", groups: ["system:masters"], extra: {} };
  const route = { resource: { group: "", plural: "pods", kind: "Pod" }, namespace: "default", name: "web", subresource: "exec" };
  const request = { method: "GET" };

  await assert.rejects(server.admitPodConnect(request, new URL("http://kubernetes.default"), {}, user), /streaming endpoint not found/);
  await assert.rejects(server.admitPodConnect(request, new URL("http://kubernetes.default"), {
    ...route, resource: { group: "apps", plural: "pods", kind: "Pod" },
  }, user), /streaming endpoint not found/);
  await assert.rejects(server.admitPodConnect(request, new URL("http://kubernetes.default"), {
    ...route, subresource: "proxy",
  }, user), /streaming endpoint not found/);
  await assert.rejects(server.admitPodConnect(request, new URL("http://kubernetes.default"), { ...route, name: undefined }, user),
    /namespaced Pod path/);
  await assert.rejects(server.admitPodConnect({ method: "PUT" }, new URL("http://kubernetes.default"), route, user),
    /Pod streaming accepts GET and POST/);
  await assert.rejects(server.admitPodConnect(request, new URL("http://kubernetes.default?dryRun=All"), route, user),
    /dryRun is not supported/);

  await assert.rejects(server.admitProxyConnect(request, {
    resource: { group: "apps", plural: "deployments", kind: "Deployment" }, subresource: "proxy",
  }, user), /proxy subresource not found/);
  await assert.rejects(server.openPodLogStream(new URL("http://kubernetes.default"), {}, new PassThrough()),
    /Pod logs require a namespaced Pod path/);
});

test("stream admission reinvokes policies after webhook changes and validates proxy options", async () => {
  const reinvocations: boolean[] = [];
  let mutateWebhookResult = (object: KubernetesObject): KubernetesObject => ({ ...object, command: ["echo"] });
  const server = Object.assign(Object.create(KubeApiServer.prototype) as object, {
    async runMutatingAdmissionPolicies(...args: unknown[]) {
      const reinvocable = args[9] as Set<string>;
      const reinvocation = args[10] === true;
      reinvocations.push(reinvocation);
      if (!reinvocation) reinvocable.add("rewrite-stream-options");
      return args[4] as KubernetesObject;
    },
    async runAdmissionWebhooks(configuration: string, _resource: unknown, _route: unknown, _operation: unknown,
      object: KubernetesObject | undefined) {
      if (configuration === "mutatingwebhookconfigurations" && object !== undefined) return mutateWebhookResult(object);
      return object;
    },
    async runValidatingAdmissionPolicies() {},
  }) as unknown as {
    admitPodConnect(request: { method?: string }, url: URL, route: unknown, user: unknown): Promise<URL>;
    admitProxyConnect(request: { method?: string }, route: unknown, user: unknown): Promise<{
      proxyPath?: string[];
    }>;
  };
  const user = { username: "admin", groups: ["system:masters"], extra: {} };
  const podRoute = { resource: { group: "", plural: "pods", kind: "Pod" }, namespace: "default", name: "web", subresource: "exec" };
  const proxyRoute = { resource: { group: "", plural: "pods", kind: "Pod" }, subresource: "proxy", proxyPath: ["before"] };

  const podUrl = await server.admitPodConnect({ method: "GET" },
    new URL("http://kubernetes.default/api/v1/namespaces/default/pods/web/exec?command=sh"), podRoute, user);
  assert.deepEqual(reinvocations, [false, true]);
  assert.equal(podUrl.searchParams.get("command"), "echo");

  reinvocations.length = 0;
  mutateWebhookResult = (object) => ({ ...object, path: "after/rewrite" });
  const admittedProxy = await server.admitProxyConnect({ method: "GET" }, proxyRoute, user);
  assert.deepEqual(admittedProxy.proxyPath, ["after", "rewrite"]);
  assert.deepEqual(reinvocations, [false, true]);

  reinvocations.length = 0;
  mutateWebhookResult = (object) => ({ ...object, kind: "InvalidProxyOptions" });
  await assert.rejects(server.admitProxyConnect({ method: "GET" }, proxyRoute, user), /admission returned invalid proxy options/);
  assert.deepEqual(reinvocations, [false, true]);
});
