import assert from "node:assert/strict";
import type { IncomingMessage, ServerResponse } from "node:http";
import test from "node:test";
import { gunzipSync } from "node:zlib";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import { ApiDiscoveryHandler } from "../src/server/api-discovery-handler.js";
import { aggregatedDiscoveryMediaType } from "../src/server/aggregated-discovery.js";

type Options = ConstructorParameters<typeof ApiDiscoveryHandler>[0];
const user = { username: "reader", groups: [] };

class ResponseCapture {
  statusCode = 0;
  headers: Record<string, string | number> = {};
  body: unknown;
  setHeader(name: string, value: string | number) { this.headers[name.toLowerCase()] = value; }
  end(body?: unknown) { this.body = body; }
  json(): Record<string, unknown> { return this.body as Record<string, unknown>; }
}

function fixture() {
  const registry = new ResourceRegistry();
  let shuttingDown = false, storageReady = true, revision = 0;
  let document = { swagger: "2.0", info: { title: "test", version: "v1" }, paths: {} };
  const remoteService = { metadata: { name: "v1.remote.example" } };
  const remoteVersions: string[] = [];
  const groups = [
    { name: "apps", versions: [{ version: "v1", groupVersion: "apps/v1" }] },
    { name: "remote.example", versions: Array.from({ length: 10 }, (_, index) => ({
      version: "v" + (index + 1), groupVersion: "remote.example/v" + (index + 1),
    })) },
    { name: "empty.example", versions: [] },
  ];
  const proxy = {
    groupsForDiscovery: async () => groups,
    forGroupVersion: async (group: string, version: string) =>
      group === "remote.example" && version === "v1" ? remoteService : undefined,
    aggregatedRemoteVersion: async (group: string, version: string) => {
      remoteVersions.push(group + "/" + version);
      return { version, resources: [], freshness: "Current" };
    },
    openApiV2Document: async () => document,
    openApiV3Discovery: async () => ({
      paths: { "apis/remote.example/v1": { serverRelativeURL: "/openapi/v3/apis/remote.example/v1" } },
      documents: new Map([["apis/legacy.example/v1", { body: '{"remote":true}', hash: "legacy" }]]),
      routes: new Map([["apis/proxy.example/v1", remoteService]]),
    }),
  };
  const proxied: string[] = [];
  const options = {
    registry, apiServiceProxy: proxy,
    store: { currentRevision: async () => { if (!storageReady) throw new Error("offline"); return ++revision; } },
    openApiV3: {
      discovery: (extra: string[], paths: Record<string, unknown>) => ({ body: JSON.stringify({ extra, paths }), hash: "index" }),
      document: (path: string) => path === "api/v1" ? { body: '{"local":true}', hash: "local" } : undefined,
    },
    serviceAccountTokens: undefined,
    metrics: { render: (active: number) => "requests " + active + "\n" },
    isShuttingDown: () => shuttingDown, activeRequests: () => 2,
    sendJson: (response: ServerResponse, status: number, value: unknown, headers?: Record<string, string>) => {
      response.statusCode = status;
      for (const [name, header] of Object.entries(headers ?? {})) response.setHeader(name, header);
      response.end(value);
    },
    proxyApiServiceRequest: async (_request: IncomingMessage, response: ServerResponse) => {
      proxied.push("request"); response.statusCode = 202; response.end("proxied");
    },
  } as unknown as Options;
  const handler = new ApiDiscoveryHandler(options);
  async function request(path: string, method = "GET", headers: Record<string, string> = {}) {
    const response = new ResponseCapture();
    const incoming = { method, url: path, headers } as unknown as IncomingMessage;
    const handled = await handler.handle(incoming, response as unknown as ServerResponse,
      path.split("?")[0]!.split("/").filter(Boolean), user, new URL(path, "http://localhost"));
    return { response, handled };
  }
  return { request, remoteVersions, proxied, shutdown: () => { shuttingDown = true; },
    storageOffline: () => { storageReady = false; }, changeDocument: () => { document = { ...document, info: { title: "updated", version: "v1" } }; } };
}

test("health and metrics reflect shutdown, storage and read methods", async () => {
  const f = fixture();
  for (const path of ["/healthz", "/livez", "/readyz"]) {
    const { response } = await f.request(path);
    assert.equal(response.statusCode, 200);
    assert.equal(response.body, "ok\n");
  }
  assert.equal((await f.request("/metrics")).response.body, "requests 2\n");
  assert.equal((await f.request("/metrics", "HEAD")).response.body, undefined);
  await assert.rejects(f.request("/healthz", "POST"), (error: unknown) => error instanceof ApiError && error.reason === "MethodNotAllowed");
  f.storageOffline();
  await assert.rejects(f.request("/readyz"), (error: unknown) => error instanceof ApiError && /storage/.test(error.message));
  f.shutdown();
  await assert.rejects(f.request("/readyz"), (error: unknown) => error instanceof ApiError && /terminating/.test(error.message));
  assert.equal((await f.request("/livez")).response.statusCode, 200);
  assert.equal((await f.request("/unhandled")).handled, false);
});

test("discovery negotiates legacy and aggregated forms across local and remote versions", async () => {
  const f = fixture();
  const accept = aggregatedDiscoveryMediaType;
  const legacy = (await f.request("/api", "GET", { accept: accept + ";q=0.5, application/json;q=1" })).response;
  assert.equal(legacy.json().kind, "APIVersions");
  assert.deepEqual(legacy.json().versions, ["v1"]);
  const core = (await f.request("/api", "GET", { accept })).response;
  assert.equal(core.headers["content-type"], accept);
  const items = core.json().items as Array<{ versions: Array<{ resources: Array<{ resource: string; subresources?: Array<{ subresource: string }> }> }> }>;
  const pods = items[0]!.versions[0]!.resources.find((resource) => resource.resource === "pods");
  assert.ok(pods?.subresources?.some((subresource) => subresource.subresource === "log"));
  const groups = (await f.request("/apis")).response.json();
  assert.equal(groups.kind, "APIGroupList");
  assert.equal((await f.request("/apis/empty.example")).response.json().preferredVersion, undefined);
  const aggregated = (await f.request("/apis", "GET", { accept })).response;
  assert.equal(aggregated.json().kind, "APIGroupDiscoveryList");
  assert.equal(f.remoteVersions.length, 10);
  assert.equal(new Set(f.remoteVersions).size, 10);
  assert.equal((await f.request("/apis/apps/v1")).response.json().groupVersion, "apps/v1");
  assert.equal((await f.request("/apis/remote.example/v1")).response.statusCode, 202);
  assert.deepEqual(f.proxied, ["request"]);
  for (const path of ["/api/v2", "/apis/missing.example", "/apis/remote.example/v99"]) {
    await assert.rejects(f.request(path), (error: unknown) => error instanceof ApiError && error.reason === "NotFound");
  }
});

test("OpenAPI negotiates encodings, cache validation, hashes and remote routes", async () => {
  const f = fixture();
  const json = (await f.request("/openapi/v2")).response;
  assert.equal(json.statusCode, 200);
  assert.ok(Buffer.isBuffer(json.body));
  const etag = String(json.headers.etag);
  assert.equal((await f.request("/openapi/v2", "GET", { "if-none-match": "W/" + etag })).response.statusCode, 304);
  const protobuf = (await f.request("/openapi/v2", "GET", { accept: "application/com.github.proto-openapi.spec.v2@v1.0+protobuf" })).response;
  assert.match(String(protobuf.headers["content-type"]), /protobuf/);
  assert.ok(Buffer.isBuffer(protobuf.body) && protobuf.body.length > 0);
  assert.notEqual(protobuf.headers.etag, etag);
  assert.equal((await f.request("/openapi/v2", "HEAD")).response.body, undefined);
  f.changeDocument();
  assert.notEqual((await f.request("/openapi/v2")).response.headers.etag, etag);
  const rejected = (await f.request("/openapi/v3/api/v1", "GET", { accept: "text/plain" })).response;
  assert.equal(rejected.statusCode, 406);
  const redirect = (await f.request("/openapi/v3/api/v1?hash=old")).response;
  assert.equal(redirect.statusCode, 301);
  assert.equal(redirect.headers.location, "/openapi/v3/api/v1?hash=local");
  const cached = (await f.request("/openapi/v3/api/v1?hash=local", "GET", { "accept-encoding": "gzip" })).response;
  assert.equal(cached.headers["cache-control"], "public, immutable");
  assert.equal(cached.headers["content-encoding"], "gzip");
  assert.equal(gunzipSync(cached.body as Buffer).toString(), '{"local":true}');
  assert.equal((await f.request("/openapi/v3/api/v1", "GET", { "if-none-match": '"local"' })).response.statusCode, 304);
  assert.equal((await f.request("/openapi/v3/api/v1", "HEAD")).response.body, undefined);
  assert.equal((await f.request("/openapi/v3/apis/legacy.example/v1")).response.statusCode, 200);
  assert.equal((await f.request("/openapi/v3/apis/proxy.example/v1")).response.statusCode, 202);
  assert.equal((await f.request("/openapi/v3")).response.statusCode, 200);
  await assert.rejects(f.request("/openapi/v3", "POST"), (error: unknown) => error instanceof ApiError && error.reason === "MethodNotAllowed");
  for (const path of ["/openapi/v3/no/such/path/too/long", "/openapi/v3/missing", "/openapi/v3/.well-known/openid-configuration", "/openapi/v3/openid/v1/jwks", "/openapi/v9"]) {
    await assert.rejects(f.request(path), (error: unknown) => error instanceof ApiError && error.reason === "NotFound");
  }
});
