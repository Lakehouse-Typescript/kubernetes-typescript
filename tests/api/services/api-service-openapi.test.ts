import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { UserInfo } from "../../../src/auth/authentication.js";
import { ApiServiceProxy, type ApiServiceBackendTarget } from "../../../src/server/api-service-proxy.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resource = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;
  async function add(group: string, priority: number) {
    return store.create(resource, { apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { name: "v1." + group }, spec: { group, version: "v1", groupPriorityMinimum: priority,
        versionPriority: 10, service: { name: group, namespace: "ns" } } });
  }
  const proxy = new ApiServiceProxy(store, registry);
  return { proxy, store, resource, add };
}

test("APIService OpenAPI discovery merges routes by priority and falls back to v2", async (context) => {
  const { proxy, store, resource, add } = await fixture();
  const alpha = await add("alpha.example", 20);
  await add("beta.example", 10);
  await add("fallback.example", 5);
  await add("apps", 100);
  let now = Date.now();
  context.mock.method(Date, "now", () => now);
  context.mock.method(proxy, "backendTarget", async (service: KubernetesObject) => ({ hostname: service.metadata.name!, port: 443,
    servername: "localhost", host: "localhost", rejectUnauthorized: true }));
  let unavailable = false;
  const calls: string[] = [];
  context.mock.method(proxy, "requestBody", async (target: ApiServiceBackendTarget, path: string) => {
    calls.push(target.hostname + path);
    if (path === "/openapi/v3") {
      if (target.hostname === "v1.fallback.example") return { statusCode: 404, body: Buffer.alloc(0) };
      if (unavailable) throw new Error("backend unavailable");
      const group = target.hostname.slice(3);
      return { statusCode: 200, body: Buffer.from(JSON.stringify({ paths: {
        ["apis/" + group + "/v1"]: { serverRelativeURL: "/openapi/v3/remote?hash=valid-123" },
        "apis/shared.example/v1": { serverRelativeURL: "/openapi/v3/shared?hash=" + group },
        "apis/apps/v1": { serverRelativeURL: "/openapi/v3/apps" },
        "apis/invalid": { serverRelativeURL: "http://[" },
        "apis/empty/v1": {}, "apis/other/v1/extra": { serverRelativeURL: "/ignored" },
      } })) };
    }
    const group = target.hostname.slice(3);
    return group === "fallback.example" ? { statusCode: 200, etag: '"v1"', body: Buffer.from(JSON.stringify({
      swagger: "2.0", info: { title: "Fallback", version: "v1" },
      paths: { "/apis/fallback.example/v1/widgets": { get: { responses: { "200": { description: "ok" } } } } },
    })) } : { statusCode: 503, body: Buffer.alloc(0) };
  });
  const [first, concurrent] = await Promise.all([proxy.openApiV3Discovery(), proxy.openApiV3Discovery()]);
  assert.equal(first, concurrent);
  assert.equal(first.routes.get("apis/shared.example/v1")?.metadata.name, "v1.alpha.example");
  assert.equal(first.paths["apis/alpha.example/v1"]?.serverRelativeURL, "/openapi/v3/apis/alpha.example/v1?hash=valid-123");
  assert.equal(first.paths["apis/apps/v1"], undefined);
  assert.equal(first.paths["apis/invalid"], undefined);
  assert.ok(first.documents.has("apis/fallback.example/v1"));
  assert.ok(!calls.some((call) => call.startsWith("v1.apps")));
  const count = calls.length;
  assert.equal(await proxy.openApiV3Discovery(), first);
  assert.equal(calls.length, count);
  unavailable = true;
  now += 16_000;
  const stale = await proxy.openApiV3Discovery();
  assert.equal(stale.routes.get("apis/alpha.example/v1")?.metadata.name, "v1.alpha.example");
  await store.delete(resource, undefined, alpha.metadata.name!, alpha.metadata.resourceVersion);
  now += 16_000;
  const removed = await proxy.openApiV3Discovery();
  assert.equal(removed.routes.get("apis/alpha.example/v1"), undefined);
  assert.equal(removed.routes.get("apis/shared.example/v1")?.metadata.name, "v1.beta.example");
});

test("APIService OpenAPI v3 skips a fallback when the remote v2 document is unavailable", async (context) => {
  const { proxy, store, add } = await fixture();
  await add("unavailable-v2.example", 10);
  const paths: string[] = [];
  context.mock.method(proxy, "backendTarget", async (service: KubernetesObject) => ({
    hostname: service.metadata.name!, port: 443, servername: "localhost", host: "localhost", rejectUnauthorized: true,
  }));
  context.mock.method(proxy, "requestBody", async (_target: ApiServiceBackendTarget, path: string) => {
    paths.push(path);
    return { statusCode: path === "/openapi/v3" ? 404 : 503, body: Buffer.alloc(0) };
  });

  try {
    const discovery = await proxy.openApiV3Discovery();
    assert.deepEqual(discovery.paths, {});
    assert.equal(discovery.routes.size, 0);
    assert.equal(discovery.documents.size, 0);
    assert.deepEqual(paths.sort(), ["/openapi/v2", "/openapi/v3"]);
  } finally {
    await store.close();
  }
});

test("APIService OpenAPI v2 reuses ETags and retains the last successful document", async (context) => {
  const { proxy, add } = await fixture();
  await add("widgets.example", 10);
  let now = Date.now(), response = "initial";
  context.mock.method(Date, "now", () => now);
  context.mock.method(proxy, "backendTarget", async () => ({ hostname: "localhost", port: 443,
    servername: "localhost", host: "localhost", rejectUnauthorized: true }));
  const etags: Array<string | undefined> = [];
  context.mock.method(proxy, "requestBody", async (_target: ApiServiceBackendTarget, path: string, _limit: number, _timeout: number, _identity: UserInfo | undefined, _accept: string | undefined, etag: string | undefined) => {
    assert.equal(path, "/openapi/v2");
    etags.push(etag);
    if (response === "unchanged") return { statusCode: 304, body: Buffer.alloc(0) };
    if (response === "broken") return { statusCode: 200, body: Buffer.from("invalid") };
    return { statusCode: 200, etag: '"version-1"', body: Buffer.from(JSON.stringify({ swagger: "2.0",
      paths: { "/apis/widgets.example/v1/widgets": { get: { responses: { "200": { description: "ok" } } } } } })) };
  });
  const first = await proxy.openApiV2Document();
  assert.ok((first.paths as Record<string, unknown>)["/apis/widgets.example/v1/widgets"]);
  response = "unchanged";
  now += 16_000;
  assert.equal(await proxy.openApiV2Document(), first);
  response = "broken";
  now += 16_000;
  assert.equal(await proxy.openApiV2Document(), first);
  assert.deepEqual(etags, [undefined, '"version-1"', '"version-1"']);
});

test("concurrent APIService OpenAPI v2 requests share one upstream read", async (context) => {
  const { proxy, store, add } = await fixture();
  await add("concurrent.example", 10);
  let finishRequest!: (response: { statusCode: number; body: Buffer }) => void;
  let requestStarted!: () => void;
  const pendingRequest = new Promise<{ statusCode: number; body: Buffer }>((resolve) => { finishRequest = resolve; });
  const started = new Promise<void>((resolve) => { requestStarted = resolve; });
  let calls = 0;
  context.mock.method(proxy, "backendTarget", async () => ({ hostname: "localhost", port: 443,
    servername: "localhost", host: "localhost", rejectUnauthorized: true }));
  context.mock.method(proxy, "requestBody", () => {
    calls++;
    requestStarted();
    return pendingRequest;
  });

  try {
    const first = proxy.openApiV2Document();
    await started;
    const second = proxy.openApiV2Document();
    finishRequest({ statusCode: 200, body: Buffer.from(JSON.stringify({ swagger: "2.0", paths: {
      "/apis/concurrent.example/v1/widgets": { get: { responses: { "200": { description: "ok" } } } },
    } })) });
    const [firstDocument, secondDocument] = await Promise.all([first, second]);
    assert.strictEqual(secondDocument, firstDocument);
    assert.equal(calls, 1);
  } finally {
    await store.close();
  }
});
