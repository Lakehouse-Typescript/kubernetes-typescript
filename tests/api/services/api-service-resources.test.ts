import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { UserInfo } from "../../../src/auth/authentication.js";
import { ApiServiceProxy, type ApiServiceBackendTarget } from "../../../src/server/api-service-proxy.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const target = { hostname: "localhost", port: 443, servername: "backend", host: "backend", rejectUnauthorized: true };

function response(value: unknown, statusCode = 200): { statusCode: number; body: Buffer } {
  return { statusCode, body: Buffer.from(JSON.stringify(value)) };
}

async function createProxy(groups: Array<{ group: string; version: string }>): Promise<ApiServiceProxy> {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("apiservices", "apiregistration.k8s.io", "v1")!;
  const store = new MemoryObjectStore();
  for (const { group, version } of groups) {
    await store.create(services, { apiVersion: services.apiVersion, kind: services.kind,
      metadata: { name: version + "." + group }, spec: { group, version } });
  }
  return new ApiServiceProxy(store, registry);
}

test("remote namespace cleanup discovers resources, follows pages and deletes with preconditions", async (context) => {
  const proxy = await createProxy([{ group: "example.com", version: "v1" }]);
  context.mock.method(proxy, "backendTarget", async () => target);
  const requests: Array<{ path: string; method?: string; body?: Buffer; user?: string }> = [];
  context.mock.method(proxy, "requestBody", async (_target: ApiServiceBackendTarget, path: string, _limit: number, _timeout: number, identity: UserInfo | undefined, _accept: string | undefined, _etag: string | undefined, method: string | undefined, body: Buffer | undefined) => {
    requests.push({ path, ...(method === undefined ? {} : { method }), ...(body === undefined ? {} : { body }),
      ...(identity === undefined ? {} : { user: identity.username }) });
    if (path === "/apis") return response({}, 404);
    if (path === "/apis/example.com/v1") return response({ groupVersion: "example.com/v1", resources: [
      { name: "widgets", kind: "Widget", namespaced: true, verbs: ["get", "list", "delete", "deletecollection"] },
      { name: "widgets/scale", kind: "Scale", namespaced: true, verbs: ["get", "update"] },
      { name: "clusters", kind: "Cluster", namespaced: false, verbs: ["delete"] },
      { name: "readonly", kind: "ReadOnly", namespaced: true, verbs: ["list"] },
    ] });
    if (method === "DELETE") return response({}, 200);
    const url = new URL(path, "https://backend");
    if (url.searchParams.has("continue")) {
      assert.equal(url.searchParams.get("continue"), "next page");
      return response({ items: [{ metadata: { name: "second" } }] });
    }
    return response({ metadata: { continue: "next page" }, items: [
      { kind: "Widget", metadata: { name: "first", namespace: "team", uid: "uid-1", finalizers: ["example.com/cleanup"] } },
    ] });
  });

  const discovery = await proxy.discoverNamespacedResources();
  assert.deepEqual(discovery, { resources: [{ group: "example.com", version: "v1", plural: "widgets",
    verbs: ["get", "list", "delete", "deletecollection"] }], discoveryErrors: [], parsingErrors: [] });
  const resource = discovery.resources[0]!;
  const items = await proxy.listNamespacedResource(resource, "team");
  assert.deepEqual(items.map((item) => item.metadata), [
    { name: "first", namespace: "team", uid: "uid-1", finalizers: ["example.com/cleanup"] },
    { name: "second", namespace: "team" },
  ]);
  assert.equal(items[1]?.kind, "widgets");
  assert.equal(await proxy.deleteNamespacedCollection(resource, "team"), true);
  await proxy.deleteNamespacedResource(resource, "team", items[0]!);
  const deletions = requests.filter((request) => request.method === "DELETE");
  assert.deepEqual(deletions.map((request) => request.path), [
    "/apis/example.com/v1/namespaces/team/widgets", "/apis/example.com/v1/namespaces/team/widgets/first",
  ]);
  assert.deepEqual(JSON.parse(deletions[1]!.body!.toString()) as unknown, {
    apiVersion: "v1", kind: "DeleteOptions", propagationPolicy: "Background", preconditions: { uid: "uid-1" },
  });
  assert.equal(deletions[0]?.user, "system:serviceaccount:kube-system:namespace-controller");
  assert.deepEqual(await proxy.resolveScaleResource({ apiVersion: "example.com/v1", kind: "Widget" }), {
    group: "example.com", version: "v1", plural: "widgets", kind: "Widget",
  });
  assert.equal(await proxy.resolveScaleResource({ apiVersion: "example.com/v1", kind: "ReadOnly" }), undefined);
  assert.deepEqual(await proxy.resolveMetricResource({ apiVersion: "example.com/v1", kind: "Cluster" }), {
    group: "example.com", version: "v1", plural: "clusters", kind: "Cluster",
  });
});

test("remote scaling and metrics use the autoscaler identity and preserve conflicts", async (context) => {
  const proxy = await createProxy([{ group: "example.com", version: "v1" },
    { group: "external.metrics.k8s.io", version: "v1beta1" }]);
  context.mock.method(proxy, "backendTarget", async () => target);
  const requests: Array<{ path: string; user?: string; method?: string; body?: Buffer }> = [];
  const scale = { apiVersion: "autoscaling/v1", kind: "Scale", metadata: { name: "demo", namespace: "team" },
    spec: { replicas: 3 }, status: { replicas: 2 } };
  let conflict = false;
  context.mock.method(proxy, "requestBody", async (_target: ApiServiceBackendTarget, path: string, _limit: number, _timeout: number, identity: UserInfo | undefined, _accept: string | undefined, _etag: string | undefined, method: string | undefined, body: Buffer | undefined) => {
    requests.push({ path, ...(identity === undefined ? {} : { user: identity.username }),
      ...(method === undefined ? {} : { method }), ...(body === undefined ? {} : { body }) });
    if (path.endsWith("/scale")) return method === "PUT" ? response({}, conflict ? 409 : 200) : response(scale);
    return response({ items: [{ metricName: "queue_depth", value: "12" }] });
  });
  const resource = { group: "example.com", version: "v1", plural: "widgets", kind: "Widget" };
  assert.deepEqual(await proxy.getScale(resource, "team", "demo"), scale);
  await proxy.updateScale(resource, "team", "demo", scale);
  assert.equal(requests[1]?.method, "PUT");
  assert.deepEqual(JSON.parse(requests[1]!.body!.toString()) as unknown, scale);
  conflict = true;
  await assert.rejects(proxy.updateScale(resource, "team", "demo", scale), (error: unknown) => error instanceof ApiError && error.reason === "Conflict");
  assert.deepEqual(await proxy.fetchAutoscalingMetric("external.metrics.k8s.io", "/namespaces/team/queue_depth"), {
    items: [{ metricName: "queue_depth", value: "12" }],
  });
  assert.equal(requests.at(-1)?.path, "/apis/external.metrics.k8s.io/v1beta1/namespaces/team/queue_depth");
  assert.ok(requests.every((request) => request.user === "system:serviceaccount:kube-system:horizontal-pod-autoscaler"));
});

test("remote core-group resources use the core API path and version", async (context) => {
  const proxy = await createProxy([{ group: "", version: "v2" }]);
  context.mock.method(proxy, "backendTarget", async () => target);
  context.mock.method(proxy, "requestBody", async () => response({ items: [{ metadata: { name: "widget" } }] }));
  const items = await proxy.listNamespacedResource({ group: "", version: "v2", plural: "widgets", verbs: ["list"] }, "team");
  assert.equal(items[0]?.apiVersion, "v2");
  assert.equal(items[0]?.kind, "widgets");
});

test("remote namespace cleanup reports incomplete lists and handles unavailable deletion endpoints", async (context) => {
  const proxy = await createProxy([{ group: "example.com", version: "v1" }]);
  context.mock.method(proxy, "backendTarget", async () => target);
  const resource = { group: "example.com", version: "v1", plural: "widgets", verbs: ["list", "delete", "deletecollection"] };
  let mode: "repeated" | "missing" | "continuation-missing" | "invalid" | "bad-document" = "repeated";
  let pageCalls = 0;
  context.mock.method(proxy, "requestBody", async (_target: ApiServiceBackendTarget, _path: string, _limit: number, _timeout: number, _identity: UserInfo | undefined, _accept: string | undefined, _etag: string | undefined, method: string | undefined) => {
    if (method === "DELETE" || mode === "missing") return response({}, 404);
    if (mode === "continuation-missing") {
      pageCalls++;
      return pageCalls === 1 ? response({ metadata: { continue: "next" }, items: [] }) : response({}, 404);
    }
    if (mode === "invalid") return response({ items: [{ metadata: { name: "other", namespace: "elsewhere" } }] });
    if (mode === "bad-document") return response({});
    return response({ metadata: { continue: "same" }, items: [] });
  });
  await assert.rejects(proxy.listNamespacedResource(resource, "team"), /Repeated resource list continuation/);
  mode = "invalid";
  await assert.rejects(proxy.listNamespacedResource(resource, "team"), /Invalid resource metadata/);
  mode = "bad-document";
  await assert.rejects(proxy.listNamespacedResource(resource, "team"), /Invalid resource list/);
  mode = "continuation-missing";
  pageCalls = 0;
  await assert.rejects(proxy.listNamespacedResource(resource, "team"), /Resource list became unavailable/);
  mode = "missing";
  assert.deepEqual(await proxy.listNamespacedResource(resource, "team"), []);
  assert.equal(await proxy.deleteNamespacedCollection(resource, "team"), false);
  await proxy.deleteNamespacedResource(resource, "team", { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "gone" } });
});

test("namespace discovery records malformed APIService versions and resource documents", async (context) => {
  const proxy = await createProxy([
    { group: "example.com", version: "v1" },
    { group: "invalid..group", version: "v1" },
    { group: "bad.example", version: "v_bad" },
    { group: "stale.example", version: "v1" },
    { group: "broken.example", version: "v1" },
    { group: "badlist.example", version: "v1" },
    { group: "malformed.example", version: "v1" },
    { group: "offline.example", version: "v1" },
    { group: "apps", version: "v1" },
  ]);
  context.mock.method(proxy, "aggregatedRemoteVersion", async (group: string) => {
    if (group === "stale.example") return { version: "v1", freshness: "Stale", resources: [] };
    if (group === "broken.example") throw new Error("backend error");
    if (group === "badlist.example") return { version: "v1", freshness: "Current", resources: {} as never };
    if (group === "malformed.example") return { version: "v1", freshness: "Current",
      resources: [{ resource: "missing-scope", verbs: ["delete"] }] };
    if (group === "offline.example") throw "backend offline";
    return { version: "v1", freshness: "Current", resources: [
      { resource: "widgets", scope: "Namespaced", verbs: ["get", "delete"] },
      { resource: "clusters", scope: "Cluster", verbs: ["delete"] },
      { resource: "readonly", scope: "Namespaced", verbs: ["get"] },
      { resource: "verbs-omitted", scope: "Namespaced" },
      { resource: "verbs-null", scope: "Namespaced", verbs: null },
      { resource: "Invalid_Name", scope: "Namespaced", verbs: ["delete"] },
      { resource: "broken-verbs", scope: "Namespaced", verbs: [1] },
      null,
    ] };
  });

  const result = await proxy.discoverNamespacedResources();
  assert.deepEqual(result.resources, [{ group: "example.com", version: "v1", plural: "widgets", verbs: ["get", "delete"] }]);
  assert.deepEqual(result.discoveryErrors, ["Discovery failed for broken.example/v1: backend error",
    "Discovery failed for offline.example/v1: backend offline", "Discovery failed for stale.example/v1"]);
  assert.deepEqual(result.parsingErrors, [
    "Invalid group version bad.example/v_bad",
    "Invalid group version invalid..group/v1",
    "Invalid resource discovery for example.com/v1",
    "Invalid resource discovery for example.com/v1",
    "Invalid resource discovery for example.com/v1",
    "Invalid resource discovery for malformed.example/v1",
    "Invalid resource list for badlist.example/v1",
  ]);
  assert.equal(await proxy.resolveScaleResource({ apiVersion: "apps/v1", kind: "Deployment" }), undefined);
  assert.equal(await proxy.resolveScaleResource({ apiVersion: "badlist.example/v1", kind: "Widget" }), undefined);
  await assert.rejects(proxy.resolveScaleResource({ apiVersion: "stale.example/v1", kind: "Widget" }),
    /Discovery failed for autoscaler resource group stale.example/);
});

test("autoscaling metrics reject invalid groups and paths and report backend failures", async (context) => {
  const unconfigured = await createProxy([]);
  await assert.rejects(unconfigured.fetchAutoscalingMetric("metrics.example", "/values"), /unsupported autoscaling metrics API group/);
  await assert.rejects(unconfigured.fetchAutoscalingMetric("custom.metrics.k8s.io", "values"), /path is invalid/);
  await assert.rejects(unconfigured.fetchAutoscalingMetric("custom.metrics.k8s.io", "//values"), /path is invalid/);
  await assert.rejects(unconfigured.fetchAutoscalingMetric("custom.metrics.k8s.io", "/namespaces/../values"), /path is invalid/);
  await assert.rejects(unconfigured.fetchAutoscalingMetric("custom.metrics.k8s.io", "/values"), /is not configured/);
  await assert.rejects(unconfigured.listNamespacedResource({ group: "missing.example", version: "v1", plural: "widgets", verbs: ["list"] }, "team"),
    /APIService no longer serves missing.example\/v1/);
  assert.equal(await unconfigured.resolveScaleResource({ kind: "Widget" }), undefined);
  assert.equal(await unconfigured.resolveScaleResource({ apiVersion: "example.com/v1" }), undefined);
  assert.equal(await unconfigured.resolveScaleResource({ apiVersion: "invalid", kind: "Widget" }), undefined);
  assert.equal(await unconfigured.resolveScaleResource({ apiVersion: "missing.example/v1", kind: "Widget" }), undefined);

  const proxy = await createProxy([{ group: "external.metrics.k8s.io", version: "v1beta1" }]);
  context.mock.method(proxy, "backendTarget", async () => target);
  let result: { statusCode: number; body: Buffer } = response({}, 503);
  context.mock.method(proxy, "requestBody", async () => result);
  await assert.rejects(proxy.fetchAutoscalingMetric("external.metrics.k8s.io", "/namespaces/team/queue"), /returned status 503/);
  result = { statusCode: 200, body: Buffer.from("not-json") };
  await assert.rejects(proxy.fetchAutoscalingMetric("external.metrics.k8s.io", "/namespaces/team/queue"), /returned invalid JSON/);
  result = response({ items: [] });
  assert.deepEqual(await proxy.fetchAutoscalingMetric("external.metrics.k8s.io", "/namespaces/team/queue"), { items: [] });
});
