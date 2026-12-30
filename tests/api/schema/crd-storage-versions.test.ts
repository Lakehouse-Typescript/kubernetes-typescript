import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const schema = { openAPIV3Schema: {
  type: "object",
  properties: { spec: { type: "object", properties: { value: { type: "string" } } } },
} };

function definition(): KubernetesObject {
  return {
    apiVersion: "apiextensions.k8s.io/v1",
    kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com", scope: "Namespaced",
      names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v1beta1", served: true, storage: true, deprecated: true, schema }],
    },
  };
}

function port(server: KubeApiServer): number {
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  return native.address().port;
}

async function request(server: KubeApiServer, method: string, path: string, body?: unknown) {
  const response = await fetch("http://127.0.0.1:" + port(server) + path, {
    method,
    headers: {
      authorization: "Bearer admin-token",
      ...(body === undefined ? {} : { "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, warning: response.headers.get("warning"), body: await response.json() as KubernetesObject };
}

async function eventually(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("condition did not become true");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

test("CRD storage changes preserve objects and synchronize replicas", { timeout: 30_000 }, async () => {
  const store = new MemoryObjectStore();
  const first = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  const second = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await first.listen();
  await second.listen();
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  const crd = crds + "/widgets.example.com";
  const oldPath = "/apis/example.com/v1beta1/namespaces/default/widgets";
  const newPath = "/apis/example.com/v1/namespaces/default/widgets";
  try {
    assert.equal((await request(first, "POST", crds, definition())).status, 201);
    const created = await request(first, "POST", oldPath, {
      apiVersion: "example.com/v1beta1", kind: "Widget", metadata: { name: "one", namespace: "default" }, spec: { value: "before" },
    });
    assert.equal(created.status, 201);
    await eventually(async () => (await request(second, "GET", oldPath + "/one")).status === 200);
    assert.match((await request(first, "GET", oldPath + "/one")).warning ?? "", /deprecated/);
    const versions = [
      { name: "v1beta1", served: true, storage: false, deprecated: true, schema },
      { name: "v1", served: true, storage: true, schema },
    ];
    const changed = await request(first, "PATCH", crd, { spec: { versions } });
    assert.equal(changed.status, 200, JSON.stringify(changed.body));
    assert.deepEqual(changed.body.status?.storedVersions, ["v1beta1", "v1"]);
    await eventually(async () => (await request(second, "GET", newPath + "/one")).status === 200);
    const read = await request(second, "GET", newPath + "/one");
    assert.equal(read.body.apiVersion, "example.com/v1");
    assert.equal(read.body.spec?.value, "before");
    const resource = (first as unknown as { registry: ResourceRegistry }).registry.getByPlural("widgets", "example.com", "v1")!;
    assert.equal((await store.get(resource, "default", "one"))?.apiVersion, "example.com/v1beta1");
    const rewritten = await request(second, "PATCH", newPath + "/one", { spec: { value: "after" } });
    assert.equal(rewritten.status, 200);
    assert.equal((await store.get(resource, "default", "one"))?.apiVersion, "example.com/v1");
    assert.equal((await request(first, "PATCH", crd, { spec: { versions: [versions[1]] } })).status, 422);
    assert.equal((await request(first, "PATCH", crd + "/status", { status: { storedVersions: ["v1beta1"] } })).status, 422);
    assert.equal((await request(first, "PATCH", crd + "/status", { status: { storedVersions: ["v1"] } })).status, 200);
    const removed = await request(first, "PATCH", crd, { spec: { versions: [versions[1]] } });
    assert.equal(removed.status, 200, JSON.stringify(removed.body));
    await eventually(async () => (await request(second, "GET", oldPath + "/one")).status === 404);
    assert.equal((await request(second, "GET", newPath + "/one")).body.spec?.value, "after");
  } finally {
    await Promise.all([first.close(), second.close()]);
  }
});

test("legacy version-keyed custom resources are relocated at startup", { timeout: 30_000 }, async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const crdResource = registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1")!;
  const crd = definition();
  crd.status = { storedVersions: ["v1beta1"] };
  const [resource] = registry.registerCustomResourceDefinition(crd);
  assert.ok(resource);
  const legacy = { ...resource, customResourceDefinition: undefined };
  await store.create(crdResource, crd);
  await store.create(legacy, {
    apiVersion: "example.com/v1beta1", kind: "Widget",
    metadata: { name: "legacy", namespace: "default", uid: "legacy-uid" }, spec: { value: "kept" },
  });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await server.listen();
  try {
    const result = await request(server, "GET", "/apis/example.com/v1beta1/namespaces/default/widgets/legacy");
    assert.equal(result.status, 200);
    assert.equal(result.body.metadata.uid, "legacy-uid");
    assert.equal(result.body.spec?.value, "kept");
    assert.equal(await store.get(legacy, "default", "legacy"), undefined);
  } finally { await server.close(); }
});

test("an unserved storage version remains usable for persistence", { timeout: 30_000 }, async () => {
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await server.listen();
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  const crd = definition();
  crd.spec!.versions = [
    { name: "v1beta1", served: false, storage: true, schema },
    { name: "v1", served: true, storage: false, deprecated: true, deprecationWarning: "Use v2 instead", schema },
  ];
  try {
    const created = await request(server, "POST", crds, crd);
    assert.equal(created.status, 201, JSON.stringify(created.body));
    const path = "/apis/example.com/v1/namespaces/default/widgets";
    const object = await request(server, "POST", path, {
      apiVersion: "example.com/v1", kind: "Widget",
      metadata: { name: "one", namespace: "default" }, spec: { value: "stored" },
    });
    assert.equal(object.status, 201, JSON.stringify(object.body));
    const registry = (server as unknown as { registry: ResourceRegistry }).registry;
    assert.equal(registry.getByPlural("widgets", "example.com", "v1beta1"), undefined);
    const served = registry.getByPlural("widgets", "example.com", "v1")!;
    assert.equal((await store.get(served, "default", "one"))?.apiVersion, "example.com/v1beta1");
    const read = await request(server, "GET", path + "/one");
    assert.equal(read.body.apiVersion, "example.com/v1");
    assert.match(read.warning ?? "", /Use v2 instead/);
    assert.equal((await request(server, "GET", "/apis/example.com/v1beta1/namespaces/default/widgets/one")).status, 404);
  } finally { await server.close(); }
});

test("conversion webhooks receive only objects that need conversion", async () => {
  const registry = new ResourceRegistry();
  const crd = definition();
  crd.spec!.versions = [
    { name: "v1beta1", served: true, storage: true, schema },
    { name: "v1", served: true, storage: false, schema },
  ];
  crd.spec!.conversion = { strategy: "Webhook", webhook: {
    conversionReviewVersions: ["v1"], clientConfig: { url: "https://example.test/convert" },
  } };
  const resources = registry.registerCustomResourceDefinition(crd);
  const source = resources.find((resource) => resource.version === "v1beta1")!;
  const target = resources.find((resource) => resource.version === "v1")!;
  const server = new KubeApiServer();
  const internal = server as unknown as {
    convertCustomResourceObjects(objects: KubernetesObject[], source: ResourceDefinition, target: ResourceDefinition): Promise<KubernetesObject[]>;
    webhookClient: { target: () => Promise<object>; postReview: (target: object, review: {
      apiVersion: string; request: { uid: string; desiredAPIVersion: string; objects: KubernetesObject[] };
    }) => Promise<unknown> };
  };
  const calls: KubernetesObject[][] = [];
  internal.webhookClient.target = async () => ({});
  internal.webhookClient.postReview = async (_target, review) => {
    calls.push(review.request.objects);
    return { apiVersion: review.apiVersion, kind: "ConversionReview", response: {
      uid: review.request.uid, result: { status: "Success" },
      convertedObjects: review.request.objects.map((object) => ({ ...object, apiVersion: review.request.desiredAPIVersion })),
    } };
  };
  const widget = (name: string, apiVersion: string): KubernetesObject => ({ apiVersion, kind: "Widget", metadata: { name } });
  const objects = [widget("current", target.apiVersion), widget("old", source.apiVersion), widget("another", target.apiVersion)];
  const converted = await internal.convertCustomResourceObjects(objects, source, target);
  assert.deepEqual(calls.map((call) => call.map((object) => object.metadata.name)), [["old"]]);
  assert.deepEqual(converted.map((object) => [object.metadata.name, object.apiVersion]), [
    ["current", target.apiVersion], ["old", target.apiVersion], ["another", target.apiVersion],
  ]);
  await internal.convertCustomResourceObjects(converted, source, target);
  assert.equal(calls.length, 1);

  const old = { ...widget("old", source.apiVersion), metadata: { name: "old", namespace: "ns", uid: "uid", labels: { team: "old" } } };
  const unchanged = await internal.convertCustomResourceObjects([old], { ...source, conversion: { strategy: "None" } }, target);
  assert.equal(unchanged[0]?.apiVersion, target.apiVersion);
  assert.equal(old.apiVersion, source.apiVersion);
  const unavailable = (pattern: RegExp) => (error: unknown) =>
    error instanceof ApiError && error.reason === "ServiceUnavailable" && pattern.test(error.message);
  const reply = (review: { apiVersion: string; request: { uid: string; desiredAPIVersion: string; objects: KubernetesObject[] } }) => ({
    apiVersion: review.apiVersion, kind: "ConversionReview", response: { uid: review.request.uid,
      result: { status: "Success" }, convertedObjects: review.request.objects.map((object) => ({ ...object,
        apiVersion: review.request.desiredAPIVersion, metadata: { ...object.metadata, labels: { team: "new" },
          annotations: { converted: "yes" }, resourceVersion: "changed" } })) },
  });
  internal.webhookClient.postReview = async (_target, review) => reply(review);
  const [updated] = await internal.convertCustomResourceObjects([old], source, target);
  assert.deepEqual(updated?.metadata, { ...old.metadata, labels: { team: "new" }, annotations: { converted: "yes" } });

  const scenarios: Array<[RegExp, (review: Parameters<typeof reply>[0]) => unknown]> = [
    [/invalid ConversionReview/, () => ({ kind: "Other" })],
    [/mismatched request UID/, (review) => ({ ...reply(review), response: { ...reply(review).response, uid: "other" } })],
    [/reported failure: unavailable/, (review) => ({ ...reply(review), response: { ...reply(review).response,
      result: { status: "Failure", message: "unavailable" } } })],
    [/wrong number of objects/, (review) => ({ ...reply(review), response: { ...reply(review).response, convertedObjects: [] } })],
    [/invalid object/, (review) => ({ ...reply(review), response: { ...reply(review).response, convertedObjects: [null] } })],
    [/changed object identity/, (review) => ({ ...reply(review), response: { ...reply(review).response,
      convertedObjects: [{ ...old, apiVersion: target.apiVersion, metadata: { ...old.metadata, uid: "other" } }] } })],
  ];
  for (const [message, response] of scenarios) {
    internal.webhookClient.postReview = async (_target, review) => response(review);
    await assert.rejects(internal.convertCustomResourceObjects([old], source, target), unavailable(message));
  }
  internal.webhookClient.postReview = async () => { throw new Error("connection closed"); };
  await assert.rejects(internal.convertCustomResourceObjects([old], source, target), unavailable(/connection closed/));
  await assert.rejects(internal.convertCustomResourceObjects([old], { ...source, conversion: {
    strategy: "Webhook", webhook: { conversionReviewVersions: ["v2"], clientConfig: { url: "https://example.test" } },
  } }, target), unavailable(/no supported ConversionReview version/));
});

test("filtered watches convert current and previous custom objects to the requested version", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const abort = new AbortController();
  const timeout = setTimeout(() => abort.abort(), 12_000);
  const crd = definition();
  crd.spec!.versions = [
    { name: "v1beta1", served: true, storage: true, schema },
    { name: "v1", served: true, storage: false, schema },
  ];
  const oldPath = "/apis/example.com/v1beta1/namespaces/default/widgets";
  const newPath = "/apis/example.com/v1/namespaces/default/widgets";
  try {
    assert.equal((await request(server, "POST", "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", crd)).status, 201);
    const created = await request(server, "POST", oldPath, { apiVersion: "example.com/v1beta1", kind: "Widget",
      metadata: { name: "one", namespace: "default", labels: { track: "off" } }, spec: { value: "before" } });
    assert.equal(created.status, 201);
    const watch = await fetch("http://127.0.0.1:" + port(server) + newPath + "?watch=1&labelSelector=track%3Don&resourceVersion=" +
      created.body.metadata.resourceVersion, { headers: { authorization: "Bearer admin-token" }, signal: abort.signal });
    assert.equal(watch.status, 200);
    const reader = watch.body!.getReader(), decoder = new TextDecoder();
    let pending = "";
    const next = async () => {
      while (!pending.includes("\n")) {
        const chunk = await reader.read();
        assert.equal(chunk.done, false);
        pending += decoder.decode(chunk.value, { stream: true });
      }
      const newline = pending.indexOf("\n");
      const event = JSON.parse(pending.slice(0, newline)) as { type: string; object: KubernetesObject };
      pending = pending.slice(newline + 1);
      return event;
    };
    assert.equal((await request(server, "PATCH", oldPath + "/one", { metadata: { labels: { track: "on" } } })).status, 200);
    const added = await next();
    assert.equal(added.type, "ADDED");
    assert.equal(added.object.apiVersion, "example.com/v1");
    assert.equal((await request(server, "PATCH", oldPath + "/one", { metadata: { labels: { track: "off" } },
      spec: { value: "after" } })).status, 200);
    const deleted = await next();
    assert.equal(deleted.type, "DELETED");
    assert.equal(deleted.object.apiVersion, "example.com/v1");
    assert.equal(deleted.object.metadata.labels?.track, "on");
    assert.equal(deleted.object.spec?.value, "before");
  } finally { clearTimeout(timeout); abort.abort(); await server.close(); }
});
