import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { WatchEventEncodings } from "../../../src/server/watch-event-encodings.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreWatchEvent, WatchOptions, WatchSubscription } from "../../../src/storage/object-store.js";

const registry = new ResourceRegistry(), configMaps = registry.getByPlural("configmaps")!;

function freeze<T>(value: T): T {
  if (typeof value === "object" && value !== null && !Object.isFrozen(value)) {
    Object.freeze(value);
    Object.values(value).forEach(freeze);
  }
  return value;
}

/** Fails as soon as anyone changes an event that other watches receive as well. */
class FrozenEventsStore extends MemoryObjectStore {
  shared = 0;

  override async watch(options: WatchOptions): Promise<WatchSubscription> {
    const subscription = await super.watch(options);
    if (options.sharedEvents !== true) return subscription;
    this.shared++;
    const { events } = subscription;
    return { ...subscription, close: () => subscription.close(), events: (async function* (): AsyncGenerator<StoreWatchEvent> {
      for await (const event of events) yield freeze(event);
    })() };
  }
}

async function withServer(run: (call: (method: string, path: string, body?: unknown, headers?: Record<string, string>) => Promise<Response>,
  store: FrozenEventsStore) => Promise<void>): Promise<void> {
  const store = new FrozenEventsStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const { port } = (server as unknown as { server: { address(): { port: number } } }).server.address();
  try {
    await run((method, path, body, headers = {}) => fetch(`http://127.0.0.1:${port}${path}`, { method,
      headers: { authorization: "Bearer test-token", "content-type": "application/json", ...headers },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) }), store);
  } finally {
    await server.close();
    await store.close();
  }
}

/** Reads the events of a watch until it has the given number of them. */
async function events(response: Response, count: number): Promise<Array<{ type: string; object: KubernetesObject & Record<string, unknown> }>> {
  assert.equal(response.status, 200);
  const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
  let text = "";
  while (text.split("\n").length <= count) {
    const { done, value } = await reader.read();
    if (done) break;
    text += value;
  }
  await reader.cancel();
  return text.split("\n").slice(0, count).map((line) => JSON.parse(line) as { type: string; object: KubernetesObject & Record<string, unknown> });
}

test("watches with different selectors and formats each receive their own view of shared changes", () => withServer(async (call, store) => {
  const path = "/api/v1/namespaces/default/configmaps", as = (kind: string) => `application/json;as=${kind};v=v1;g=meta.k8s.io`;
  const watches = await Promise.all([
    call("GET", path + "?watch=true"), call("GET", path + "?watch=true"), call("GET", "/api/v1/configmaps?watch=true&fieldSelector=metadata.namespace%3Ddefault"),
    call("GET", path + "?watch=true&labelSelector=on%3Dyes"),
    call("GET", path + "?watch=true", undefined, { accept: as("PartialObjectMetadata") }),
    call("GET", path + "?watch=true", undefined, { accept: as("Table") }),
    call("GET", path + "?watch=true", undefined, { accept: "application/vnd.kubernetes.protobuf;stream=watch" }),
  ]);
  assert.equal(store.shared, watches.length);
  const map = (labels: Record<string, string>, data: Record<string, string>) =>
    ({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "map", labels }, data });
  await call("POST", path, map({ on: "yes" }, { a: "1" }));
  await call("PUT", path + "/map", map({ on: "no" }, { a: "2" }));
  await call("DELETE", path + "/map");

  const full = await Promise.all(watches.slice(0, 3).map((watch) => events(watch, 3)));
  assert.deepEqual(full[0]!.map(({ type, object }) => [type, (object.data as Record<string, string>).a]),
    [["ADDED", "1"], ["MODIFIED", "2"], ["DELETED", "2"]]);
  assert.deepEqual(full[1], full[0]);
  assert.deepEqual(full[2], full[0]);

  const selected = await events(watches[3]!, 2);
  assert.deepEqual(selected.map(({ type, object }) => [type, (object.data as Record<string, string>).a]), [["ADDED", "1"], ["DELETED", "1"]]);
  assert.equal(selected[1]!.object.metadata.resourceVersion, full[0]![1]!.object.metadata.resourceVersion);

  const metadata = await events(watches[4]!, 3);
  assert.deepEqual(metadata.map(({ object }) => [object.kind, object.data, object.metadata.name]),
    Array.from({ length: 3 }, () => ["PartialObjectMetadata", undefined, "map"]));
  const tables = await events(watches[5]!, 3);
  assert.deepEqual(tables.map(({ object }) => [object.kind, (object.rows as unknown[]).length]), Array.from({ length: 3 }, () => ["Table", 1]));
  assert.ok((tables[0]!.object.columnDefinitions as unknown[]).length > 0);
  const frame = Buffer.from((await watches[6]!.body!.getReader().read()).value!);
  assert.equal(frame.readUInt32BE(0) > 0 && frame.includes("ADDED") && frame.includes("map"), true);
}));

test("converted versions and custom resources are encoded without changing the shared change", () => withServer(async (call) => {
  const definition = { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" }, spec: {
    group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
    versions: ["v1", "v2"].map((name) => ({ name, served: true, storage: name === "v1", schema: { openAPIV3Schema: { type: "object",
      properties: { spec: { type: "object", properties: { size: { type: "integer", default: 3 } } } } } } })) } };
  assert.equal((await call("POST", "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", definition)).status, 201);
  const scaler = "/apis/autoscaling/v1/namespaces/default/horizontalpodautoscalers", widgets = "/apis/example.com/v1/namespaces/default/widgets";
  for (let attempt = 0; attempt < 100 && (await call("GET", widgets)).status !== 200; attempt++) await new Promise((resolve) => setTimeout(resolve, 20));
  const paths = [scaler, scaler.replace("v1", "v2"), scaler, widgets, widgets.replace("/v1/", "/v2/"), widgets];
  const watches = await Promise.all(paths.map((path) => call("GET", path + "?watch=true")));
  assert.equal((await call("POST", scaler, { apiVersion: "autoscaling/v1", kind: "HorizontalPodAutoscaler", metadata: { name: "web" }, spec: {
    maxReplicas: 5, targetCPUUtilizationPercentage: 60, scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "web" } } })).status, 201);
  assert.equal((await call("POST", widgets, { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "one" }, spec: {} })).status, 201);
  const received = await Promise.all(watches.map(async (watch) => (await events(watch, 1))[0]!.object));
  assert.deepEqual(received.map((object) => object.apiVersion),
    ["autoscaling/v1", "autoscaling/v2", "autoscaling/v1", "example.com/v1", "example.com/v2", "example.com/v1"]);
  assert.equal(received[0]!.spec?.targetCPUUtilizationPercentage, 60);
  assert.ok(Array.isArray(received[1]!.spec?.metrics));
  assert.deepEqual([received[2], received[5]], [received[0], received[3]]);
  assert.deepEqual(received.slice(3).map((object) => object.spec), Array.from({ length: 3 }, () => ({ size: 3 })));
}));

test("a change is encoded once per format, again after a failure, and forgotten when newer ones need the room", async () => {
  const encodings = new WatchEventEncodings(100), calls: string[] = [];
  const objects = ["a", "b", "c"].map((name): KubernetesObject => ({ apiVersion: "v1", kind: "ConfigMap", metadata: { name } }));
  const encode = (index: number, format: string, bytes = 40) => encodings.get(objects[index]!, configMaps, format, async () => {
    calls.push(objects[index]!.metadata.name + format);
    if (bytes < 0) throw new Error("conversion failed");
    return Buffer.alloc(bytes);
  });
  await Promise.all([encode(0, "json"), encode(0, "json"), encode(0, "protobuf")]);
  assert.deepEqual(calls, ["ajson", "aprotobuf"]);
  await assert.rejects(encode(1, "json", -1), /conversion failed/);
  const remembered = (encodings as unknown as { encodings: Map<KubernetesObject, unknown> }).encodings;
  assert.equal(remembered.has(objects[1]!), false, "an object without any encoding takes no room");
  await encode(1, "json");
  assert.deepEqual(calls.splice(0), ["ajson", "aprotobuf", "bjson", "bjson"]);
  await encode(2, "json");
  await Promise.all([encode(0, "json"), encode(2, "json")]);
  assert.deepEqual(calls, ["cjson", "ajson"]);
});
