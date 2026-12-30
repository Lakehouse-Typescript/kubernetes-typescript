import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { NamespaceController } from "../../src/cluster/namespace-controller.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { ObjectStore, StoreTransactionOperation } from "../../src/storage/object-store.js";

const registry = new ResourceRegistry(), configMaps = registry.getByPlural("configmaps")!, namespaces = registry.getByPlural("namespaces")!;
type Call = (method: string, path: string, body?: unknown, type?: string) => Promise<{ status: number; body: KubernetesObject & Record<string, unknown> }>;

async function withServer(store: ObjectStore, run: (call: Call) => Promise<void>): Promise<void> {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "test-token", shutdownGracePeriodMs: 0 });
  await server.listen();
  const { port } = (server as unknown as { server: { address(): { port: number } } }).server.address();
  try {
    await run(async (method, path, body, type = "application/json") => {
      const response = await fetch(`http://127.0.0.1:${port}${path}`, { method, headers: { authorization: "Bearer test-token", "content-type": type },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      return { status: response.status, body: await response.json() as KubernetesObject & Record<string, unknown> };
    });
  } finally {
    await server.close();
    await store.close?.();
  }
}

/** Refuses large ConfigMaps like etcd does. */
class SmallStore extends MemoryObjectStore {
  limit = Infinity;

  private check(resource: ResourceDefinition, object: KubernetesObject): void {
    if (resource.plural === "configmaps" && JSON.stringify(object).length > this.limit) {
      throw new ApiError("RequestEntityTooLarge", "etcdserver: request is too large");
    }
  }

  override async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    for (const operation of operations) if ("object" in operation) this.check(operation.resource, operation.object);
    return super.transact(operations);
  }

  override async create(...values: Parameters<MemoryObjectStore["create"]>): Promise<KubernetesObject> {
    this.check(values[0], values[1]);
    return super.create(...values);
  }

  override async update(...values: Parameters<MemoryObjectStore["update"]>): Promise<KubernetesObject> {
    this.check(values[0], values[1]);
    return super.update(...values);
  }
}

test("an object that is only too large with its field ownership is stored without it", async () => {
  const store = new SmallStore(), path = "/api/v1/namespaces/default/configmaps";
  const data = Object.fromEntries(Array.from({ length: 100 }, (_, index) => ["key-" + index, "v"]));
  const map = (name: string) => ({ apiVersion: "v1", kind: "ConfigMap", metadata: { name }, data });
  await withServer(store, async (call) => {
    const owned = await call("POST", path, map("before"));
    assert.ok(owned.body.metadata.managedFields);
    const bare = JSON.stringify({ ...owned.body, metadata: { ...owned.body.metadata, managedFields: undefined } }).length;
    store.limit = bare + 300;

    const created = await call("POST", path, map("created"));
    assert.deepEqual([created.status, created.body.metadata.managedFields, created.body.data], [201, undefined, data]);
    const replaced = await call("PUT", path + "/before", { ...map("before"), data: { ...data, more: "1" } });
    assert.deepEqual([replaced.status, replaced.body.metadata.managedFields], [200, undefined]);
    const patched = await call("PATCH", path + "/created", { data: { more: "2" } }, "application/merge-patch+json");
    assert.deepEqual([patched.status, patched.body.metadata.managedFields, (patched.body.data as Record<string, string>).more], [200, undefined, "2"]);

    // Ownership is what server-side apply is about, so it fails instead.
    const applied = await call("PATCH", path + "/applied?fieldManager=test", map("applied"), "application/apply-patch+yaml");
    assert.deepEqual([applied.status, applied.body.reason], [413, "RequestEntityTooLarge"]);
    const large = await call("POST", path, { ...map("large"), data: { a: "x".repeat(bare + 300) } });
    assert.equal(large.status, 413);
  });
});

/** Its lists lag behind, as the cache of an API server does while another one writes. */
class LaggingStore extends MemoryObjectStore {
  override async list(...values: Parameters<MemoryObjectStore["list"]>): ReturnType<MemoryObjectStore["list"]> {
    const listed = await super.list(...values);
    return values[0].plural === "configmaps" ? { ...listed, items: [] } : listed;
  }
}

test("deleting a collection includes objects that the cache does not have yet", async () => {
  const store = new LaggingStore(), path = "/api/v1/namespaces/default/configmaps";
  await withServer(store, async (call) => {
    await call("POST", path, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "map" } });
    const deleted = await call("DELETE", path);
    assert.equal((deleted.body.items as unknown[]).length, 1);
    assert.equal(await store.get(configMaps, "default", "map"), undefined);
  });
});

test("a namespace is not finalized before content that the cache does not have yet is gone", async () => {
  const store = new LaggingStore(), stop = new AbortController();
  const names: string[] = [];
  let finalized: string[] | undefined, complete = (): void => undefined;
  const done = new Promise<void>((resolve) => { complete = resolve; });
  await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "old", deletionTimestamp: new Date(0).toISOString() },
    spec: { finalizers: ["kubernetes"] } });
  await store.create(configMaps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "map", namespace: "old" } });
  const controller = new NamespaceController(store, registry, async (resource, object) => {
    names.push(object.metadata.name!);
    await store.delete(resource, object.metadata.namespace, object.metadata.name!);
  }, async () => { finalized = [...names]; complete(); }, { deletionGracePeriodMs: 0 });
  const running = controller.run(stop.signal);
  try {
    await done;
    assert.deepEqual(finalized, ["map"]);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});
