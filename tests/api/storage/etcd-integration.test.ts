import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { AesGcmStorageTransformer } from "../../../src/storage/storage-encryption.js";
import { StorageVersionMigrationController } from "../../../src/cluster/storage-version-migration-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { openStoreListSnapshot } from "../../../src/storage/list-snapshot.js";

const endpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;
const resource = new ResourceRegistry().getByPlural("configmaps")!;

function configMap(name: string, namespace = "default"): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace }, data: { value: name } };
}

test("etcd watch receives changes created after subscribing", { skip: endpoint === undefined, timeout: 15_000 }, async () => {
  const prefix = "/kubernetes-typescript-integration/" + randomUUID();
  const options = { endpoints: [endpoint!], prefix, compactionIntervalMs: 0 };
  const reader = new EtcdV3ObjectStore(options);
  const writer = new EtcdV3ObjectStore(options);
  const watch = await reader.watch({ resource, namespace: "default", includeInitialState: false });
  try {
    const created = await writer.create(resource, configMap("after-watch"));
    const event = await watch.events[Symbol.asyncIterator]().next();
    assert.equal(event.value?.type, "ADDED");
    assert.equal(event.value?.object.metadata.name, "after-watch");
    assert.equal(event.value?.revision, created.metadata.resourceVersion);
  } finally {
    watch.close();
    if (await writer.get(resource, "default", "after-watch")) await writer.delete(resource, "default", "after-watch");
    await Promise.all([reader.close(), writer.close()]);
  }
});

test("API watches deliver new ConfigMaps from etcd", { skip: endpoint === undefined, timeout: 20_000 }, async () => {
  const prefix = "/kubernetes-typescript-integration/" + randomUUID();
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint!], prefix, compactionIntervalMs: 0 });
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  const abort = new AbortController();
  const timeout = setTimeout(() => abort.abort(), 12_000);
  try {
    await server.listen();
    const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
    const url = "http://127.0.0.1:" + port + "/api/v1/namespaces/default/configmaps";
    const headers = { authorization: "Bearer test-token", "content-type": "application/json" };
    const response = await fetch(url + "?watch=1", { headers, signal: abort.signal });
    assert.equal(response.status, 200);
    const created = await fetch(url, { method: "POST", headers, body: JSON.stringify(configMap("after-watch")) });
    assert.equal(created.status, 201);
    const reader = response.body!.getReader();
    const decoder = new TextDecoder();
    let pending = "";
    while (!pending.includes("\n")) {
      const chunk = await reader.read();
      assert.equal(chunk.done, false);
      pending += decoder.decode(chunk.value, { stream: true });
    }
    const event = JSON.parse(pending.slice(0, pending.indexOf("\n"))) as { type: string; object: KubernetesObject };
    assert.equal(event.type, "ADDED");
    assert.equal(event.object.metadata.name, "after-watch");
  } finally {
    clearTimeout(timeout);
    abort.abort();
    await server.close();
    if (await store.get(resource, "default", "after-watch")) await store.delete(resource, "default", "after-watch");
    await store.close();
  }
});

test("etcd streamed pages retain their revision across writes", { skip: endpoint === undefined, timeout: 30_000 }, async () => {
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint!], prefix: "/kubernetes-typescript-integration/" + randomUUID(), compactionIntervalMs: 0 });
  try {
    await store.initialize();
    const [a, b, c] = await store.transact(["a", "b", "c"].map((name) => ({ type: "create" as const, resource, object: configMap(name) })));
    assert.ok(a && b && c);
    const snapshot = await openStoreListSnapshot(store, resource, "default", { limit: 1 });
    const pages = snapshot.pages[Symbol.asyncIterator]();
    const first = await pages.next();
    assert.equal(first.value?.[0]?.metadata.name, "a");
    await store.update(resource, { ...b, data: { value: "changed" } }, b.metadata.resourceVersion);
    await store.delete(resource, "default", "c", c.metadata.resourceVersion);
    await store.create(resource, configMap("d"));
    const remaining: KubernetesObject[] = [];
    for await (const page of { [Symbol.asyncIterator]: () => pages }) remaining.push(...page);
    assert.deepEqual(remaining.map((item) => [item.metadata.name, item.data?.value]), [["b", "b"], ["c", "c"]]);
  } finally {
    for (const object of (await store.list(resource)).items) await store.delete(resource, object.metadata.namespace, object.metadata.name!);
    await store.close();
  }
});

test("etcd-backed scheduler wakes a failed Pod after a remote node update", { skip: endpoint === undefined, timeout: 30_000 }, async () => {
  const prefix = "/kubernetes-typescript-integration/" + randomUUID();
  const options = { endpoints: [endpoint!], prefix };
  const schedulerStore = new EtcdV3ObjectStore(options);
  const writer = new EtcdV3ObjectStore(options);
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  const nodes = registry.getByPlural("nodes")!;
  const stop = new AbortController();
  const errors: unknown[] = [];
  await schedulerStore.initialize();
  await writer.initialize();
  const running = new DefaultScheduler(schedulerStore, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  const waitFor = async (check: () => Promise<boolean>): Promise<void> => {
    const deadline = Date.now() + 15_000;
    while (!await check()) {
      if (Date.now() > deadline) assert.fail("scheduler did not reach the expected state");
      await new Promise<void>((resolve) => setTimeout(resolve, 25));
    }
  };
  try {
    await writer.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "p", namespace: "default" },
      spec: { containers: [{ name: "app", image: "example" }] } });
    await waitFor(async () => (await writer.get(pods, "default", "p"))?.status?.conditions !== undefined);
    await writer.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "n" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await waitFor(async () => (await writer.get(pods, "default", "p"))?.spec?.nodeName === "n");
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await running;
    for (const [resource, namespace, name] of [[pods, "default", "p"], [nodes, undefined, "n"]] as const) {
      if (await writer.get(resource, namespace, name)) await writer.delete(resource, namespace, name);
    }
    await Promise.all([schedulerStore.close(), writer.close()]);
  }
});

test("etcd transactions, watch replay and concurrent revisions", { skip: endpoint === undefined, timeout: 30_000 }, async () => {
  const prefix = "/kubernetes-typescript-integration/" + randomUUID();
  const options = { endpoints: [endpoint!], prefix };
  const first = new EtcdV3ObjectStore(options), second = new EtcdV3ObjectStore(options);
  await first.initialize();
  await second.initialize();
  try {
    const [a, b] = await first.transact([
      { type: "create", resource, object: { ...configMap("a"), metadata: { name: "a", namespace: "default", uid: "uid-a" } } },
      { type: "create", resource, object: configMap("b", "other") },
    ]);
    assert.ok(a && b);
    assert.equal(a.metadata.resourceVersion, b.metadata.resourceVersion);
    const projected = await second.get(resource, "default", "a", { projection: { metadataFields: ["uid", "resourceVersion"] } });
    assert.deepEqual(projected, { apiVersion: "v1", kind: "ConfigMap", metadata: {
      uid: a.metadata.uid, resourceVersion: a.metadata.resourceVersion,
    } });
    projected!.metadata.uid = "changed";
    assert.deepEqual(await first.get(resource, "default", "a"), a);
    assert.equal((await second.list(resource, "default")).items.length, 1);
    assert.equal((await second.list(resource)).items.length, 2);
    const revision = a.metadata.resourceVersion!;
    const changed = { ...a, data: { value: "updated" } };
    const results = await Promise.allSettled([
      first.update(resource, changed, revision), second.update(resource, changed, revision),
    ]);
    assert.equal(results.filter((result) => result.status === "fulfilled").length, 1);
    const rejected = results.find((result) => result.status === "rejected");
    assert.ok(rejected?.status === "rejected" && rejected.reason instanceof ApiError && rejected.reason.reason === "Conflict");
    const watch = await second.watch({ resource, namespace: "default", resourceVersion: revision, includeInitialState: false });
    try {
      const event = await watch.events[Symbol.asyncIterator]().next();
      assert.equal(event.value?.type, "MODIFIED");
      assert.equal(event.value?.object.data?.value, "updated");
      const deleted = await first.delete(resource, "default", "a");
      const deletion = await watch.events[Symbol.asyncIterator]().next();
      assert.equal(deletion.value?.type, "DELETED");
      assert.equal(deletion.value?.revision, deleted.metadata.resourceVersion);
    } finally { watch.close(); }
  } finally {
    for (const object of (await first.list(resource)).items) {
      await first.delete(resource, object.metadata.namespace, object.metadata.name!);
    }
    await first.close();
    await second.close();
  }
});

test("etcd encryption rotation migrates persisted values", { skip: endpoint === undefined, timeout: 30_000 }, async () => {
  const prefix = "/kubernetes-typescript-integration/" + randomUUID();
  const oldKey = { id: "old", key: randomBytes(32) }, newKey = { id: "new", key: randomBytes(32) };
  const options = { endpoints: [endpoint!], prefix };
  const original = new EtcdV3ObjectStore({ ...options, transformer: new AesGcmStorageTransformer([oldKey]) });
  const rotated = new EtcdV3ObjectStore({ ...options, transformer: new AesGcmStorageTransformer([newKey, oldKey]) });
  const current = new EtcdV3ObjectStore({ ...options, transformer: new AesGcmStorageTransformer([newKey]) });
  try {
    await original.initialize();
    await original.create(resource, configMap("encrypted"));
    await rotated.initialize();
    await current.initialize();
    assert.equal((await current.get(resource, "default", "encrypted"))?.data?.value, "encrypted");
    const updated = await current.update(resource, {
      ...(await current.get(resource, "default", "encrypted"))!, data: { value: "rotated" },
    });
    assert.equal(updated.data?.value, "rotated");
  } finally {
    for (const object of (await current.list(resource)).items) await current.delete(resource, object.metadata.namespace, object.metadata.name!);
    await Promise.all([original.close(), rotated.close(), current.close()]);
  }
});

test("etcd-backed CRD storage migration works across API replicas", { skip: endpoint === undefined, timeout: 30_000 }, async () => {
  const prefix = "/kubernetes-typescript-integration/" + randomUUID();
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint!], prefix });
  const first = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  const second = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  const abort = new AbortController();
  let controller: Promise<void> | undefined;
  const port = (server: KubeApiServer): number =>
    (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const request = async (server: KubeApiServer, method: string, path: string, body?: unknown) => {
    const response = await fetch("http://127.0.0.1:" + port(server) + path, {
      method, headers: { authorization: "Bearer admin-token", "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    return { status: response.status, body: await response.json() as KubernetesObject };
  };
  try {
    await first.listen();
    await second.listen();
    const registry = (first as unknown as { registry: ResourceRegistry }).registry;
    controller = new StorageVersionMigrationController(first.controllerStore, registry,
      (resource, object) => first.rewriteObjectForStorageMigration(resource, object),
      (resource, options) => first.storageMigrationPage(resource, options)).run(abort.signal);
    const schema = { openAPIV3Schema: { type: "object", properties: { spec: { type: "object", properties: { value: { type: "string" } } } } } };
    const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
    const created = await request(first, "POST", crds, {
      apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
      spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
        versions: [{ name: "v1beta1", served: true, storage: true, schema }] },
    });
    assert.equal(created.status, 201, JSON.stringify(created.body));
    const oldPath = "/apis/example.com/v1beta1/namespaces/default/widgets";
    assert.equal((await request(first, "POST", oldPath, {
      apiVersion: "example.com/v1beta1", kind: "Widget", metadata: { name: "one", namespace: "default" }, spec: { value: "kept" },
    })).status, 201);
    assert.equal((await request(first, "PATCH", crds + "/widgets.example.com", { spec: { versions: [
      { name: "v1beta1", served: false, storage: false, schema }, { name: "v1", served: true, storage: true, schema },
    ] } })).status, 200);
    const migrations = "/apis/storagemigration.k8s.io/v1/storageversionmigrations";
    assert.equal((await request(first, "POST", migrations, {
      apiVersion: "storagemigration.k8s.io/v1", kind: "StorageVersionMigration", metadata: { name: "widgets" },
      spec: { resource: { group: "example.com", resource: "widgets" } },
    })).status, 201);
    const deadline = Date.now() + 15_000;
    for (;;) {
      const migration = await request(second, "GET", migrations + "/widgets");
      const conditions = migration.body.status?.conditions;
      if (Array.isArray(conditions)) {
        assert.ok(!conditions.some((condition: { type?: string; status?: string }) => condition.type === "Failed" && condition.status === "True"),
          JSON.stringify(conditions));
        if (conditions.some((condition: { type?: string; status?: string }) => condition.type === "Succeeded" && condition.status === "True")) break;
      }
      if (Date.now() > deadline) assert.fail("persistent migration timed out");
      await new Promise((resolve) => setTimeout(resolve, 30));
    }
    const resource = registry.getByPlural("widgets", "example.com", "v1")!;
    assert.equal((await store.get(resource, "default", "one"))?.apiVersion, "example.com/v1");
    const read = await request(second, "GET", "/apis/example.com/v1/namespaces/default/widgets/one");
    assert.equal(read.status, 200);
    assert.equal(read.body.spec?.value, "kept");
  } finally {
    abort.abort();
    await controller;
    await Promise.all([first.close(), second.close()]);
    await Promise.all([first.store.close?.(), second.store.close?.()]);
    await store.close();
    const key = Buffer.from(prefix + "/").toString("base64");
    const rangeEnd = Buffer.from(prefix + "0").toString("base64");
    const cleanup = await fetch(endpoint! + "/v3/kv/deleterange", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ key, range_end: rangeEnd }),
    });
    assert.ok(cleanup.ok, "failed to remove isolated test keys");
  }
});
