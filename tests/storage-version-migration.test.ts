import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { StorageVersionMigrationController } from "../src/cluster/storage-version-migration-controller.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

function port(server: KubeApiServer): number {
  return (server as unknown as { server: { address(): { port: number } } }).server.address().port;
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
  return { status: response.status, body: await response.json() as KubernetesObject };
}

function condition(object: KubernetesObject, type: string): boolean {
  return Array.isArray(object.status?.conditions) &&
    object.status.conditions.some((entry: { type?: string; status?: string }) => entry.type === type && entry.status === "True");
}

test("storage migrations rewrite custom resources and retire stored versions", { timeout: 30_000 }, async () => {
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ runtimeConfig: "storagemigration.k8s.io/v1beta1=true", host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await server.listen();
  const registry = (server as unknown as { registry: ResourceRegistry }).registry;
  const abort = new AbortController();
  const running = new StorageVersionMigrationController(server.controllerStore, registry,
    (resource, object) => server.rewriteObjectForStorageMigration(resource, object),
    (resource, options) => server.storageMigrationPage(resource, options)).run(abort.signal);
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  const crd = crds + "/widgets.example.com";
  const migrations = "/apis/storagemigration.k8s.io/v1/storageversionmigrations";
  const schema = { openAPIV3Schema: { type: "object", properties: { spec: {
    type: "object", properties: { value: { type: "string" } },
  } } } };
  try {
    const definition = await request(server, "POST", crds, {
      apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: "widgets.example.com" },
      spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
        versions: [{ name: "v1beta1", served: true, storage: true, schema }] },
    });
    assert.equal(definition.status, 201, JSON.stringify(definition.body));
    const oldPath = "/apis/example.com/v1beta1/namespaces/default/widgets";
    for (const name of ["one", "two"]) {
      const created = await request(server, "POST", oldPath, {
        apiVersion: "example.com/v1beta1", kind: "Widget", metadata: { name, namespace: "default" }, spec: { value: name },
      });
      assert.equal(created.status, 201);
    }
    const changed = await request(server, "PATCH", crd, { spec: { versions: [
      { name: "v1beta1", served: false, storage: false, schema },
      { name: "v1", served: true, storage: true, schema },
    ] } });
    assert.equal(changed.status, 200);
    assert.deepEqual(changed.body.status?.storedVersions, ["v1beta1", "v1"]);
    const migration = {
      apiVersion: "storagemigration.k8s.io/v1", kind: "StorageVersionMigration",
      metadata: { name: "widgets-migration" }, spec: { resource: { group: "example.com", resource: "widgets" } },
    };
    const invalid = await request(server, "POST", migrations, { ...migration, metadata: { name: "bad" }, spec: { resource: { resource: "Bad" } } });
    assert.equal(invalid.status, 422);
    assert.equal((await request(server, "POST", migrations, migration)).status, 201);
    assert.equal((await request(server, "PATCH", migrations + "/widgets-migration", {
      spec: { resource: { resource: "secrets" } },
    })).status, 422);
    const deadline = Date.now() + 10_000;
    for (;;) {
      const current = await request(server, "GET", migrations + "/widgets-migration");
      if (condition(current.body, "Failed")) assert.fail(JSON.stringify(current.body.status));
      const definition = await request(server, "GET", crd);
      if (condition(current.body, "Succeeded") && Array.isArray(definition.body.status?.storedVersions) &&
        definition.body.status.storedVersions.length === 1) break;
      if (Date.now() > deadline) assert.fail("migration did not finish: " + JSON.stringify(current.body.status));
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    const resource = registry.getByPlural("widgets", "example.com", "v1")!;
    for (const name of ["one", "two"]) {
      const stored = await store.get(resource, "default", name);
      assert.equal(stored?.apiVersion, "example.com/v1");
      assert.equal(stored?.spec?.value, name);
    }
    const removed = await request(server, "PATCH", crd, { spec: { versions: [{ name: "v1", served: true, storage: true, schema }] } });
    assert.equal(removed.status, 200, JSON.stringify(removed.body));
  } finally {
    abort.abort();
    await running;
    await server.close();
  }
});

test("migrations for one resource run in order and report permanent failures", { timeout: 15_000 }, async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const migrations = registry.getByPlural("storageversionmigrations", "storagemigration.k8s.io", "v1")!;
  const maps = registry.getByPlural("configmaps")!;
  await store.create(maps, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default" } });
  for (const name of ["first", "second"]) {
    await store.create(migrations, {
      apiVersion: migrations.apiVersion, kind: migrations.kind,
      metadata: { name, creationTimestamp: "2026-01-01T00:00:00Z" },
      spec: { resource: { group: "", resource: "configmaps" } },
    });
  }
  let release: (() => void) | undefined;
  let entered = false;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  let calls = 0;
  const abort = new AbortController();
  const running = new StorageVersionMigrationController(store, registry, async (resource, object) => {
    calls += 1;
    if (calls === 1) {
      entered = true;
      await gate;
      await store.update(resource, object, object.metadata.resourceVersion);
    } else {
      throw new ApiError("Invalid", "admission rejected the update");
    }
  }, (resource) => store.list(resource)).run(abort.signal);
  const wait = async (check: () => Promise<boolean>): Promise<void> => {
    const deadline = Date.now() + 5_000;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail("migration did not reach the expected state");
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  };
  try {
    await wait(async () => entered);
    const waiting = await store.get(migrations, undefined, "second");
    assert.ok(waiting && !condition(waiting, "Running"));
    release?.();
    await wait(async () => {
      const first = await store.get(migrations, undefined, "first");
      const second = await store.get(migrations, undefined, "second");
      return first !== undefined && second !== undefined && condition(first, "Succeeded") && condition(second, "Failed");
    });
    await wait(async () => {
      const second = await store.get(migrations, undefined, "second");
      return second !== undefined && Array.isArray(second.status?.conditions) &&
        second.status.conditions.some((entry: { type?: string; status?: string }) => entry.type === "Running" && entry.status === "False");
    });
    assert.equal(calls, 2);
  } finally {
    release?.();
    abort.abort();
    await running;
  }
});

test("storage migration versions share objects and relocate legacy beta records", { timeout: 15_000 }, async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const beta = registry.getByPlural("storageversionmigrations", "storagemigration.k8s.io", "v1beta1")!;
  const legacy = { ...beta, storageVersion: "v1beta1" };
  await store.create(legacy, {
    apiVersion: beta.apiVersion, kind: beta.kind, metadata: { name: "legacy", uid: "legacy-uid" },
    spec: { resource: { group: "", resource: "configmaps" } },
  });
  const server = new KubeApiServer({ runtimeConfig: "storagemigration.k8s.io/v1beta1=true", host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await server.listen();
  const stablePath = "/apis/storagemigration.k8s.io/v1/storageversionmigrations";
  const betaPath = "/apis/storagemigration.k8s.io/v1beta1/storageversionmigrations";
  try {
    const stable = await request(server, "GET", stablePath + "/legacy");
    assert.equal(stable.status, 200);
    assert.equal(stable.body.apiVersion, "storagemigration.k8s.io/v1");
    assert.equal(stable.body.metadata.uid, "legacy-uid");
    assert.equal(await store.get(legacy, undefined, "legacy"), undefined);
    const created = await request(server, "POST", betaPath, {
      apiVersion: beta.apiVersion, kind: beta.kind, metadata: { name: "new" },
      spec: { resource: { group: "", resource: "secrets" } },
    });
    assert.equal(created.status, 201);
    assert.equal(created.body.apiVersion, beta.apiVersion);
    assert.equal((await request(server, "GET", stablePath + "/new")).body.apiVersion, "storagemigration.k8s.io/v1");
    assert.equal((await request(server, "PATCH", stablePath + "/new", {
      metadata: { labels: { updated: "true" } },
    })).status, 200);
    assert.equal((await request(server, "GET", betaPath + "/new")).body.metadata.labels?.updated, "true");
  } finally {
    await server.close();
    await server.store.close?.();
  }
});
