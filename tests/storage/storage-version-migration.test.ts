import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import { validateStorageVersionMigration } from "../../src/api/storage-version-migration.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { StorageVersionMigrationController } from "../../src/cluster/storage-version-migration-controller.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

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
  }, async (resource) => ({ ...(await store.list(resource)), more: false })).run(abort.signal);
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

test("API startup relocates stored custom resources from a non-storage version", { timeout: 15_000 }, async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const definitionResource = registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1")!;
  const definition: KubernetesObject = {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [
        { name: "v1beta1", served: true, storage: false,
          schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } },
        { name: "v1", served: true, storage: true,
          schema: { openAPIV3Schema: { type: "object", "x-kubernetes-preserve-unknown-fields": true } } },
      ],
    },
  };
  const [resource] = registry.registerCustomResourceDefinition(definition);
  assert.ok(resource);
  const legacy = { ...resource, customResourceDefinition: undefined, storageVersion: "v1beta1" };
  await store.create(definitionResource, definition);
  await store.create(legacy, {
    apiVersion: "example.com/v1beta1", kind: "Widget",
    metadata: { name: "legacy", namespace: "default" }, spec: { value: "preserved" },
  });

  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  try {
    await server.listen();
    const current = await request(server, "GET", "/apis/example.com/v1/namespaces/default/widgets/legacy");
    assert.equal(current.status, 200, JSON.stringify(current.body));
    assert.equal(current.body.apiVersion, "example.com/v1");
    assert.equal(current.body.spec?.value, "preserved");
    assert.equal(await store.get(legacy, "default", "legacy"), undefined);
  } finally {
    await server.close();
    await store.close();
  }
});

test("storage migration controller rejects invalid checkpoints and completes verified pages", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const migrations = registry.getByPlural("storageversionmigrations", "storagemigration.k8s.io", "v1")!;
  const migration = async (name: string, resource: string, status?: Record<string, unknown>, creationTimestamp?: string) =>
    store.create(migrations, {
      apiVersion: migrations.apiVersion,
      kind: migrations.kind,
      metadata: { name, ...(creationTimestamp === undefined ? {} : { creationTimestamp }) },
      spec: { resource: { group: "", resource } },
      ...(status === undefined ? {} : { status }),
    });
  const run = async (
    object: KubernetesObject,
    listPage: (resource: ResourceDefinition, options: { limit: number; revision?: string; after?: { namespace: string; name: string } }) => Promise<{
      revision: string; items: KubernetesObject[]; more: boolean;
    }>,
    rewrite: (resource: ResourceDefinition, item: KubernetesObject) => Promise<void> = async () => {},
  ) => {
    const controller = new StorageVersionMigrationController(store, registry, rewrite, listPage) as unknown as {
      migrate(migration: { resource: ResourceDefinition; object: KubernetesObject }, signal: AbortSignal): Promise<void>;
    };
    await controller.migrate({ resource: migrations, object }, new AbortController().signal);
    return store.get(migrations, undefined, object.metadata.name!);
  };

  try {
    const oldMissing = await migration("missing-old", "unknown", undefined, new Date(Date.now() - 120_000).toISOString());
    const missingResult = await run(oldMissing, async () => ({ revision: "1", items: [], more: false }));
    assert.equal(condition(missingResult!, "Failed"), true);
    const recentMissing = await migration("missing-recent", "unknown", undefined, new Date().toISOString());
    assert.equal(condition((await run(recentMissing, async () => ({ revision: "1", items: [], more: false })))!, "Failed"), false);

    const invalidSnapshot = await migration("invalid-snapshot", "configmaps");
    const invalidSnapshotResult = await run(invalidSnapshot, async () => ({ revision: "not-a-revision", items: [], more: false }));
    assert.equal(condition(invalidSnapshotResult!, "Failed"), true);

    const invalidCheckpoint = await migration("invalid-checkpoint", "configmaps", { resourceVersion: "not-a-revision" });
    assert.equal(condition((await run(invalidCheckpoint, async () => ({ revision: "1", items: [], more: false })))!, "Failed"), true);

    const invalidIdentity = await migration("invalid-identity", "configmaps", { resourceVersion: "2" });
    const invalidItem: KubernetesObject = {
      apiVersion: "v1", kind: "ConfigMap", metadata: { namespace: "default", resourceVersion: "1" },
    };
    assert.equal(condition((await run(invalidIdentity, async () => ({ revision: "2", items: [invalidItem], more: false })))!, "Failed"), true);

    const verified = await migration("verified", "configmaps", { resourceVersion: "2" });
    const item: KubernetesObject = {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", namespace: "default", resourceVersion: "1" },
    };
    let rewrites = 0;
    const verifiedResult = await run(verified, async () => ({ revision: "2", items: [item], more: false }), async () => { rewrites += 1; });
    assert.equal(rewrites, 1);
    assert.equal(condition(verifiedResult!, "Succeeded"), true);

    const future = await migration("future", "configmaps", { resourceVersion: "2" });
    let futureRewrites = 0;
    await run(future, async () => ({ revision: "2", items: [{ ...item, metadata: { ...item.metadata, resourceVersion: "3" } }], more: false }),
      async () => { futureRewrites += 1; });
    assert.equal(futureRewrites, 0);
  } finally {
    await store.close();
  }
});

test("storage migration controller handles rewrite races and page boundaries", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const migrations = registry.getByPlural("storageversionmigrations", "storagemigration.k8s.io", "v1")!;
  const migration = await store.create(migrations, {
    apiVersion: migrations.apiVersion, kind: migrations.kind, metadata: { name: "race" },
    spec: { resource: { group: "", resource: "configmaps" } }, status: { resourceVersion: "2" },
  });
  const controller = new StorageVersionMigrationController(store, registry, async () => {
    throw new ApiError("NotFound", "object was already removed");
  }, async () => ({
    revision: "2",
    items: [{ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "missing", namespace: "default", resourceVersion: "1" } }],
    more: false,
  })) as unknown as {
    migrate(migration: { resource: ResourceDefinition; object: KubernetesObject }, signal: AbortSignal): Promise<void>;
  };
  try {
    await controller.migrate({ resource: migrations, object: migration }, new AbortController().signal);
    assert.equal(condition((await store.get(migrations, undefined, "race"))!, "Succeeded"), true);
  } finally {
    await store.close();
  }

  const emptyMoreStore = new MemoryObjectStore();
  const emptyMoreMigration = await emptyMoreStore.create(migrations, {
    apiVersion: migrations.apiVersion, kind: migrations.kind, metadata: { name: "empty-more" },
    spec: { resource: { group: "", resource: "configmaps" } }, status: { resourceVersion: "2" },
  });
  const emptyMoreController = new StorageVersionMigrationController(emptyMoreStore, registry, async () => {}, async () => ({
    revision: "2", items: [], more: true,
  })) as unknown as {
    migrate(migration: { resource: ResourceDefinition; object: KubernetesObject }, signal: AbortSignal): Promise<void>;
  };
  try {
    await assert.rejects(emptyMoreController.migrate({ resource: migrations, object: emptyMoreMigration }, new AbortController().signal),
      /storage returned an empty migration page with more results/);
  } finally {
    await emptyMoreStore.close();
  }
});

test("storage migration reports stale CRD generations and unsupported resource verbs", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const migrations = registry.getByPlural("storageversionmigrations", "storagemigration.k8s.io", "v1")!;
  const crds = registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1")!;
  await store.create(crds, {
    apiVersion: crds.apiVersion,
    kind: crds.kind,
    metadata: { name: "widgets.example.com", generation: 2 },
    spec: { group: "example.com", names: { plural: "widgets", kind: "Widget" }, versions: [{ name: "v1", storage: true }] },
    status: { conditions: [{ type: "StorageMigrating", status: "True", observedGeneration: 1 }] },
  });
  const migration = await store.create(migrations, {
    apiVersion: migrations.apiVersion,
    kind: migrations.kind,
    metadata: { name: "stale-generation", generation: 1 },
    spec: { resource: { group: "example.com", resource: "widgets" } },
    status: { conditions: [{ type: "Succeeded", status: "True" }] },
  });
  const finishController = new StorageVersionMigrationController(store, registry, async () => {}, async () => ({
    revision: "1", items: [], more: false,
  })) as unknown as {
    finish(migration: { resource: ResourceDefinition; object: KubernetesObject }): Promise<void>;
  };
  await finishController.finish({ resource: migrations, object: migration });
  const currentDefinition = (await store.get(crds, undefined, "widgets.example.com"))!;
  assert.equal((currentDefinition.status?.conditions as Array<Record<string, unknown>>)
    .find((entry) => entry.type === "StorageMigrating")?.message,
  "The migration has succeeded but the stored versions have not been updated due to a generation mismatch");
  assert.deepEqual(currentDefinition.status?.storedVersions, undefined);
  await store.close();

  const verbsStore = new MemoryObjectStore();
  const verbsMigration = await verbsStore.create(migrations, {
    apiVersion: migrations.apiVersion,
    kind: migrations.kind,
    metadata: { name: "unsupported" },
    spec: { resource: { group: "example.com", resource: "widgets" } },
  });
  const configmaps = registry.getByPlural("configmaps")!;
  const limitedResource = { ...configmaps, group: "example.com", plural: "widgets", kind: "Widget", verbs: ["get", "list"] };
  const limitedRegistry = {
    versionsForGroup: () => ["v1"],
    getByPlural: (plural: string) => plural === "widgets" ? limitedResource : undefined,
  } as unknown as ResourceRegistry;
  const limitedController = new StorageVersionMigrationController(verbsStore, limitedRegistry, async () => {}, async () => ({
    revision: "1", items: [], more: false,
  })) as unknown as {
    migrate(migration: { resource: ResourceDefinition; object: KubernetesObject }, signal: AbortSignal): Promise<void>;
  };
  try {
    await limitedController.migrate({ resource: migrations, object: verbsMigration }, new AbortController().signal);
    assert.equal(condition((await verbsStore.get(migrations, undefined, "unsupported"))!, "Failed"), true);
  } finally {
    await verbsStore.close();
  }
});

test("storage migration validation handles malformed resource and condition shapes", () => {
  const base = {
    apiVersion: "storagemigration.k8s.io/v1beta1", kind: "StorageVersionMigration", metadata: { name: "migration" },
  };
  assert.throws(() => validateStorageVersionMigration({ ...base, spec: { resource: null } }), /spec\.resource\.resource/);
  assert.doesNotThrow(() => validateStorageVersionMigration({ ...base, status: { conditions: {} } }, undefined, true));
});

test("storage migration validation covers populated resources and status invariants", () => {
  const base: KubernetesObject = {
    apiVersion: "storagemigration.k8s.io/v1beta1", kind: "StorageVersionMigration", metadata: { name: "migration" },
  };
  const spec = { resource: { group: "apps.example", resource: "deployments" } };
  assert.doesNotThrow(() => validateStorageVersionMigration({ ...base, spec }));
  assert.throws(() => validateStorageVersionMigration({ ...base, spec: { resource: { group: "apps..example", resource: "deployments" } } }), ApiError);
  assert.throws(() => validateStorageVersionMigration({ ...base, spec: { resource: { group: "apps.example", resource: "services" } },
    status: {} }, { ...base, spec }), ApiError);

  assert.throws(() => validateStorageVersionMigration({ ...base, status: { resourceVersion: 2 } }, undefined, true), ApiError);
  assert.throws(() => validateStorageVersionMigration({ ...base, status: { resourceVersion: "two" } }, undefined, true), ApiError);
  const previous: KubernetesObject = { ...base, status: { resourceVersion: "2", conditions: [{ type: "Succeeded", status: "True" }] } };
  assert.throws(() => validateStorageVersionMigration({ ...base, status: { resourceVersion: "3", conditions: [] } }, previous, true), ApiError);

  const malformedConditions = { ...base, status: { conditions: [
    null,
    {},
    { type: "Malformed", status: "Invalid", reason: "", message: 1, lastTransitionTime: "invalid", observedGeneration: -1 },
    { type: "Malformed", status: "Unknown", reason: "duplicate", message: "duplicate", lastTransitionTime: "2026-01-01T00:00:00Z" },
  ] } };
  assert.throws(() => validateStorageVersionMigration(malformedConditions, undefined, true), ApiError);

  const validCondition = (type: string) => ({
    type, status: "True", reason: "Complete", message: "done", lastTransitionTime: "2026-01-01T00:00:00Z",
  });
  assert.throws(() => validateStorageVersionMigration({ ...base, status: { conditions: [validCondition("Succeeded"), validCondition("Failed")] } }, undefined, true), ApiError);
  const terminalPrevious: KubernetesObject = { ...base, status: { conditions: [validCondition("Succeeded"), validCondition("Failed")] } };
  assert.throws(() => validateStorageVersionMigration({ ...base, status: { conditions: [validCondition("Failed")] } }, terminalPrevious, true), ApiError);
});
