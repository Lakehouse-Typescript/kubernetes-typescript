import assert from "node:assert/strict";
import { createServer } from "node:http";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { EtcdV3ObjectStore, type EtcdV3ObjectStoreOptions } from "../src/storage/etcd-v3-object-store.js";
import type { StorageValueTransformer } from "../src/storage/storage-encryption.js";
import { FakeEtcdGateway } from "./helpers/fake-etcd-gateway.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!;
const secrets = registry.getByPlural("secrets")!;
const events = registry.getByPlural("events")!;
const namespaces = registry.getByPlural("namespaces")!;
const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;

function configMap(name: string, namespace = "default", value = name): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace }, data: { value } };
}

function failureReason(reason: string): (error: unknown) => boolean {
  return (error: unknown) => error instanceof ApiError && error.reason === reason;
}

async function withFixture<T>(
  action: (gateway: FakeEtcdGateway, store: EtcdV3ObjectStore) => Promise<T>,
  options: Omit<EtcdV3ObjectStoreOptions, "endpoints"> = {},
): Promise<T> {
  const gateway = new FakeEtcdGateway();
  const endpoint = await gateway.listen();
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint], compactionIntervalMs: 0, ...options });
  try {
    return await action(gateway, store);
  } finally {
    await store.close();
    await gateway.close();
  }
}

async function unusedEndpoint(): Promise<string> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("temporary listener did not bind a TCP port");
  const endpoint = `http://127.0.0.1:${address.port}`;
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return endpoint;
}

function encode(value: string | Buffer): string {
  return Buffer.from(value).toString("base64");
}

test("etcd storage validates its endpoint list and storage prefix", () => {
  assert.throws(() => new EtcdV3ObjectStore({ endpoints: [] }), /at least one etcd endpoint/);
  assert.throws(() => new EtcdV3ObjectStore({ endpoints: [""] }), /at least one etcd endpoint/);
  assert.throws(() => new EtcdV3ObjectStore({ prefix: "/" }), /storage prefix must not be empty/);
});

test("etcd range operations provide sorted lists, snapshots, pages and size estimates", async () => {
  await withFixture(async (gateway, store) => {
    for (const name of ["charlie", "alpha", "bravo"]) await store.create(configMaps, configMap(name));
    const snapshotRevision = await store.currentRevision();

    const alpha = await store.get(configMaps, "default", "alpha", { minimumRevision: snapshotRevision });
    assert.ok(BigInt(alpha?.metadata.resourceVersion ?? "0") < BigInt(snapshotRevision));
    assert.equal(await store.get(configMaps, "default", "missing"), undefined);

    const listed = await store.list(configMaps, "default");
    assert.deepEqual(listed.items.map((item) => item.metadata.name), ["alpha", "bravo", "charlie"]);
    assert.equal((await store.listAtRevision(configMaps, "default", snapshotRevision)).items.length, 3);

    const first = await store.listPage(configMaps, "default", { revision: snapshotRevision, limit: 2 });
    assert.deepEqual(first.items.map((item) => item.metadata.name), ["alpha", "bravo"]);
    assert.equal(first.more, true);
    assert.equal(first.totalCount, 3);
    const second = await store.listPage(configMaps, "default", {
      revision: snapshotRevision,
      after: { namespace: "default", name: "bravo" },
      limit: 2,
    });
    assert.deepEqual(second.items.map((item) => item.metadata.name), ["charlie"]);
    assert.equal(second.more, false);
    assert.equal(await store.count(configMaps), 3);
    assert.ok(await store.estimatedAverageObjectSize(configMaps) > 0);
    assert.equal(await store.estimatedAverageObjectSize(secrets), 0);
    assert.ok(gateway.countRequests("/v3/kv/range") >= 8);

    await assert.rejects(store.get(configMaps, "default", "alpha", {
      minimumRevision: (BigInt(snapshotRevision) + 1n).toString(),
    }), (error: unknown) => error instanceof ApiError && /resource version/i.test(error.message));
    await assert.rejects(store.listAtRevision(configMaps, "default", "0"), failureReason("BadRequest"));
    await assert.rejects(store.listPage(configMaps, "default", { limit: 0 }), failureReason("BadRequest"));
    await assert.rejects(store.listPage(configMaps, "default", {
      after: { namespace: "other", name: "alpha" }, limit: 1,
    }), failureReason("BadRequest"));
    await assert.rejects(store.listPage(configMaps, "default", { revision: "0", limit: 1 }), failureReason("BadRequest"));
    await assert.rejects(store.listPage(configMaps, "default", {
      after: { namespace: "default", name: "../alpha" }, limit: 1,
    }), failureReason("BadRequest"));
    assert.equal(gateway.value("/kubernetes-typescript/registry/core/v1/configmaps/default/alpha")?.key.endsWith("/alpha"), true);

    await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name: "cluster-scope" } });
    await store.create(leases, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
      metadata: { name: "lease", namespace: "default" } });
    assert.ok(gateway.value("/kubernetes-typescript/registry/core/v1/namespaces/_cluster/cluster-scope"));
    assert.ok(gateway.value("/kubernetes-typescript/registry/coordination.k8s.io/v1/leases/default/lease"));
  });
});

test("etcd create, update and delete enforce resource versions and object identity", async () => {
  await withFixture(async (_gateway, store) => {
    await assert.rejects(store.create(configMaps, configMap("")), failureReason("Invalid"));
    await assert.rejects(store.update(configMaps, configMap("")), failureReason("Invalid"));
    await assert.rejects(store.update(configMaps, configMap("missing")), failureReason("NotFound"));

    const created = await store.create(configMaps, configMap("item", "default", "before"));
    assert.ok(created.metadata.resourceVersion);
    await assert.rejects(store.create(configMaps, configMap("item")), failureReason("AlreadyExists"));
    await assert.rejects(store.update(configMaps, configMap("item"), "invalid"), failureReason("Conflict"));

    const updated = await store.update(configMaps, { ...created, data: { value: "after" } }, created.metadata.resourceVersion);
    assert.notEqual(updated.metadata.resourceVersion, created.metadata.resourceVersion);
    assert.equal((await store.get(configMaps, "default", "item"))?.data?.value, "after");
    await assert.rejects(store.update(configMaps, created, created.metadata.resourceVersion), failureReason("Conflict"));
    const implicitlyUpdated = await store.update(configMaps, { ...updated, data: { value: "implicit" } });
    assert.notEqual(implicitlyUpdated.metadata.resourceVersion, updated.metadata.resourceVersion);
    await assert.rejects(store.delete(configMaps, "default", "item", "invalid"), failureReason("Conflict"));
    await assert.rejects(store.delete(configMaps, "default", "item", "0"), failureReason("Conflict"));

    const deleted = await store.delete(configMaps, "default", "item");
    assert.notEqual(deleted.metadata.resourceVersion, implicitlyUpdated.metadata.resourceVersion);
    assert.equal(await store.get(configMaps, "default", "item"), undefined);
    await assert.rejects(store.delete(configMaps, "default", "item"), failureReason("NotFound"));
  });
});

test("etcd transactions validate operations and commit successful batches at one revision", async () => {
  await withFixture(async (gateway, store) => {
    assert.deepEqual(await store.transact([]), []);
    const [first, second] = await store.transact([
      { type: "create", resource: configMaps, object: configMap("transaction-a") },
      { type: "create", resource: secrets, object: {
        apiVersion: "v1", kind: "Secret", metadata: { name: "transaction-b", namespace: "default" }, data: { value: "YQ==" },
      } },
    ]);
    assert.ok(first && second);
    assert.equal(first.metadata.resourceVersion, second.metadata.resourceVersion);

    await assert.rejects(store.transact([
      { type: "create", resource: configMaps, object: configMap("duplicate") },
      { type: "create", resource: configMaps, object: configMap("duplicate") },
    ]), failureReason("Invalid"));
    await assert.rejects(store.transact([
      { type: "create", resource: configMaps, object: configMap("") },
    ]), failureReason("Invalid"));
    await assert.rejects(store.transact([
      { type: "create", resource: configMaps, object: { ...configMap("no-namespace"), metadata: { name: "no-namespace" } } },
    ]), failureReason("Invalid"));
    await assert.rejects(store.transact([
      { type: "create", resource: configMaps, object: configMap("transaction-a") },
    ]), failureReason("AlreadyExists"));
    await assert.rejects(store.transact([
      { type: "update", resource: configMaps, object: configMap("transaction-a"), expectedResourceVersion: "0" },
    ]), failureReason("Conflict"));
    await assert.rejects(store.transact([
      { type: "create", resource: configMaps, object: configMap("not-created") },
      { type: "update", resource: configMaps, object: configMap("transaction-a"), expectedResourceVersion: "0" },
    ]), failureReason("Conflict"));
    await assert.rejects(store.transact([
      { type: "update", resource: configMaps, object: configMap("absent"), expectedResourceVersion: "1" },
    ]), failureReason("NotFound"));
    await assert.rejects(store.transact([
      { type: "delete", resource: configMaps, object: configMap("absent"), expectedResourceVersion: "1" },
    ]), failureReason("NotFound"));
    assert.equal(gateway.value("/kubernetes-typescript/registry/core/v1/configmaps/default/transaction-a")?.mod_revision,
      first.metadata.resourceVersion);

    gateway.failNextTransactionPrecondition();
    await assert.rejects(store.transact([
      { type: "update", resource: configMaps, object: configMap("transaction-a"),
        expectedResourceVersion: first.metadata.resourceVersion! },
    ]), (error: unknown) => error instanceof ApiError && /preconditions changed/.test(error.message));

    const deleted = await store.transact([
      { type: "delete", resource: secrets,
        object: { apiVersion: "v1", kind: "Secret", metadata: { name: "transaction-b", namespace: "default" } },
        expectedResourceVersion: second.metadata.resourceVersion! },
    ]);
    assert.equal(deleted.length, 1);
  });
});

test("etcd watches deliver initial state, changes and replay after a stream closes", async () => {
  await withFixture(async (gateway, store) => {
    const created = await store.create(configMaps, configMap("watched", "default", "initial"));
    const watch = await store.watch({ resource: configMaps, namespace: "default", includeInitialState: true });
    assert.equal(watch.resourceVersion, created.metadata.resourceVersion);
    assert.deepEqual(watch.initial.map((change) => change.object.metadata.name), ["watched"]);
    const iterator = watch.events[Symbol.asyncIterator]();
    try {
      await gateway.waitForWatchCount(1);
      const updated = await store.update(configMaps, { ...created, data: { value: "updated" } }, created.metadata.resourceVersion);
      const update = await iterator.next();
      assert.equal(update.value?.type, "MODIFIED");
      assert.equal(update.value?.object.metadata.resourceVersion, updated.metadata.resourceVersion);
      if (update.value?.type !== "BOOKMARK") assert.equal(update.value?.previous?.data?.value, "initial");

      const deleted = await store.delete(configMaps, "default", "watched", updated.metadata.resourceVersion);
      const deletion = await iterator.next();
      assert.equal(deletion.value?.type, "DELETED");
      assert.equal(deletion.value?.revision, deleted.metadata.resourceVersion);

      gateway.closeWatches();
      await gateway.waitForWatchCount(2);
      await store.create(configMaps, configMap("after-reconnect"));
      const replayed = await iterator.next();
      assert.equal(replayed.value?.type, "ADDED");
      assert.equal(replayed.value?.object.metadata.name, "after-reconnect");
    } finally {
      watch.close();
      watch.close();
    }

    const currentWatch = await store.watch({ resource: configMaps, namespace: "default", includeInitialState: false });
    assert.equal(currentWatch.resourceVersion, await store.currentRevision());
    currentWatch.close();

    const current = await store.currentRevision();
    await assert.rejects(store.watch({ resource: configMaps, namespace: "default", includeInitialState: false,
      resourceVersion: (BigInt(current) + 1n).toString() }), (error: unknown) => error instanceof ApiError);
  });
});

test("etcd watch retries a failed open and reports compacted history to its consumer", async () => {
  await withFixture(async (gateway, store) => {
    gateway.failNext("/v3/watch", 503, { message: "temporarily unavailable" });
    const watch = await store.watch({ resource: configMaps, namespace: "default", includeInitialState: false });
    try {
      await gateway.waitForWatchCount(1);
      gateway.compactWatches("10");
      await assert.rejects(watch.events[Symbol.asyncIterator]().next(), (error: unknown) =>
        error instanceof ApiError && error.reason === "Gone");
    } finally {
      watch.close();
    }
  });
});

test("event transactions obtain a new lease after etcd rejects an expired lease", async () => {
  await withFixture(async (gateway, store) => {
    gateway.failMissingEventLeaseOnce();
    const first = await store.create(events, {
      apiVersion: "v1", kind: "Event", metadata: { name: "one", namespace: "default" }, reason: "Created",
    });
    await store.create(events, {
      apiVersion: "v1", kind: "Event", metadata: { name: "two", namespace: "default" }, reason: "Updated",
    });
    assert.ok(first.metadata.resourceVersion);
    assert.equal(gateway.countRequests("/v3/lease/grant"), 2);
  }, { eventTtlSeconds: 120 });

  await withFixture(async (gateway, store) => {
    gateway.failMissingEventLeaseOnce(3);
    await assert.rejects(store.create(events, {
      apiVersion: "v1", kind: "Event", metadata: { name: "retries-exhausted", namespace: "default" },
    }), /requested lease not found/);
    assert.equal(gateway.countRequests("/v3/lease/grant"), 3);
  }, { eventTtlSeconds: 120 });

  await withFixture(async (gateway, store) => {
    gateway.failNext("/v3/lease/grant", 200, { ID: 0 });
    await assert.rejects(store.create(events, {
      apiVersion: "v1", kind: "Event", metadata: { name: "invalid-lease", namespace: "default" },
    }), failureReason("ServiceUnavailable"));
  }, { eventTtlSeconds: 120 });
});

test("etcd encryption initialization migrates legacy objects and closes its transformer", async () => {
  const calls: string[] = [];
  const transformer: StorageValueTransformer = {
    initialize() { calls.push("initialize"); },
    encode(plaintext) { calls.push("encode"); return Buffer.concat([Buffer.from("sealed:"), plaintext]); },
    decode(encoded) {
      calls.push("decode");
      return encoded.subarray(0, 7).equals(Buffer.from("sealed:")) ? encoded.subarray(7) : encoded;
    },
    requiresMigration(encoded) { return !encoded.subarray(0, 7).equals(Buffer.from("sealed:")); },
    close() { calls.push("close"); },
  };

  await withFixture(async (gateway, store) => {
    const key = "/kubernetes-typescript/registry/core/v1/configmaps/default/legacy";
    const sealedKey = "/kubernetes-typescript/registry/core/v1/configmaps/default/sealed";
    gateway.seed(key, encode(JSON.stringify(configMap("legacy"))));
    gateway.seed(sealedKey, encode(Buffer.concat([Buffer.from("sealed:"), Buffer.from(JSON.stringify(configMap("sealed")))])));
    await store.initialize();
    assert.equal((await store.get(configMaps, "default", "legacy"))?.metadata.name, "legacy");
    assert.equal((await store.get(configMaps, "default", "sealed"))?.metadata.name, "sealed");
    assert.ok(Buffer.from(gateway.value(key)?.value ?? "", "base64").toString("utf8").startsWith("sealed:"));
    const created = await store.create(configMaps, configMap("new", "default", "encrypted"));
    assert.equal((await store.get(configMaps, "default", "new"))?.data?.value, "encrypted");
    assert.ok(created.metadata.resourceVersion);
    assert.equal(calls.filter((call) => call === "encode").length, 2);
    assert.equal(gateway.countRequests("/v3/kv/txn"), 2);
  }, { transformer });

  assert.equal(calls.at(-1), "close");
});

test("etcd encryption initialization scans subsequent pages and skips current values", async () => {
  const transformer: StorageValueTransformer = {
    encode: (plaintext) => plaintext,
    decode: (encoded) => encoded,
    requiresMigration: () => false,
  };
  await withFixture(async (gateway, store) => {
    for (let index = 0; index < 257; index += 1) {
      const name = `migration-${String(index).padStart(3, "0")}`;
      const key = `/kubernetes-typescript/registry/core/v1/configmaps/default/${name}`;
      gateway.seed(key, encode(JSON.stringify(configMap(name))));
    }
    await store.initialize();
    assert.equal(gateway.countRequests("/v3/kv/range"), 2);
    assert.equal(gateway.countRequests("/v3/kv/txn"), 0);
  }, { transformer });
});

test("etcd encryption migration rejects incomplete rows and unreadable legacy values", async () => {
  const transformer: StorageValueTransformer = {
    encode: (plaintext) => plaintext,
    decode: () => Buffer.from("invalid-json"),
    requiresMigration: () => true,
  };
  await withFixture(async (gateway, store) => {
    gateway.failNext("/v3/kv/range", 200, {
      kvs: [{ key: encode("/kubernetes-typescript/registry/core/v1/configmaps/default/incomplete"), value: encode("{}") }],
    });
    await assert.rejects(store.initialize(), failureReason("ServiceUnavailable"));
  }, { transformer });

  await withFixture(async (gateway, store) => {
    gateway.seed("/kubernetes-typescript/registry/core/v1/configmaps/default/unreadable", encode("{}"));
    await assert.rejects(store.initialize(), (error: unknown) => error instanceof ApiError &&
      /unreadable Kubernetes object during encryption migration/.test(error.message));
  }, { transformer });
});

test("etcd response validation rejects missing and unreadable object values", async () => {
  await withFixture(async (gateway, store) => {
    const prefix = "/kubernetes-typescript/registry/core/v1/configmaps/default/";
    gateway.seed(prefix + "missing-value", undefined);
    gateway.seed(prefix + "invalid-json", encode("not-json"));
    gateway.seed(prefix + "invalid-object", encode("{}"));
    await assert.rejects(store.get(configMaps, "default", "missing-value"), failureReason("ServiceUnavailable"));
    await assert.rejects(store.get(configMaps, "default", "invalid-json"), failureReason("ServiceUnavailable"));
    await assert.rejects(store.get(configMaps, "default", "invalid-object"), failureReason("ServiceUnavailable"));
  });

  await withFixture(async (gateway, store) => {
    gateway.failNext("/v3/kv/range", 200, {
      header: { revision: "1" },
      kvs: [{ value: encode(JSON.stringify(configMap("no-key"))), mod_revision: "1" }],
    });
    await assert.rejects(store.get(configMaps, "default", "no-key"), failureReason("ServiceUnavailable"));
  }, { transformer: {
    encode: (plaintext) => plaintext,
    decode: (encoded) => encoded,
    requiresMigration: () => false,
  } });
});

test("etcd request retry uses another endpoint and preserves permanent errors", async () => {
  const gateway = new FakeEtcdGateway();
  const liveEndpoint = await gateway.listen();
  const deadEndpoint = await unusedEndpoint();
  const store = new EtcdV3ObjectStore({ endpoints: [deadEndpoint, liveEndpoint], compactionIntervalMs: 0 });
  const permanentlyFailing = new EtcdV3ObjectStore({ endpoints: [liveEndpoint], compactionIntervalMs: 0 });
  const unavailable = new EtcdV3ObjectStore({ endpoints: [deadEndpoint], compactionIntervalMs: 0, requestTimeoutMs: 100 });
  try {
    assert.equal(await store.currentRevision(), "1");
    assert.equal(gateway.countRequests("/v3/kv/range"), 1);
    gateway.failNext("/v3/kv/range", 403, { message: "permission denied" });
    await assert.rejects(permanentlyFailing.currentRevision(), failureReason("Forbidden"));
    await assert.rejects(unavailable.currentRevision(), failureReason("ServiceUnavailable"));
  } finally {
    await Promise.all([store.close(), permanentlyFailing.close(), unavailable.close()]);
    await gateway.close();
  }
});

test("future etcd revisions and malformed responses return API errors", async () => {
  await withFixture(async (gateway, store) => {
    const future = (BigInt(await store.currentRevision()) + 1n).toString();
    await assert.rejects(store.listAtRevision(configMaps, "default", future), (error: unknown) => error instanceof ApiError);
    gateway.failNext("/v3/kv/range", 200, "not-json");
    await assert.rejects(store.currentRevision(), failureReason("ServiceUnavailable"));
  });
});

test("etcd range estimates handle malformed counts and requests preserve configured authorization", async () => {
  await withFixture(async (gateway, store) => {
    gateway.failNext("/v3/kv/range", 200, { count: "not-a-number" });
    assert.equal(await store.count(configMaps), Number.MAX_SAFE_INTEGER);
    gateway.failNext("/v3/kv/range", 200, { count: "-1" });
    assert.equal(await store.count(configMaps), Number.MAX_SAFE_INTEGER);
    gateway.failNext("/v3/kv/range", 200, { header: { revision: "1" }, count: "not-a-number", kvs: [] });
    const page = await store.listPage(configMaps, "default", { limit: 1 });
    assert.equal("totalCount" in page, false);
    gateway.failNext("/v3/kv/range", 200, {});
    assert.equal(await store.currentRevision(), "0");
    assert.deepEqual(gateway.authorizationHeaders(), ["Bearer test", "Bearer test", "Bearer test", "Bearer test"]);
  }, { authorization: "Bearer test" });
});

test("etcd reads honor an already-aborted client signal", async () => {
  await withFixture(async (_gateway, store) => {
    await assert.rejects(store.get(configMaps, "default", "cancelled", { signal: AbortSignal.abort() }),
      (error: unknown) => error instanceof Error && error.name === "AbortError");
  });
});
