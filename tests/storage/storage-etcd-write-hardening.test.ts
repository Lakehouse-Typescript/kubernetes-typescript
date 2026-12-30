import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { EncryptionConfigurationTransformer } from "../../src/storage/encryption-configuration.js";
import { EtcdV3ObjectStore, type EtcdV3ObjectStoreOptions } from "../../src/storage/etcd-v3-object-store.js";
import type { StoreWatchEvent } from "../../src/storage/object-store.js";
import { ReadCachingObjectStore } from "../../src/storage/read-caching-object-store.js";
import type { StorageValueTransformer } from "../../src/storage/storage-encryption.js";
import { EtcdFaultProxy } from "../helpers/etcd-fault-proxy.js";
import { FakeEtcdGateway } from "../helpers/fake-etcd-gateway.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!;
const secrets = registry.getByPlural("secrets")!;
const txn = "/v3/kv/txn", range = "/v3/kv/range";
const realEndpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;

function configMap(name: string, value = "one"): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default", uid: randomUUID() }, data: { value } };
}

const reason = (expected: string) => (error: unknown) => error instanceof ApiError && error.reason === expected;

interface Fixture {
  proxy: EtcdFaultProxy;
  endpoint: string;
  // Reaches etcd through the proxy.
  store: EtcdV3ObjectStore;
  // Another API server with its own connection.
  other: EtcdV3ObjectStore;
  open(options?: Partial<EtcdV3ObjectStoreOptions>): EtcdV3ObjectStore;
}

// Run each case against the fake gateway, and against a real etcd when one is configured.
function etcdTest(name: string, action: (fixture: Fixture) => Promise<void>, options: Partial<EtcdV3ObjectStoreOptions> = {}): void {
  for (const real of [false, true]) {
    test((real ? "real etcd: " : "") + name, { skip: real && realEndpoint === undefined, timeout: 60_000 }, async () => {
      const gateway = real ? undefined : new FakeEtcdGateway();
      const target = gateway === undefined ? realEndpoint! : await gateway.listen();
      const proxy = new EtcdFaultProxy(target);
      const endpoint = await proxy.listen();
      const prefix = "/write-hardening/" + randomUUID();
      const stores: EtcdV3ObjectStore[] = [];
      const open = (extra: Partial<EtcdV3ObjectStoreOptions> = {}): EtcdV3ObjectStore => {
        const store = new EtcdV3ObjectStore({ endpoints: [endpoint], prefix, compactionIntervalMs: 0, ...options, ...extra });
        stores.push(store);
        return store;
      };
      try {
        await action({ proxy, endpoint, open, store: open(), other: open({ endpoints: [target] }) });
      } finally {
        await Promise.all(stores.map((store) => store.close()));
        await proxy.close();
        await gateway?.close();
      }
    });
  }
}

etcdTest("a write whose response is lost reports its own result", async ({ proxy, store, other }) => {
  proxy.failNext(txn, "drop-response");
  const created = await store.create(configMaps, configMap("one"));
  assert.deepEqual(await other.get(configMaps, "default", "one"), created);

  proxy.failNext(txn, "drop-response");
  const updated = await store.update(configMaps, { ...created, data: { value: "two" } }, created.metadata.resourceVersion);
  assert.deepEqual(await other.get(configMaps, "default", "one"), updated);
  assert.notEqual(updated.metadata.resourceVersion, created.metadata.resourceVersion);

  proxy.failNext(txn, "drop-response");
  const [second, third] = await store.transact([
    { type: "create", resource: configMaps, object: configMap("two") },
    { type: "update", resource: configMaps, object: { ...updated, data: { value: "three" } }, expectedResourceVersion: updated.metadata.resourceVersion! },
  ]);
  assert.deepEqual(await other.get(configMaps, "default", "two"), second);
  assert.deepEqual(await other.get(configMaps, "default", "one"), third);

  proxy.failNext(txn, "drop-response");
  const deleted = await store.delete(configMaps, "default", "one", third!.metadata.resourceVersion);
  assert.deepEqual(deleted.data, { value: "three" });
  assert.equal(await other.get(configMaps, "default", "one"), undefined);
});

etcdTest("an applied write is recognized after another writer replaced the object", async ({ proxy, store, other }) => {
  const overwrite = async (): Promise<void> => {
    const current = (await other.get(configMaps, "default", "one"))!;
    await other.update(configMaps, { ...current, metadata: { ...current.metadata, labels: { by: "other" } } });
  };
  const submitted = configMap("one");
  proxy.failNext(txn, "drop-response", overwrite);
  const created = await store.create(configMaps, submitted);
  assert.equal(created.metadata.labels, undefined);
  const current = (await other.get(configMaps, "default", "one"))!;
  assert.ok(BigInt(created.metadata.resourceVersion!) < BigInt(current.metadata.resourceVersion!));

  proxy.failNext(txn, "drop-response", async () => { await overwrite(); await other.update(configMaps, configMap("one", "last")); });
  const updated = await store.update(configMaps, { ...current, data: { value: "two" } }, current.metadata.resourceVersion);
  assert.deepEqual(updated.data, { value: "two" });
  assert.deepEqual((await other.get(configMaps, "default", "one"))?.data, { value: "last" });
});

etcdTest("a write that etcd never received is repeated only when that is safe", async ({ proxy, store, other }) => {
  const created = await store.create(configMaps, configMap("one"));
  proxy.failNext(txn, "drop-request");
  const updated = await store.update(configMaps, { ...created, data: { value: "two" } }, created.metadata.resourceVersion);
  assert.deepEqual(await other.get(configMaps, "default", "one"), updated);

  proxy.failNext(txn, "drop-request");
  await store.delete(configMaps, "default", "one", updated.metadata.resourceVersion);
  assert.equal(await other.get(configMaps, "default", "one"), undefined);

  // The creation may still be on its way, so its result stays unknown.
  proxy.failNext(txn, "drop-request");
  const before = proxy.count(txn);
  await assert.rejects(store.create(configMaps, configMap("two")), reason("Timeout"));
  assert.equal(proxy.count(txn), before + 1);
});

etcdTest("a created and deleted object is not restored by a retry", async ({ proxy, store, other }) => {
  proxy.failNext(txn, "drop-response", () => other.delete(configMaps, "default", "one"));
  await assert.rejects(store.create(configMaps, configMap("one")), reason("Timeout"));
  assert.equal(await other.get(configMaps, "default", "one"), undefined);
});

etcdTest("lost writes still report real conflicts", async ({ proxy, store, other }) => {
  proxy.failNext(txn, "drop-request", () => other.create(configMaps, configMap("one", "theirs")));
  await assert.rejects(store.create(configMaps, configMap("one", "ours")), reason("AlreadyExists"));

  const current = (await other.get(configMaps, "default", "one"))!;
  proxy.failNext(txn, "drop-request", () => other.update(configMaps, { ...current, data: { value: "theirs again" } }));
  await assert.rejects(store.update(configMaps, { ...current, data: { value: "ours" } }, current.metadata.resourceVersion), reason("Conflict"));

  const latest = (await other.get(configMaps, "default", "one"))!;
  proxy.failNext(txn, "drop-request", async () => {
    await other.delete(configMaps, "default", "one");
    await other.create(configMaps, configMap("one", "replacement"));
  });
  await assert.rejects(store.delete(configMaps, "default", "one", latest.metadata.resourceVersion),
    (error: unknown) => error instanceof ApiError && ["Conflict", "Timeout"].includes(error.reason));
  assert.deepEqual((await other.get(configMaps, "default", "one"))?.data, { value: "replacement" });
});

etcdTest("a lost response is not repeated as a new write on another endpoint", async ({ proxy, endpoint, other, open }) => {
  const store = open({ endpoints: [endpoint, endpoint.replace("127.0.0.1", "localhost")] });
  const write = async (action: () => Promise<KubernetesObject>): Promise<void> => {
    proxy.failNext(txn, "drop-response");
    const before = proxy.count(txn);
    const written = await action();
    assert.equal(proxy.count(txn), before + 1);
    assert.deepEqual(await other.get(configMaps, "default", "one"), written);
  };
  await write(() => store.create(configMaps, configMap("one")));
  await write(() => store.update(configMaps, configMap("one", "two")));
});

etcdTest("deleting an object that keeps changing succeeds unless a version was requested", async ({ proxy, store, other }) => {
  const created = await store.create(configMaps, configMap("one"));
  proxy.failNext(txn, "drop-request", () => other.update(configMaps, configMap("one", "two")));
  assert.deepEqual((await store.delete(configMaps, "default", "one")).data, { value: "two" });
  await other.create(configMaps, configMap("one"));
  await assert.rejects(store.delete(configMaps, "default", "one", created.metadata.resourceVersion), reason("Conflict"));
});

etcdTest("an unchanged update confirms the stored version in one request and writes nothing", async ({ proxy, store, other }) => {
  const created = await store.create(configMaps, configMap("one"));
  const version = created.metadata.resourceVersion!;
  const watch = await other.watch({ resource: configMaps, includeInitialState: false });
  try {
    const { resourceVersion: _version, ...metadata } = created.metadata;
    const same = { data: created.data, metadata, kind: created.kind, apiVersion: created.apiVersion } as KubernetesObject;
    const before = [proxy.count(txn), proxy.count(range)];
    assert.deepEqual(await store.update(configMaps, same, version, { previous: created }), created);
    assert.deepEqual(await store.transact([
      { type: "update", resource: configMaps, object: same, expectedResourceVersion: version, previous: created },
    ]), [created]);
    assert.deepEqual([proxy.count(txn), proxy.count(range)], [before[0]! + 2, before[1]]);
    assert.deepEqual(await store.update(configMaps, created), created);
    assert.deepEqual(await store.update(configMaps, same, version), created);
    assert.deepEqual(await store.transact([
      { type: "update", resource: configMaps, object: same, expectedResourceVersion: version },
    ]), [created]);
    assert.deepEqual(await store.update(configMaps, same), created);
    const cached = new ReadCachingObjectStore(store);
    assert.deepEqual(await cached.update(configMaps, same, version, { previous: created }), created);
    // Concurrent suites can advance the global etcd revision under another prefix.
    // Check the persisted object, including its own resource version, through the other client.
    assert.deepEqual(await other.get(configMaps, "default", "one"), created);

    // The precondition applies even when nothing would change.
    const stale = { ...created, metadata: { ...created.metadata, resourceVersion: "1" } };
    await assert.rejects(store.update(configMaps, same, "1", { previous: stale }), reason("Conflict"));
    await assert.rejects(store.transact([
      { type: "update", resource: configMaps, object: same, expectedResourceVersion: "1", previous: stale },
    ]), reason("Conflict"));

    // A wrong hint must not hide a change.
    const changed = await store.update(configMaps, { ...same, data: { value: "two" } }, version, { previous: { ...created, data: { value: "two" } } });
    assert.notEqual(changed.metadata.resourceVersion, version);
    const first = await nextChange(watch.events);
    assert.equal(first.revision, changed.metadata.resourceVersion);
  } finally { watch.close(); }
});

etcdTest("a transaction with an unchanged update cannot recreate a deleted object on retry", async ({ store, other, proxy }) => {
  const kept = await store.create(configMaps, configMap("kept"));
  proxy.failNext(txn, "drop-response", () => other.delete(configMaps, "default", "temporary"));
  await assert.rejects(store.transact([
    { type: "update", resource: configMaps, object: kept, expectedResourceVersion: kept.metadata.resourceVersion!, previous: kept },
    { type: "create", resource: configMaps, object: configMap("temporary") },
  ]), reason("Timeout"));
  assert.equal(await other.get(configMaps, "default", "temporary"), undefined);
  assert.deepEqual(await other.get(configMaps, "default", "kept"), kept);
});

etcdTest("invalid resource versions cannot match missing keys in an update or deletion", async ({ store, other }) => {
  const missing = configMap("missing");
  await assert.rejects(store.update(configMaps, missing, "0"), reason("Conflict"));
  // JavaScript callers can also omit a transaction precondition entirely.
  for (const version of ["0", "000", "9223372036854775808", undefined]) {
    for (const type of ["update", "delete"] as const) {
      await assert.rejects(store.transact([
        { type, resource: configMaps, object: missing, expectedResourceVersion: version! },
        { type: "create", resource: configMaps, object: configMap("other") },
      ]), reason("Conflict"));
    }
  }
  assert.equal(await other.get(configMaps, "default", "missing"), undefined);
  assert.equal(await other.get(configMaps, "default", "other"), undefined);
});

etcdTest("a transaction writes only its changed objects and checks all versions", async ({ store, other }) => {
  const kept = await store.create(configMaps, configMap("kept"));
  const changed = await store.create(configMaps, configMap("changed"));
  const watch = await other.watch({ resource: configMaps, includeInitialState: false });
  const operations = (version: string) => [
    { type: "update" as const, resource: configMaps, object: kept, expectedResourceVersion: version, previous: kept },
    { type: "update" as const, resource: configMaps, object: { ...changed, data: { value: "two" } },
      expectedResourceVersion: changed.metadata.resourceVersion!, previous: changed },
    { type: "create" as const, resource: configMaps, object: configMap("added") },
  ];
  try {
    await assert.rejects(store.transact(operations("1")), reason("Conflict"));
    const [first, second, third] = await store.transact(operations(kept.metadata.resourceVersion!));
    assert.deepEqual(first, kept);
    assert.equal(second?.metadata.resourceVersion, third?.metadata.resourceVersion);
    assert.deepEqual(await other.get(configMaps, "default", "kept"), kept);
    assert.deepEqual(await other.get(configMaps, "default", "changed"), second);
    const names = [(await nextChange(watch.events)).object.metadata.name, (await nextChange(watch.events)).object.metadata.name];
    assert.deepEqual(names.sort(), ["added", "changed"]);
  } finally { watch.close(); }
});

function encryption(...keys: string[]): EncryptionConfigurationTransformer {
  return new EncryptionConfigurationTransformer({
    apiVersion: "apiserver.config.k8s.io/v1", kind: "EncryptionConfiguration",
    resources: [{ resources: ["secrets"], providers: [
      { aesgcm: { keys: keys.map((name) => ({ name, secret: Buffer.alloc(32, name).toString("base64") })) } }, { identity: {} },
    ] }],
  });
}

etcdTest("replacing Secrets with themselves rotates their encryption key", async ({ store, open }) => {
  const secret = { ...configMap("token"), kind: "Secret" };
  const plain = await store.create(secrets, secret);
  const old = open({ transformer: encryption("old") });
  const replace = (target: EtcdV3ObjectStore, current: KubernetesObject) => target.transact([
    { type: "update", resource: secrets, object: current, expectedResourceVersion: current.metadata.resourceVersion!, previous: current },
  ]);
  // Unencrypted data is rewritten, and current data is left alone.
  const [encrypted] = await replace(old, plain);
  assert.notEqual(encrypted?.metadata.resourceVersion, plain.metadata.resourceVersion);
  assert.deepEqual(await replace(old, encrypted!), [encrypted]);

  const rotated = open({ transformer: encryption("new", "old") });
  const [rewritten] = await replace(rotated, encrypted!);
  assert.notEqual(rewritten?.metadata.resourceVersion, encrypted?.metadata.resourceVersion);
  assert.deepEqual(await replace(rotated, rewritten!), [rewritten]);
  const latest = await rotated.update(secrets, rewritten!, rewritten!.metadata.resourceVersion, { previous: rewritten });
  assert.deepEqual(latest, rewritten);

  // The old key is no longer needed, and data under the new key does not open without it.
  assert.deepEqual(await open({ transformer: encryption("new") }).get(secrets, "default", "token"), rewritten);
  await assert.rejects(old.get(secrets, "default", "token"));
  await assert.rejects(store.get(secrets, "default", "token"));
});

etcdTest("an update rewrites a value whose encryption key cannot be confirmed", async ({ open }) => {
  let stale = false;
  const transformer: StorageValueTransformer = { encode: (value) => value, decode: (value) => value,
    requiresMigration: () => false, isStale: () => stale };
  const store = open({ transformer });
  const created = await store.create(secrets, { ...configMap("token"), kind: "Secret" });
  const update = () => store.update(secrets, created, created.metadata.resourceVersion, { previous: created });
  assert.deepEqual(await update(), created);
  stale = true;
  assert.notEqual((await update()).metadata.resourceVersion, created.metadata.resourceVersion);
});

etcdTest("a stored apiVersion change is written even when nothing else changes", async ({ store }) => {
  const created = await store.create(configMaps, configMap("one"));
  const migrated = await store.update(configMaps, { ...created, apiVersion: "v2" }, created.metadata.resourceVersion, { previous: created });
  assert.notEqual(migrated.metadata.resourceVersion, created.metadata.resourceVersion);
  assert.equal((await store.get(configMaps, "default", "one"))?.apiVersion, "v2");
});

test("etcd size limits are reported as too large objects without a retry", async () => {
  const gateway = new FakeEtcdGateway();
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  try {
    for (const [status, message] of [[400, "etcdserver: request is too large"],
      [429, "grpc: received message larger than max (3000000 vs. 2097152)"]] as const) {
      gateway.failNext(txn, status, { message, code: 3 });
      const before = gateway.countRequests(txn);
      await assert.rejects(store.create(configMaps, configMap("large")),
        (error: unknown) => error instanceof ApiError && error.reason === "RequestEntityTooLarge" && error.code === 413);
      assert.equal(gateway.countRequests(txn), before + 1);
    }
  } finally { await store.close(); await gateway.close(); }
});

test("real etcd rejects oversized objects as too large", { skip: realEndpoint === undefined, timeout: 30_000 }, async () => {
  const store = new EtcdV3ObjectStore({ endpoints: [realEndpoint!], prefix: "/write-hardening/" + randomUUID(), compactionIntervalMs: 0 });
  try {
    for (const bytes of [1_300_000, 3_000_000]) {
      await assert.rejects(store.create(configMaps, configMap("large", randomBytes(bytes).toString("hex").slice(0, bytes * 1.3))),
        (error: unknown) => error instanceof ApiError && error.code === 413);
    }
    const fits = await store.create(configMaps, configMap("fits", "x".repeat(1_000_000)));
    assert.deepEqual(await store.get(configMaps, "default", "fits"), fits);
  } finally { await store.close(); }
});

async function nextChange(events: AsyncIterable<StoreWatchEvent>): Promise<Exclude<StoreWatchEvent, { type: "BOOKMARK" }>> {
  const iterator = events[Symbol.asyncIterator]();
  for (;;) {
    const { value, done } = await iterator.next();
    assert.equal(done, false);
    if (value.type !== "BOOKMARK") return value;
  }
}
