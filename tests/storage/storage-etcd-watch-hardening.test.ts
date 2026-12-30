import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { EtcdEndpointPool } from "../../src/storage/etcd-endpoints.js";
import { EtcdV3ObjectStore, type EtcdV3ObjectStoreOptions } from "../../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { StoreChange, StoreWatchEvent, WatchOptions, WatchSubscription } from "../../src/storage/object-store.js";
import { ReadCachingObjectStore } from "../../src/storage/read-caching-object-store.js";
import { EtcdFaultProxy } from "../helpers/etcd-fault-proxy.js";
import { FakeEtcdGateway } from "../helpers/fake-etcd-gateway.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!;
const realEndpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;
const etcdBinary = process.env.KUBERNETES_TEST_ETCD_BINARY;

function configMap(name: string, value = "one"): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" }, data: { value } };
}

const reason = (expected: string) => (error: unknown) => error instanceof ApiError && error.reason === expected;

// One reader per watch. Reading in the background also shows whether an event is repeated.
class Reader {
  readonly changes: StoreChange[] = [];
  readonly bookmarks: string[] = [];
  failure: unknown;
  readonly done: Promise<void>;

  constructor(readonly watch: WatchSubscription) {
    this.done = (async () => {
      for await (const event of watch.events) {
        if (event.type === "BOOKMARK") this.bookmarks.push(event.revision);
        else this.changes.push(event);
      }
    })().catch((error: unknown) => { this.failure = error; });
  }

  get values(): unknown[] { return this.changes.map((change) => change.object.data?.value); }
}

async function until(condition: () => boolean, timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("condition was not met in time");
    await delay(5);
  }
}

const quick = { compactionIntervalMs: 0, watchProbeIntervalMs: 50, watchProbeTimeoutMs: 500 };

function etcdTest(name: string, action: (target: string, prefix: string) => Promise<void>): void {
  for (const real of [false, true]) {
    test((real ? "real etcd: " : "") + name, { skip: real && realEndpoint === undefined, timeout: 60_000 }, async (context) => {
      context.mock.method(console, "error", () => undefined);
      const gateway = real ? undefined : new FakeEtcdGateway();
      try {
        await action(gateway === undefined ? realEndpoint! : await gateway.listen(), "/watch-hardening/" + randomUUID());
      } finally { await gateway?.close(); }
    });
  }
}

async function withStores(
  options: EtcdV3ObjectStoreOptions[], action: (...stores: EtcdV3ObjectStore[]) => Promise<void>,
): Promise<void> {
  const stores = options.map((entry) => new EtcdV3ObjectStore({ ...quick, ...entry }));
  try { await action(...stores); }
  finally { await Promise.all(stores.map((store) => store.close())); }
}

etcdTest("watches resume after broken connections without missing or repeating events", async (target, prefix) => {
  const proxy = new EtcdFaultProxy(target);
  const endpoint = await proxy.listen();
  try {
    await withStores([{ endpoints: [endpoint], prefix }, { endpoints: [target], prefix }], async (store, writer) => {
      const created = await writer.create(configMaps, configMap("item", "0"));
      const shared = new Reader(await store!.watch({ resource: configMaps, includeInitialState: false, resourceVersion: created.metadata.resourceVersion }));
      const second = new Reader(await store!.watch({ resource: configMaps, includeInitialState: true }));
      const expected = Array.from({ length: 120 }, (_, index) => String(index + 1));
      for (const value of expected) {
        await writer!.update(configMaps, configMap("item", value));
        if (Number(value) % 15 === 0) proxy.cutWatches();
      }
      await until(() => shared.changes.length >= 120 && second.changes.length >= 120);
      await delay(150);
      assert.deepEqual(shared.values, expected);
      assert.deepEqual(second.values, expected);
      assert.ok(proxy.count("/v3/watch") > 1);
      shared.watch.close(); second.watch.close();
    });
  } finally { await proxy.close(); }
});

etcdTest("watches leave an endpoint that stops answering", async (target, prefix) => {
  const proxy = new EtcdFaultProxy(target);
  const endpoint = await proxy.listen();
  try {
    await withStores([{ endpoints: [endpoint, target], prefix }, { endpoints: [target], prefix }], async (store, writer) => {
      const readers: Reader[] = [];
      // Streams are spread over the endpoints, so one of these uses the proxy.
      for (const plural of ["configmaps", "secrets"]) {
        readers.push(new Reader(await store!.watch({ resource: registry.getByPlural(plural)!, includeInitialState: false })));
        await until(() => proxy.openWatches > 0 || plural === "configmaps");
        await delay(50);
      }
      assert.equal(proxy.openWatches, 1);
      proxy.freeze();
      await writer!.create(configMaps, configMap("one"));
      await writer!.create(registry.getByPlural("secrets")!, { ...configMap("one"), kind: "Secret" });
      await until(() => readers.every((reader) => reader.changes.length === 1), 10_000);
      // Other requests avoid the endpoint as well.
      const started = performance.now();
      for (let index = 0; index < 6; index++) await store!.get(configMaps, "default", "one");
      assert.ok(performance.now() - started < 5_000);
      await delay(150);
      assert.deepEqual(readers.map((reader) => reader.changes.length), [1, 1]);
      for (const reader of readers) reader.watch.close();
    });
  } finally { await proxy.close(); }
});

etcdTest("watches do not wait for a dead endpoint once another one recovers", async (target, prefix) => {
  const dead = new EtcdFaultProxy(target), stalled = new EtcdFaultProxy(target);
  const endpoints = [await dead.listen(), await stalled.listen()];
  try {
    await withStores([{ endpoints, prefix }, { endpoints: [target], prefix }], async (store, writer) => {
      const readers: Reader[] = [];
      for (const plural of ["configmaps", "secrets"]) {
        readers.push(new Reader(await store!.watch({ resource: registry.getByPlural(plural)!, includeInitialState: false })));
        await until(() => dead.openWatches + stalled.openWatches === readers.length);
      }
      assert.deepEqual([dead.openWatches, stalled.openWatches], [1, 1]);
      // Every member can look unavailable for a moment, for example while a leader is elected.
      dead.freeze();
      stalled.freeze();
      await delay(1_200);
      stalled.thaw();
      await writer!.create(configMaps, configMap("one"));
      await writer!.create(registry.getByPlural("secrets")!, { ...configMap("one"), kind: "Secret" });
      await until(() => readers.every((reader) => reader.changes.length === 1), 9_000);
      for (const reader of readers) reader.watch.close();
    });
  } finally { await Promise.all([dead.close(), stalled.close()]); }
});

test("unavailable endpoints are tried in the order in which they last answered", async () => {
  const urls = ["http://dead", "http://stalled", "http://unused"];
  const pool = new EtcdEndpointPool(urls, { probe: () => Promise.reject(new Error("unavailable")), probeIntervalMs: 60_000, probeTimeoutMs: 100 });
  try {
    pool.succeeded("http://dead");
    await delay(5);
    pool.succeeded("http://stalled");
    for (const url of urls) pool.failed(url);
    // A leader election makes every member fail for a moment. Rotation must not return to the dead one.
    for (let index = 0; index < 6; index++) {
      assert.deepEqual(pool.candidates(), ["http://stalled", "http://dead", "http://unused"]);
      assert.equal(pool.watchCandidate(), "http://stalled");
    }
    pool.succeeded("http://unused");
    assert.equal(pool.candidates()[0], "http://unused");
  } finally { pool.close(); }
});

etcdTest("watching from a slightly older revision shares one stream", async (target, prefix) => {
  const proxy = new EtcdFaultProxy(target);
  const endpoint = await proxy.listen();
  try {
    await withStores([{ endpoints: [endpoint], prefix }], async (store) => {
      const revisions: string[] = [];
      for (let index = 0; index < 5; index++) revisions.push((await store!.create(configMaps, configMap("item-" + index))).metadata.resourceVersion!);
      const readers: Reader[] = [];
      for (const resourceVersion of revisions) {
        readers.push(new Reader(await store!.watch({ resource: configMaps, includeInitialState: false, resourceVersion })));
      }
      await store!.create(configMaps, configMap("last"));
      await until(() => readers.every((reader) => reader.changes.at(-1)?.object.metadata.name === "last"));
      assert.deepEqual(readers.map((reader) => reader.changes.length), [5, 4, 3, 2, 1]);
      // The first watch starts the hub at its own revision. The others replay from its history.
      assert.equal(proxy.count("/v3/watch"), 1);
      for (const reader of readers) reader.watch.close();
    });
  } finally { await proxy.close(); }
});

test("real etcd: compaction during an outage expires watches and rebuilds caches", {
  skip: realEndpoint === undefined, timeout: 60_000,
}, async (context) => {
  context.mock.method(console, "error", () => undefined);
  const proxy = new EtcdFaultProxy(realEndpoint!);
  const endpoint = await proxy.listen(), prefix = "/watch-hardening/" + randomUUID();
  const compact = (revision: string) => fetch(realEndpoint + "/v3/kv/compaction", { method: "POST", body: JSON.stringify({ revision, physical: true }) });
  try {
    await withStores([{ endpoints: [endpoint], prefix }, { endpoints: [realEndpoint!], prefix }], async (store, writer) => {
      const first = await writer!.create(configMaps, configMap("item", "0"));
      const reader = new Reader(await store!.watch({ resource: configMaps, includeInitialState: false }));
      const cached = new ReadCachingObjectStore(store!);
      assert.equal((await cached.list(configMaps)).items.length, 1);
      await until(() => proxy.openWatches > 0);
      for (let index = 0; index < 4; index++) proxy.failNext("/v3/watch", "drop-request");
      proxy.cutWatches();
      let latest = first;
      for (let index = 1; index <= 20; index++) latest = await writer!.update(configMaps, configMap("item", String(index)));
      assert.equal((await compact(latest.metadata.resourceVersion!)).status, 200);
      await reader.done;
      assert.ok(reason("Gone")(reader.failure));
      const status = (reader.failure as ApiError).toStatus();
      assert.deepEqual([status.code, status.reason], [410, "Expired"]);
      await until(() => cached.getCachedCollectionVersion(configMaps) === undefined);
      assert.deepEqual((await cached.list(configMaps)).items[0]?.data, { value: "20" });
      const expired = new Reader(await store!.watch({ resource: configMaps, includeInitialState: false, resourceVersion: first.metadata.resourceVersion }));
      await expired.done;
      assert.ok(reason("Gone")(expired.failure));
      await cached.close();
    });
  } finally { await proxy.close(); }
});

test("real etcd: large backlogs arrive in fragments", { skip: realEndpoint === undefined, timeout: 60_000 }, async () => {
  const prefix = "/watch-hardening/" + randomUUID();
  await withStores([{ endpoints: [realEndpoint!], prefix }], async (store) => {
    const start = await store!.currentRevision();
    const payload = "x".repeat(400_000);
    for (let index = 0; index < 12; index++) {
      await store!.transact([0, 1, 2].map((part) => ({ type: "create" as const, resource: configMaps, object: configMap(`item-${index}-${part}`, payload) })));
    }
    const internals = store as unknown as { processWatchMessage(line: string, ...rest: unknown[]): Promise<void> };
    const process = internals.processWatchMessage.bind(store);
    let fragments = 0, longest = 0;
    internals.processWatchMessage = async (line, ...rest) => {
      longest = Math.max(longest, line.length);
      if (line.includes('"fragment":true')) fragments++;
      return process(line, ...rest);
    };
    const reader = new Reader(await store!.watch({ resource: configMaps, includeInitialState: false, resourceVersion: start }));
    await until(() => reader.changes.length === 36 || reader.failure !== undefined, 40_000);
    assert.equal(reader.failure, undefined);
    assert.deepEqual(reader.changes.map((change) => change.object.metadata.name),
      Array.from({ length: 12 }, (_, index) => [0, 1, 2].map((part) => `item-${index}-${part}`)).flat());
    assert.ok(fragments > 0);
    assert.ok(longest < 8_000_000, `longest watch message had ${longest} characters`);
    reader.watch.close();
  });
});

interface Internals {
  processWatchMessage(line: string, options: WatchOptions, queue: { push(change: StoreWatchEvent): boolean }, saveRevision: (revision: bigint) => void,
    getLastRevision: () => bigint | undefined, cache: undefined, position: object): Promise<void>;
}

test("a stream that breaks between fragments continues with the next event", async () => {
  const store = new EtcdV3ObjectStore();
  try {
    const encode = (value: string) => Buffer.from(value).toString("base64");
    const event = (name: string, revision: string) => ({ kv: { key: encode(name), value: encode(JSON.stringify(configMap(name))),
      create_revision: revision, mod_revision: revision } });
    const received: string[] = [], saved: bigint[] = [];
    const position = { revision: 0n, delivered: 0, seen: 0, failures: 0 };
    const receive = (events: object[], fragment = false) => (store as unknown as Internals).processWatchMessage(
      JSON.stringify({ result: { fragment, events } }), { resource: configMaps, includeInitialState: false, allowBookmarks: true, bookmarkCompleteRevisions: true },
      { push: (change) => { received.push(change.type === "BOOKMARK" ? "bookmark " + change.revision : change.object.metadata.name!); return true; } },
      (revision) => saved.push(revision), () => saved.at(-1), undefined, position);
    await receive([event("a", "4"), event("b", "5"), event("c", "5")], true);
    // Revision 5 is incomplete, so a replay starts right after revision 4.
    assert.deepEqual(saved, [4n]);
    position.seen = 0;
    await receive([event("b", "5"), event("c", "5"), event("d", "5")]);
    await receive([event("e", "6")]);
    assert.deepEqual(received, ["a", "b", "c", "bookmark 4", "d", "bookmark 5", "e", "bookmark 6"].filter((entry) => received.includes(entry)));
    assert.deepEqual(received.filter((entry) => !entry.startsWith("bookmark")), ["a", "b", "c", "d", "e"]);
    assert.ok(received.indexOf("bookmark 5") > received.indexOf("d"));
    assert.deepEqual(saved, [4n, 5n, 6n]);
    // Without its previous version, an update could hide that an object left a selection.
    await assert.rejects(receive([{ kv: { ...event("e", "7").kv, create_revision: "6" } }]), reason("Gone"));
  } finally { await store.close(); }
});

test("a watch reports an event it cannot read instead of retrying forever", { timeout: 30_000 }, async (context) => {
  context.mock.method(console, "error", () => undefined);
  const gateway = new FakeEtcdGateway();
  const prefix = "/watch-hardening";
  try {
    await withStores([{ endpoints: [await gateway.listen()], prefix }], async (store) => {
      const reader = new Reader(await store!.watch({ resource: configMaps, includeInitialState: false }));
      await gateway.waitForWatchCount(1);
      await store!.create(configMaps, configMap("readable"));
      await until(() => reader.changes.length === 1);
      gateway.seed(prefix + "/core/v1/configmaps/default/broken", Buffer.from("not json").toString("base64"), "3");
      gateway.closeWatches();
      await reader.done;
      assert.ok(reason("InternalError")(reader.failure), String(reader.failure));
      assert.equal(reader.changes.length, 1);
    });
  } finally { await gateway.close(); }
});

test("watch streams that end at once are reopened with increasing delays", { timeout: 30_000 }, async (context) => {
  context.mock.method(console, "error", () => undefined);
  const gateway = new FakeEtcdGateway();
  const timer = setInterval(() => gateway.closeWatches(), 2);
  try {
    await withStores([{ endpoints: [await gateway.listen()] }], async (store) => {
      const reader = new Reader(await store!.watch({ resource: configMaps, includeInitialState: false }));
      await delay(1_500);
      assert.ok(gateway.watchCount >= 2 && gateway.watchCount <= 6, `${gateway.watchCount} streams were opened`);
      reader.watch.close();
    });
  } finally { clearInterval(timer); await gateway.close(); }
});

test("a cached list never reports a revision with changes it has not received", { timeout: 20_000 }, async () => {
  const backing = new MemoryObjectStore();
  let release = (): void => undefined;
  const held = new Promise<void>((resolve) => { release = resolve; });
  const watch = backing.watch.bind(backing);
  let first = true;
  // Delay the watch that feeds the cache, as a slow connection would.
  backing.watch = async (options) => {
    const subscription = await watch(options);
    if (!first) return subscription;
    first = false;
    return { ...subscription, events: (async function* () { await held; yield* subscription.events; })() };
  };
  const cached = new ReadCachingObjectStore(backing);
  try {
    await cached.list(configMaps);
    await backing.create(configMaps, configMap("theirs"));
    await cached.create(configMaps, configMap("ours"));
    const listed = await cached.list(configMaps);
    assert.deepEqual(listed.items.map((item) => item.metadata.name), ["ours"]);
    const reader = new Reader(await backing.watch({ resource: configMaps, includeInitialState: false, resourceVersion: listed.revision }));
    await until(() => reader.changes.length === 2, 2_000);
    assert.deepEqual(reader.changes.map((change) => change.object.metadata.name), ["theirs", "ours"]);
    release();
    await until(() => first === false && reader.changes.length === 2);
    reader.watch.close();
  } finally { release(); await cached.close(); await backing.close(); }
});

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

test("real etcd cluster: stopping and losing members interrupts neither writes nor watches", {
  skip: etcdBinary === undefined, timeout: 120_000,
}, async (context) => {
  context.mock.method(console, "error", () => undefined);
  const directory = await mkdtemp(join(tmpdir(), "etcd-cluster-"));
  const ports = await Promise.all(Array.from({ length: 6 }, freePort));
  const members = [0, 1, 2].map((index) => ({ name: "m" + index, client: `http://127.0.0.1:${ports[index]}`, peer: `http://127.0.0.1:${ports[index + 3]}` }));
  const cluster = members.map(({ name, peer }) => `${name}=${peer}`).join(",");
  const processes: ChildProcess[] = members.map(({ name, client, peer }) => spawn(etcdBinary!, ["--name", name, "--data-dir", join(directory, name),
    "--listen-client-urls", client, "--advertise-client-urls", client, "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
    "--initial-cluster", cluster, "--log-level", "error"], { stdio: "ignore" }));
  // Without this, a member that cannot start, for example on a full disk, looks like a lost quorum.
  let crashed: string | undefined;
  processes.forEach((child, index) => child.once("exit", (code) => { if (code !== null) crashed = `etcd member ${index} exited with code ${code}`; }));
  // Hooks also run when the test times out, so no member is left behind.
  context.after(async () => {
    await Promise.all(processes.map((child) => new Promise<void>((resolve) => {
      if (child.exitCode !== null || child.signalCode !== null) { resolve(); return; }
      child.once("exit", () => resolve());
      child.kill("SIGCONT");
      child.kill("SIGKILL");
    })));
    await rm(directory, { recursive: true, force: true });
  });
  const endpoints = members.map((member) => member.client);
  await withStores([{ endpoints, prefix: "/cluster", requestTimeoutMs: 5_000, watchProbeIntervalMs: 300, watchProbeTimeoutMs: 1_000 }], async (store) => {
    for (let attempt = 0; ; attempt++) {
      try { await store!.create(configMaps, configMap("item", "0")); break; } catch (error) {
        if (attempt > 100 || crashed !== undefined) throw new Error(crashed ?? "the etcd cluster did not start", { cause: error });
        await delay(100);
      }
    }
    const plurals = ["configmaps", "secrets", "pods"];
    const readers: Reader[] = [];
    for (const plural of plurals) readers.push(new Reader(await store!.watch({ resource: registry.getByPlural(plural)!, includeInitialState: false })));
    let value = 0;
    const write = async (count: number): Promise<void> => {
      for (let index = 0; index < count; index++) {
        value++;
        for (const plural of plurals) {
          const resource = registry.getByPlural(plural)!, object = { ...configMap("item", String(value)), kind: resource.kind };
          // A member that stops can leave a write without a confirmed result. Repeating it is safe here.
          for (;;) {
            try {
              await (await store!.get(resource, "default", "item") === undefined ? store!.create(resource, object) : store!.update(resource, object));
              break;
            } catch (error) {
              if (crashed !== undefined) throw new Error(crashed, { cause: error });
              if (!(error instanceof ApiError) || error.code < 409) throw error;
            }
          }
        }
      }
    };
    await write(5);
    for (const stopped of [0, 1, 2]) {
      processes[stopped]!.kill("SIGSTOP");
      await write(5);
      await until(() => readers.every((reader) => reader.values.at(-1) === String(value)), 25_000);
      processes[stopped]!.kill("SIGCONT");
      await delay(1_500);
    }
    processes[1]!.kill("SIGKILL");
    await write(5);
    await until(() => readers.every((reader) => reader.values.at(-1) === String(value)), 25_000);
    for (const reader of readers) {
      assert.equal(reader.failure, undefined);
      assert.deepEqual(reader.values, Array.from({ length: value }, (_, index) => String(index + 1)));
      reader.watch.close();
    }
  });
});
