import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import {
  ComponentLeadership, fenceBackingStore, fenceControllerStore, fenceWrite, LeadershipLostError, permanentLeadership, type Leadership,
} from "../../src/cluster/leader-fence.js";
import { LeaseLeaderElection } from "../../src/cluster/lease-leader-election.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../src/storage/object-store.js";
import { waitForAbort } from "../../src/storage/watch-loop.js";

const registry = new ResourceRegistry();
const configMaps = registry.getByPlural("configmaps")!;
const timing = { namespace: "test", leaseName: "controller", leaseDurationSeconds: 1, renewDeadlineMs: 500, retryPeriodMs: 100 };

function configMap(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" } };
}

// Stands for a stopped process: nothing else runs and timers become overdue.
function pauseProcess(milliseconds: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, milliseconds);
}

async function leadOnce(store: ObjectStore, work: (signal: AbortSignal, leadership: Leadership) => Promise<void>): Promise<void> {
  const stop = new AbortController();
  let finished = false;
  await new LeaseLeaderElection(store, registry, { ...timing, identity: "first" }).run(stop.signal, async (signal, leadership) => {
    if (finished) return;
    finished = true;
    try { await work(signal, leadership); } finally { stop.abort(); }
  });
  assert.equal(finished, true);
}

test("a leader that was paused past its lease cannot write before it leads again", async () => {
  const store = new MemoryObjectStore();
  try {
    let failure: unknown;
    await leadOnce(store, async (signal, leadership) => {
      const leaderStore = fenceControllerStore(store, leadership);
      try {
        await leaderStore.create(configMaps, configMap("before"));
        pauseProcess(1_100);
        // The timer that stops the leader has not run yet.
        assert.equal(signal.aborted, false);
        await assert.rejects(leaderStore.create(configMaps, configMap("after")), LeadershipLostError);
        assert.equal(signal.aborted, true);
        await assert.rejects(leaderStore.delete(configMaps, "default", "before"), LeadershipLostError);
        await assert.rejects(leaderStore.update(configMaps, configMap("before")), LeadershipLostError);
        await assert.rejects(leaderStore.transact([{ type: "create", resource: configMaps, object: configMap("after") }]), LeadershipLostError);
      } catch (error) { failure = error; }
    });
    if (failure !== undefined) throw failure;
    assert.deepEqual((await store.list(configMaps, "default")).items.map((item) => item.metadata.name), ["before"]);
  } finally { await store.close(); }
});

test("a pause between admission and the storage request is fenced as well", async () => {
  const backing = new MemoryObjectStore();
  const fenced = fenceBackingStore(backing);
  let pause = false;
  let deferred: Promise<KubernetesObject> | undefined;
  // Stands for the API server's store, which reads and admits before it writes.
  const admitting = { create: async (resource: ResourceDefinition, object: KubernetesObject) => {
    await fenced.get(resource, "default", "policy");
    if (pause) pauseProcess(1_100);
    deferred ??= delay(1_300).then(() => fenced.create(resource, configMap("deferred")));
    return fenced.create(resource, object);
  } };
  try {
    let failure: unknown;
    await leadOnce(backing, async (_signal, leadership) => {
      const create = fenceWrite(leadership, admitting.create);
      try {
        await create(configMaps, configMap("before"));
        pause = true;
        await assert.rejects(create(configMaps, configMap("after")), LeadershipLostError);
      } catch (error) { failure = error; }
    });
    if (failure !== undefined) throw failure;
    // The API server's own work, here a timer it started for the leader's call, goes on.
    await deferred;
    await fenced.create(configMaps, configMap("user"));
    assert.deepEqual((await backing.list(configMaps, "default")).items.map((item) => item.metadata.name), ["before", "deferred", "user"]);
  } finally { await backing.close(); }
});

test("a machine that was suspended does not write with an outdated lease", async (context) => {
  const store = new MemoryObjectStore();
  try {
    let failure: unknown;
    await leadOnce(store, async (_signal, leadership) => {
      const leaderStore = fenceControllerStore(store, leadership);
      try {
        await leaderStore.create(configMaps, configMap("before"));
        const real = Date.now.bind(Date);
        context.mock.method(Date, "now", () => real() + 3_600_000);
        await assert.rejects(leaderStore.create(configMaps, configMap("after")), LeadershipLostError);
      } catch (error) { failure = error; }
    });
    if (failure !== undefined) throw failure;
  } finally { context.mock.reset(); await store.close(); }
});

test("the renewal deadline counts from the start of the last successful renewal", async () => {
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const committed: number[] = [];
  class SlowStore extends MemoryObjectStore {
    override async update(resource: ResourceDefinition, object: KubernetesObject, version?: string): Promise<KubernetesObject> {
      if (resource !== leases) return super.update(resource, object, version);
      if (committed.length === 1) return new Promise<KubernetesObject>(() => undefined);
      const stored = await super.update(resource, object, version);
      committed.push(performance.now());
      // The renewal is stored at once and its response takes a while.
      await delay(300);
      return stored;
    }
  }
  const store = new SlowStore(), stop = new AbortController();
  let stoppedAt = 0;
  void new LeaseLeaderElection(store, registry, { ...timing, identity: "first" }).run(stop.signal, async (signal) => {
    await waitForAbort(signal, 60_000);
    stoppedAt = performance.now();
  });
  const deadline = Date.now() + 4_000;
  while (stoppedAt === 0) {
    if (Date.now() > deadline) assert.fail("the leader kept running without renewals");
    await delay(10);
  }
  stop.abort();
  const led = stoppedAt - committed[0]!;
  assert.ok(led < 700, `the leader ran for ${led} ms after its last renewal with a deadline of 500 ms`);
});

test("work that shuts down may finish while the lease is valid", async () => {
  const store = new MemoryObjectStore(), stop = new AbortController();
  try {
    await new LeaseLeaderElection(store, registry, { ...timing, identity: "first" }).run(stop.signal, async (_signal, leadership) => {
      stop.abort();
      await delay(50);
      await fenceControllerStore(store, leadership).create(configMaps, configMap("last"));
    });
    assert.ok(await store.get(configMaps, "default", "last"));
  } finally { await store.close(); }
});

test("fenced stores keep the methods of the store they wrap", async () => {
  const store = new MemoryObjectStore();
  try {
    const optional = ["initialize", "close", "getCachedVersion", "getCachedCollectionVersion", "openListSnapshot", "count",
      "estimatedAverageObjectSize"] as const;
    for (const fenced of [fenceBackingStore(store), fenceControllerStore(store, permanentLeadership)]) {
      for (const name of optional) assert.equal(name in fenced, name in store, name);
    }
    const fenced = fenceControllerStore(store, permanentLeadership);
    const created = await fenced.create(configMaps, configMap("one"));
    assert.deepEqual(await fenced.get(configMaps, "default", "one"), created);
    assert.equal((await fenced.list(configMaps)).items.length, 1);
    assert.equal(await fenced.currentRevision(), await store.currentRevision());
  } finally { await store.close(); }
});

test("a component writes only between the start and the end of a term", async () => {
  const store = new MemoryObjectStore(), leadership = new ComponentLeadership("kube-controller-manager");
  const component = fenceControllerStore(store, leadership);
  try {
    await assert.rejects(component.create(configMaps, configMap("early")), /lease kube-controller-manager/);
    let leading = true;
    leadership.begin({ assertLeading: () => { if (!leading) throw new LeadershipLostError("first"); } });
    await component.create(configMaps, configMap("first"));
    leading = false;
    await assert.rejects(component.create(configMaps, configMap("late")), LeadershipLostError);
    leadership.begin(permanentLeadership);
    await component.create(configMaps, configMap("second"));
    assert.deepEqual((await store.list(configMaps, "default")).items.map((item) => item.metadata.name), ["first", "second"]);
  } finally { await store.close(); }
});
