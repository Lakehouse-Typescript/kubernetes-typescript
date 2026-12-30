import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { record } from "../../src/api/json.js";
import { oldestEmulationVersion } from "../../src/api/coordination.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { coordinatedCandidateIdentity, coordinationTime, CoordinatedLeaderElectionController, LeaseCandidateController } from "../../src/cluster/coordinated-leader-election.js";
import { LeaseLeaderElection } from "../../src/cluster/lease-leader-election.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../src/storage/object-store.js";
import { waitForAbort } from "../../src/storage/watch-loop.js";

async function eventually(check: () => boolean | Promise<boolean>, timeout = 5000): Promise<void> {
  const deadline = Date.now() + timeout;
  while (!(await check())) {
    if (Date.now() >= deadline) assert.fail("condition did not become true before timeout");
    await delay(20);
  }
}

test("lease election hands leadership to a waiting instance after expiry", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const errors: unknown[] = [], first = new AbortController(), second = new AbortController();
  const options = { namespace: "test", leaseName: "controller", leaseDurationSeconds: 1, renewDeadlineMs: 700,
    retryPeriodMs: 60, onError: (error: unknown) => errors.push(error) };
  const a = new LeaseLeaderElection(store, registry, { ...options, identity: "first" });
  const b = new LeaseLeaderElection(store, registry, { ...options, identity: "second" });
  const leaders: string[] = [];
  const work = (name: string) => async (signal: AbortSignal) => { leaders.push(name); await waitForAbort(signal, 60_000); };
  const firstRun = a.run(first.signal, work("first"));
  let secondRun: Promise<void> | undefined;
  try {
    await eventually(() => leaders.includes("first"));
    secondRun = b.run(second.signal, work("second"));
    await delay(100);
    assert.deepEqual(leaders, ["first"]);
    assert.match(a.metrics(), /leader_election_master_status\{name="controller"\} 1/);
    first.abort();
    await firstRun;
    await eventually(() => leaders.includes("second"));
    const lease = (await store.get(leases, "test", "controller"))!;
    assert.equal(lease.spec?.holderIdentity, "second");
    assert.equal(lease.spec?.leaseTransitions, 1);
    assert.deepEqual(errors, []);
  } finally { first.abort(); second.abort(); await Promise.all([firstRun, secondRun]); await store.close(); }
});

test("lease election validates configuration and returns immediately after an abort", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const base = { namespace: "test", leaseName: "controller", identity: "instance" };
  try {
    for (const options of [
      { ...base, namespace: " " },
      { ...base, leaseName: "" },
      { ...base, identity: "" },
      { ...base, identity: "bad/name", coordinated: { binaryVersion: "1.37.0", emulationVersion: "1.36.0" } },
      { ...base, leaseDurationSeconds: 1, renewDeadlineMs: 1_000 },
      { ...base, leaseDurationSeconds: 1, renewDeadlineMs: 700, retryPeriodMs: 600 },
    ]) assert.throws(() => new LeaseLeaderElection(store, registry, options));

    const election = new LeaseLeaderElection(store, registry, base);
    const stop = new AbortController();
    stop.abort();
    let workStarted = false;
    await election.run(stop.signal, async () => { workStarted = true; });
    assert.equal(workStarted, false);
  } finally { await store.close(); }
});

test("coordinated LeaseLeaderElection publishes its candidate and runs leader work", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const errors: unknown[] = [];
  const election = new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "leader-instance",
    leaseDurationSeconds: 2, renewDeadlineMs: 1_000, retryPeriodMs: 200,
    coordinated: { binaryVersion: "1.37.0", emulationVersion: "1.36.0" },
    onError: (error) => errors.push(error),
  });
  const coordinator = new CoordinatedLeaderElectionController(store, registry, async () => {}, (error) => errors.push(error));
  const candidateRun = coordinator.run(stop.signal);
  let workStarted = false;
  const electionRun = election.run(stop.signal, async (signal) => {
    workStarted = true;
    await waitForAbort(signal, 60_000);
  });
  try {
    await eventually(() => workStarted);
    const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
    assert.equal((await store.get(leases, "test", "controller"))?.spec?.holderIdentity, "leader-instance");
    assert.match(election.metrics(), /leader_election_master_status\{name="controller"\} 1/);
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await Promise.all([candidateRun, electionRun]);
    await store.close();
  }
});

test("lease election reports leader work errors and releases leadership on shutdown", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const errors: unknown[] = [];
  const election = new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "instance", leaseDurationSeconds: 1,
    renewDeadlineMs: 700, retryPeriodMs: 60,
    onError: (error) => { errors.push(error); stop.abort(); },
  });
  try {
    await election.run(stop.signal, async () => { throw new Error("leader task failed"); });
    assert.equal(errors.length, 1);
    assert.match(String(errors[0]), /leader task failed/);
    assert.match(election.metrics(), /leader_election_master_status\{name="controller"\} 0/);
  } finally { stop.abort(); await store.close(); }
});

test("lease election reports a transient storage failure and continues", async (context) => {
  const registry = new ResourceRegistry(), stop = new AbortController();
  const errors: unknown[][] = [];
  let reads = 0;
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  const store = {
    async get() {
      if (reads++ === 0) throw new Error("temporary storage failure");
      return undefined;
    },
    async create(_resource: ResourceDefinition, lease: KubernetesObject) {
      return lease;
    },
  } as unknown as ObjectStore;
  const election = new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "instance", retryPeriodMs: 5,
  });

  await election.run(stop.signal, async () => { stop.abort(); });

  assert.equal(reads, 2);
  assert.equal(errors.length, 1);
  assert.equal(errors[0]?.[0], "leader election failed");
  assert.match(String(errors[0]?.[1]), /temporary storage failure/);
});

test("lease renewal deadline aborts active leader work", { timeout: 5_000 }, async () => {
  const registry = new ResourceRegistry(), stop = new AbortController();
  const objects = new Map<string, KubernetesObject>();
  const key = (resource: ResourceDefinition, namespace: string | undefined, name: string | undefined) =>
    `${resource.plural}/${namespace ?? ""}/${name ?? ""}`;
  let workStarted = false;
  let signalLeaderStopped: (() => void) | undefined;
  const leaderStopped = new Promise<void>((resolve) => { signalLeaderStopped = resolve; });
  const store = {
    async get(resource: ResourceDefinition, namespace?: string, name?: string) {
      const object = objects.get(key(resource, namespace, name));
      return object === undefined ? undefined : structuredClone(object);
    },
    async create(resource: ResourceDefinition, object: KubernetesObject) {
      const stored = { ...object, metadata: { ...object.metadata, resourceVersion: "1" } };
      objects.set(key(resource, stored.metadata.namespace, stored.metadata.name), stored);
      return structuredClone(stored);
    },
    async update(resource: ResourceDefinition, object: KubernetesObject) {
      if (resource.plural === "leases") await delay(50);
      const stored = { ...object, metadata: { ...object.metadata, resourceVersion: "2" } };
      objects.set(key(resource, stored.metadata.namespace, stored.metadata.name), stored);
      return structuredClone(stored);
    },
  } as unknown as ObjectStore;
  const election = new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "instance", leaseDurationSeconds: 1,
    renewDeadlineMs: 20, retryPeriodMs: 5,
  });
  const run = election.run(stop.signal, async (signal) => {
    workStarted = true;
    signal.addEventListener("abort", () => signalLeaderStopped?.(), { once: true });
    await waitForAbort(signal, 60_000);
  });
  try {
    await Promise.race([leaderStopped, delay(1_000).then(() => assert.fail("leader work was not stopped by its renewal deadline"))]);
    assert.equal(workStarted, true);
  } finally {
    stop.abort();
    await run;
  }
});

test("completed leader work restarts on a later successful renewal", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  let workRuns = 0;
  const election = new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "instance", leaseDurationSeconds: 1,
    renewDeadlineMs: 700, retryPeriodMs: 5,
  });

  try {
    await election.run(stop.signal, async () => {
      workRuns += 1;
      if (workRuns === 2) stop.abort();
    });
    assert.equal(workRuns, 2);
  } finally {
    stop.abort();
    await store.close();
  }
});

test("lease renewal recovers from stale writes and treats create conflicts as another holder", async () => {
  const registry = new ResourceRegistry();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const lease: KubernetesObject = {
    apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "controller", namespace: "test", uid: "lease", resourceVersion: "7" },
    spec: {
      holderIdentity: "instance", leaseDurationSeconds: 15, acquireTime: "2026-12-20T00:00:00.000Z",
      renewTime: new Date().toISOString(), leaseTransitions: 4,
    },
  };
  let updateCalls = 0;
  let current = { ...structuredClone(lease), metadata: { ...lease.metadata, resourceVersion: "8" } };
  const expectedVersions: Array<string | undefined> = [];
  const store = {
    async get() { return structuredClone(current); },
    async update(_resource: ResourceDefinition, object: KubernetesObject, expected?: string) {
      updateCalls++;
      expectedVersions.push(expected);
      if (updateCalls === 1) throw new ApiError("Conflict", "cached lease is stale");
      current = { ...structuredClone(object), metadata: { ...object.metadata, resourceVersion: "9" } };
      return structuredClone(current);
    },
  } as unknown as ObjectStore;
  const election = new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "instance",
  });
  const state = election as unknown as {
    cachedLease: KubernetesObject | undefined;
    observedHolder: string | undefined;
    observedLeaseTime: number;
    tryAcquireOrRenew(resource: ResourceDefinition): Promise<string>;
  };
  state.cachedLease = structuredClone(lease);
  state.observedHolder = "instance";
  state.observedLeaseTime = performance.now();

  assert.equal(await state.tryAcquireOrRenew(leases), "renewed");
  assert.deepEqual(expectedVersions, ["7", "8"]);
  assert.equal(record(current.spec)?.acquireTime, "2026-12-20T00:00:00.000Z");
  assert.equal(record(current.spec)?.leaseTransitions, 4);

  for (const reason of ["AlreadyExists", "Conflict"] as const) {
    const racingStore = {
      async get() { return undefined; },
      async create() { throw new ApiError(reason, "lease was created concurrently"); },
    } as unknown as ObjectStore;
    const racingElection = new LeaseLeaderElection(racingStore, registry, {
      namespace: "test", leaseName: "controller", identity: "instance",
    }) as unknown as { tryAcquireOrRenew(resource: ResourceDefinition): Promise<string> };
    assert.equal(await racingElection.tryAcquireOrRenew(leases), "held-by-another-instance");
  }
});

test("lease acquisition requires the Lease API and propagates non-conflict storage errors", async () => {
  const registry = new ResourceRegistry();
  const missingStore = new MemoryObjectStore();
  const missingRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  const missingApiElection = new LeaseLeaderElection(missingStore, missingRegistry, {
    namespace: "test", leaseName: "controller", identity: "instance",
  });
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1");
  assert.ok(leases);
  const failure = new ApiError("ServiceUnavailable", "etcd is unavailable");
  const failingStore = {
    async get() { return undefined; },
    async create() { throw failure; },
  } as unknown as ObjectStore;
  const failingElection = new LeaseLeaderElection(failingStore, registry, {
    namespace: "test", leaseName: "controller", identity: "instance",
  }) as unknown as { tryAcquireOrRenew(resource: ResourceDefinition): Promise<string> };

  try {
    await assert.rejects(missingApiElection.run(new AbortController().signal, async () => {}), /Lease API is required/);
    await assert.rejects(failingElection.tryAcquireOrRenew(leases), (error: unknown) => error === failure);
  } finally {
    await missingStore.close();
  }
});

test("lease takeover increments transitions and replaces malformed lease specs", async () => {
  const registry = new ResourceRegistry();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1");
  assert.ok(leases);
  const store = new MemoryObjectStore();
  const current = await store.create(leases, {
    apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "controller", namespace: "test" },
    spec: { holderIdentity: "previous", leaseDurationSeconds: 15, acquireTime: "old", leaseTransitions: 4 },
  });
  const election = new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "instance",
  }) as unknown as {
    observedLeaseTime: number;
    rememberLease(lease: KubernetesObject): void;
    tryAcquireOrRenew(resource: ResourceDefinition): Promise<string>;
  };

  const malformedStore = {
    async get() {
      return {
        apiVersion: "coordination.k8s.io/v1", kind: "Lease",
        metadata: { name: "controller", namespace: "test", resourceVersion: "1" }, spec: "invalid",
      } as unknown as KubernetesObject;
    },
    async update(_resource: ResourceDefinition, object: KubernetesObject) { return object; },
  } as unknown as ObjectStore;
  const malformedElection = new LeaseLeaderElection(malformedStore, registry, {
    namespace: "test", leaseName: "controller", identity: "instance",
  }) as unknown as { tryAcquireOrRenew(resource: ResourceDefinition): Promise<string> };

  try {
    election.rememberLease(current);
    election.observedLeaseTime = performance.now() - 16_000;
    assert.equal(await election.tryAcquireOrRenew(leases), "renewed");
    assert.equal((await store.get(leases, "test", "controller"))?.spec?.leaseTransitions, 5);

    const renewed = (await store.get(leases, "test", "controller"))!;
    const displaced = await store.update(leases, {
      ...renewed,
      spec: { ...renewed.spec, holderIdentity: "previous", leaseTransitions: "invalid" },
    }, renewed.metadata.resourceVersion);
    election.rememberLease(displaced);
    election.observedLeaseTime = performance.now() - 16_000;
    assert.equal(await election.tryAcquireOrRenew(leases), "renewed");
    assert.equal((await store.get(leases, "test", "controller"))?.spec?.leaseTransitions, 1);
    assert.equal(await malformedElection.tryAcquireOrRenew(leases), "renewed");
  } finally {
    await store.close();
  }
});

test("coordinated election chooses the oldest candidate and signals a preferred holder", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const controller = new CoordinatedLeaderElectionController(store, registry, async (resource, candidate) => {
    await store.delete(resource, candidate.metadata.namespace, candidate.metadata.name!, candidate.metadata.resourceVersion);
  });
  const reconcile = (controller as unknown as {
    reconcile(leases: ResourceDefinition, candidates: ResourceDefinition, namespace: string, name: string, group: KubernetesObject[]): Promise<void>;
  }).reconcile.bind(controller);
  const create = (name: string, version: string, renewTime = coordinationTime()) => store.create(candidates, {
    apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate", metadata: { name, namespace: "test" },
    spec: { leaseName: "controller", binaryVersion: version, emulationVersion: version, strategy: oldestEmulationVersion, renewTime },
  });
  const group = async () => (await store.list(candidates, "test")).items;
  try {
    await create("new", "1.37.0");
    await create("old", "1.36.0");
    await reconcile(leases, candidates, "test", "controller", await group());
    let lease = (await store.get(leases, "test", "controller"))!;
    assert.equal(lease.spec?.holderIdentity, "old");
    assert.equal(lease.spec?.strategy, oldestEmulationVersion);
    lease = await store.update(leases, { ...lease, spec: { ...lease.spec, holderIdentity: "new" } });
    await reconcile(leases, candidates, "test", "controller", await group());
    lease = (await store.get(leases, "test", "controller"))!;
    assert.equal(lease.spec?.preferredHolder, "old");
    await store.update(leases, { ...lease, spec: { ...lease.spec, renewTime: coordinationTime(Date.now() - 10_000) } });
    await reconcile(leases, candidates, "test", "controller", await group());
    lease = (await store.get(leases, "test", "controller"))!;
    assert.equal(lease.spec?.holderIdentity, "old");
    assert.equal(lease.spec?.preferredHolder, undefined);
  } finally { await store.close(); }
});

test("coordinated election rejects candidates that disagree on a strategy", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const controller = new CoordinatedLeaderElectionController(store, registry, async () => {});
  const reconcile = (controller as unknown as {
    reconcile(leases: ResourceDefinition, candidates: ResourceDefinition, namespace: string, name: string, group: KubernetesObject[]): Promise<void>;
  }).reconcile.bind(controller);
  const now = coordinationTime();

  try {
    const first = await store.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
      metadata: { name: "first", namespace: "test" },
      spec: { leaseName: "controller", binaryVersion: "1.37.0", strategy: "alpha", renewTime: now },
    });
    const second = await store.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
      metadata: { name: "second", namespace: "test" },
      spec: { leaseName: "controller", binaryVersion: "1.37.0", strategy: "beta", renewTime: now },
    });

    await assert.rejects(reconcile(leases, candidates, "test", "controller", [first, second]),
      /same binary version specify different strategies/);
  } finally { await store.close(); }
});

test("coordinated election handles malformed timestamps and incomplete versions", async () => {
  const registry = new ResourceRegistry();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const reconcileWith = (store: MemoryObjectStore) => {
    const controller = new CoordinatedLeaderElectionController(store, registry, async () => {});
    return (controller as unknown as {
      reconcile(leases: ResourceDefinition, candidates: ResourceDefinition, namespace: string, name: string, group: KubernetesObject[]): Promise<void>;
    }).reconcile.bind(controller);
  };
  const malformedStore = new MemoryObjectStore();
  const incompleteStore = new MemoryObjectStore();
  const unacknowledgedStore = new MemoryObjectStore();
  const invalidStrategyStore = new MemoryObjectStore();

  try {
    const reconcileMalformed = reconcileWith(malformedStore);
    const malformed = await malformedStore.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
      metadata: { name: "malformed", namespace: "test" },
      spec: { leaseName: "controller", renewTime: "2026-99-99T99:99:99Z", pingTime: "invalid" },
    });
    await reconcileMalformed(leases, candidates, "test", "controller", [malformed]);
    let current = (await malformedStore.get(candidates, "test", "malformed"))!;
    assert.equal(typeof current.spec?.pingTime, "string");
    assert.equal(await malformedStore.get(leases, "test", "controller"), undefined);
    await reconcileMalformed(leases, candidates, "test", "controller", [current]);
    assert.equal(await malformedStore.get(leases, "test", "controller"), undefined);

    const oldTimestamp = new Date(Date.now() - 10_000).toISOString().replace(/\.\d{3}Z$/, "Z");
    current = await malformedStore.update(candidates, {
      ...current, spec: { ...current.spec, pingTime: oldTimestamp, renewTime: oldTimestamp },
    }, current.metadata.resourceVersion);
    await reconcileMalformed(leases, candidates, "test", "controller", [current]);
    assert.notEqual((await malformedStore.get(candidates, "test", "malformed"))?.spec?.pingTime, oldTimestamp);

    const reconcileIncomplete = reconcileWith(incompleteStore);
    const incomplete = await incompleteStore.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
      metadata: { name: "incomplete", namespace: "test" },
      spec: { leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "invalid", strategy: oldestEmulationVersion,
        renewTime: coordinationTime() },
    });
    await reconcileIncomplete(leases, candidates, "test", "controller", [incomplete]);
    assert.equal(await incompleteStore.get(leases, "test", "controller"), undefined);

    const reconcileUnacknowledged = reconcileWith(unacknowledgedStore);
    const unacknowledged = await unacknowledgedStore.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
      metadata: { name: "unacknowledged", namespace: "test" },
      spec: { leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "1.36.0",
        strategy: oldestEmulationVersion, pingTime: new Date(Date.now() - 20_000).toISOString().replace(/\.\d{3}Z$/, "Z"),
        renewTime: new Date(Date.now() - 30_000).toISOString().replace(/\.\d{3}Z$/, "Z") },
    });
    await reconcileUnacknowledged(leases, candidates, "test", "controller", [unacknowledged]);
    assert.equal(await unacknowledgedStore.get(leases, "test", "controller"), undefined);
    const reconcileInvalidStrategy = reconcileWith(invalidStrategyStore);
    const invalidStrategy = await invalidStrategyStore.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
      metadata: { name: "invalid-strategy", namespace: "test" },
      spec: { leaseName: "controller", binaryVersion: 1.37, emulationVersion: 1.36, strategy: 17, renewTime: coordinationTime() },
    });
    await reconcileInvalidStrategy(leases, candidates, "test", "controller", [invalidStrategy]);
    const lease = (await invalidStrategyStore.get(leases, "test", "controller"))!;
    assert.equal(lease.spec?.strategy, "");
    assert.equal(lease.spec?.holderIdentity, undefined);
  } finally {
    await Promise.all([malformedStore.close(), incompleteStore.close(), unacknowledgedStore.close(), invalidStrategyStore.close()]);
  }
});

test("coordinated election breaks equal-version ties by candidate creation time", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const controller = new CoordinatedLeaderElectionController(store, registry, async () => {});
  const reconcile = (controller as unknown as {
    reconcile(leases: ResourceDefinition, candidates: ResourceDefinition, namespace: string, name: string, group: KubernetesObject[]): Promise<void>;
  }).reconcile.bind(controller);
  const candidate = (name: string, created: string) => store.create(candidates, {
    apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
    metadata: { name, namespace: "test", creationTimestamp: created },
    spec: { leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "1.36.0",
      strategy: oldestEmulationVersion, renewTime: coordinationTime() },
  });

  try {
    const newer = await candidate("newer", "2026-12-22T12:00:00Z");
    const older = await candidate("older", "2026-12-22T11:00:00Z");
    await reconcile(leases, candidates, "test", "controller", [newer, older]);
    assert.equal((await store.get(leases, "test", "controller"))?.spec?.holderIdentity, "older");
  } finally { await store.close(); }
});

test("lease candidate recovery reports missing APIs and conflicting lease names", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const missingRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  const missing = new LeaseCandidateController(store, missingRegistry, {
    namespace: "test", name: "candidate", leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "1.36.0",
  });
  const stop = new AbortController(), errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });

  try {
    await assert.rejects(missing.run(stop.signal), /LeaseCandidate API is required/);
    await store.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
      metadata: { name: "candidate", namespace: "test" },
      spec: { leaseName: "another-controller" },
    });
    const controller = new LeaseCandidateController(store, registry, {
      namespace: "test", name: "candidate", leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "1.36.0",
    });
    const run = controller.run(stop.signal);
    try {
      await eventually(() => errors.some((args) => String(args[0]).includes("LeaseCandidate reconciliation failed")));
    } finally {
      stop.abort();
      await run;
    }
    assert.match(String(errors[0]?.[1]), /already used for another Lease/);
  } finally {
    stop.abort();
    await store.close();
  }
});

test("lease candidate renews after its periodic interval", async (context) => {
  // The store skips unchanged writes. Advance the renewal timestamp along with its timer.
  context.mock.timers.enable({ apis: ["setTimeout", "Date"], now: Date.UTC(2026, 0, 1) });
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  let signalCreated: (() => void) | undefined;
  const created = new Promise<void>((resolve) => { signalCreated = resolve; });
  const originalCreate = store.create.bind(store);
  store.create = async (...args) => {
    const result = await originalCreate(...args);
    signalCreated?.();
    return result;
  };
  const controller = new LeaseCandidateController(store, registry, {
    namespace: "test", name: "candidate", leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "1.36.0",
  });
  const run = controller.run(stop.signal);

  try {
    await created;
    context.mock.timers.tick(5 * 60_000);
    for (let attempt = 0; attempt < 10; attempt++) {
      await new Promise<void>((resolve) => setImmediate(resolve));
      if ((await store.get(candidates, "test", "candidate"))?.metadata.resourceVersion !== "1") break;
    }
    const renewed = await store.get(candidates, "test", "candidate");
    assert.notEqual(renewed?.metadata.resourceVersion, "1");
    assert.equal(renewed?.spec?.renewTime, "2026-01-01T00:05:00.000000Z");
  } finally {
    stop.abort();
    await run;
    await store.close();
    context.mock.timers.reset();
  }
});

test("coordinated election handles incomplete watch entries and retries controller discovery", async (context) => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const missingRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  const missing = new CoordinatedLeaderElectionController(store, missingRegistry, async () => {});
  const stop = new AbortController(), errors: unknown[][] = [];
  let listCalls = 0;
  const originalList = store.list.bind(store);
  store.list = async (...args) => {
    if (++listCalls === 2) throw new Error("temporary election list failure");
    return originalList(...args);
  };
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });

  try {
    await assert.rejects(missing.run(stop.signal), /coordination APIs are required/);
    await store.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate", metadata: { name: "unscoped" },
      spec: { leaseName: "controller", renewTime: coordinationTime() },
    });
    await store.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate", metadata: { name: "empty-namespace", namespace: "" },
      spec: { leaseName: "controller", renewTime: coordinationTime() },
    });
    await store.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate", metadata: { name: "invalid-lease", namespace: "test" },
      spec: { leaseName: "" },
    });
    await store.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate", metadata: { name: "waiting", namespace: "test" },
      spec: { leaseName: "controller", pingTime: coordinationTime() },
    });

    const controller = new CoordinatedLeaderElectionController(store, registry, async () => {});
    const run = controller.run(stop.signal);
    try {
      await eventually(() => errors.some((args) => String(args[0]).includes("coordinated leader election failed")));
      assert.match(String(errors[0]?.[1]), /temporary election list failure/);

      await store.create(candidates, {
        apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
        metadata: { name: "active", namespace: "test" },
        spec: { leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "1.36.0", strategy: "test",
          renewTime: coordinationTime() },
      });
      await eventually(async () => (await store.get(leases, "test", "controller")) !== undefined);
      await store.create(leases, {
        apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "unrelated", namespace: "test" }, spec: {},
      });
      await store.create(leases, {
        apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "unscoped" }, spec: {},
      });
      await store.create(leases, {
        apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "untracked", namespace: "other" }, spec: {},
      });
      const currentLease = (await store.get(leases, "test", "controller"))!;
      const beforeLeaseEvent = listCalls;
      await store.update(leases, { ...currentLease, spec: { ...currentLease.spec, renewTime: coordinationTime() } });
      await eventually(() => listCalls > beforeLeaseEvent);
      await delay(5_100);
    } finally {
      stop.abort();
      await run;
    }
  } finally {
    stop.abort();
    await store.close();
  }
});

test("coordinated election skips queued work after shutdown", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  await store.create(candidates, {
    apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate", metadata: { name: "active", namespace: "test" },
    spec: { leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "1.36.0", strategy: "test",
      renewTime: coordinationTime() },
  });
  const originalList = store.list.bind(store);
  let namespaceLists = 0;
  store.list = async (...args) => {
    const result = await originalList(...args);
    if (args[1] === "test") {
      namespaceLists++;
      stop.abort();
    }
    return result;
  };
  const controller = new CoordinatedLeaderElectionController(store, registry, async () => {});

  try {
    await controller.run(stop.signal);
    assert.equal(namespaceLists, 1);
  } finally {
    stop.abort();
    await store.close();
  }
});

test("coordinated election reconciles a namespace when a tracked Lease changes", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  await store.create(candidates, {
    apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
    metadata: { name: "candidate", namespace: "test" },
    spec: { leaseName: "controller", pingTime: coordinationTime() },
  });
  let namespaceLists = 0;
  const originalList = store.list.bind(store);
  store.list = async (...args) => {
    if (args[1] === "test") namespaceLists++;
    return originalList(...args);
  };
  const controller = new CoordinatedLeaderElectionController(store, registry, async () => {});
  const state = controller as unknown as { candidates: Map<string, Map<string, string>> };
  const run = controller.run(stop.signal);

  try {
    await eventually(() => state.candidates.get("test")?.get("candidate") === "controller");
    await store.create(leases, {
      apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "controller", namespace: "test" }, spec: {},
    });
    await eventually(() => namespaceLists > 0);
  } finally {
    stop.abort();
    await run;
    await store.close();
  }
});

test("coordinated candidate cleanup skips live entries and stops after cancellation", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const deleted: string[] = [];
  for (const [name, renewTime] of [
    ["a-live", coordinationTime()],
    ["b-expired", coordinationTime(Date.now() - 31 * 60_000)],
    ["c-expired", coordinationTime(Date.now() - 31 * 60_000)],
  ]) {
    await store.create(candidates, {
      apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate", metadata: { name, namespace: "test" },
      spec: { leaseName: "controller", binaryVersion: "1.37.0", emulationVersion: "1.36.0", strategy: "test", renewTime },
    });
  }
  const controller = new CoordinatedLeaderElectionController(store, registry, async (resource, candidate) => {
    const name = candidate.metadata.name!;
    deleted.push(name);
    await store.delete(resource, candidate.metadata.namespace, name, candidate.metadata.resourceVersion);
    if (name === "b-expired") stop.abort();
  });

  try {
    await controller.run(stop.signal);
    assert.deepEqual(deleted, ["b-expired"]);
  } finally {
    stop.abort();
    await store.close();
  }
});

test("coordinated lease renewals yield to a preferred successor and repair sparse leases", async () => {
  const registry = new ResourceRegistry();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1");
  assert.ok(leases);
  const missingStore = new MemoryObjectStore();
  const preferredStore = new MemoryObjectStore();
  const sparseStore = new MemoryObjectStore();
  const completeStore = new MemoryObjectStore();
  const electionFor = (store: ObjectStore) => new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "instance",
    coordinated: { binaryVersion: "1.37.0", emulationVersion: "1.36.0" },
  }) as unknown as { tryCoordinatedRenew(resource: ResourceDefinition): Promise<string> };

  try {
    assert.equal(await electionFor(missingStore).tryCoordinatedRenew(leases), "held-by-another-instance");

    await preferredStore.create(leases, {
      apiVersion: "coordination.k8s.io/v1", kind: "Lease",
      metadata: { name: "controller", namespace: "test" },
      spec: { holderIdentity: "instance", leaseDurationSeconds: 15, preferredHolder: "successor" },
    });
    assert.equal(await electionFor(preferredStore).tryCoordinatedRenew(leases), "held-by-another-instance");

    await sparseStore.create(leases, {
      apiVersion: "coordination.k8s.io/v1", kind: "Lease",
      metadata: { name: "controller", namespace: "test" },
      spec: { holderIdentity: "instance", leaseDurationSeconds: 15, preferredHolder: "", acquireTime: 123, leaseTransitions: "invalid" },
    });
    assert.equal(await electionFor(sparseStore).tryCoordinatedRenew(leases), "renewed");
    const repaired = record((await sparseStore.get(leases, "test", "controller"))?.spec);
    assert.equal(typeof repaired?.acquireTime, "string");
    assert.notEqual(repaired?.acquireTime, 123);
    assert.equal(repaired?.leaseTransitions, 0);
    await completeStore.create(leases, {
      apiVersion: "coordination.k8s.io/v1", kind: "Lease",
      metadata: { name: "controller", namespace: "test" },
      spec: { holderIdentity: "instance", leaseDurationSeconds: 15, acquireTime: "preserve", leaseTransitions: 7 },
    });
    assert.equal(await electionFor(completeStore).tryCoordinatedRenew(leases), "renewed");
    const renewed = record((await completeStore.get(leases, "test", "controller"))?.spec);
    assert.equal(renewed?.acquireTime, "preserve");
    assert.equal(renewed?.leaseTransitions, 7);
  } finally {
    await Promise.all([missingStore.close(), preferredStore.close(), sparseStore.close(), completeStore.close()]);
  }
});

test("coordinated candidates acknowledge pings before election", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const stop = new AbortController(), errors: unknown[] = [];
  const name = coordinatedCandidateIdentity("instance", "scheduler");
  assert.equal(name, "instance_scheduler");
  assert.match(coordinatedCandidateIdentity("invalid/name", "scheduler"), /^candidate_[a-f0-9]{64}$/);
  const candidate = new LeaseCandidateController(store, registry, { namespace: "test", name, leaseName: "controller",
    binaryVersion: "1.37.0", emulationVersion: "1.36.0", onError: (error) => errors.push(error) });
  const controller = new CoordinatedLeaderElectionController(store, registry, async () => {});
  const reconcile = (controller as unknown as {
    reconcile(leases: ResourceDefinition, candidates: ResourceDefinition, namespace: string, name: string, group: KubernetesObject[]): Promise<void>;
  }).reconcile.bind(controller);
  const run = candidate.run(stop.signal);
  try {
    await eventually(async () => (await store.get(candidates, "test", name)) !== undefined);
    let current = (await store.get(candidates, "test", name))!;
    current = await store.update(candidates, { ...current, spec: { ...current.spec, renewTime: coordinationTime(Date.now() - 10_000) } });
    await reconcile(leases, candidates, "test", "controller", [current]);
    assert.equal(await store.get(leases, "test", "controller"), undefined);
    await eventually(async () => {
      const value = await store.get(candidates, "test", name);
      return typeof value?.spec?.pingTime === "string" && String(value.spec.renewTime) >= String(value.spec.pingTime);
    });
    current = (await store.get(candidates, "test", name))!;
    await reconcile(leases, candidates, "test", "controller", [current]);
    assert.equal((await store.get(leases, "test", "controller"))?.spec?.holderIdentity, name);
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await run; await store.close(); }
});

test("lease health reports only stale leases held by this instance", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const election = new LeaseLeaderElection(store, registry, { namespace: "test", leaseName: "controller", identity: "instance",
    leaseDurationSeconds: 1, renewDeadlineMs: 700, retryPeriodMs: 60 });
  const internal = election as unknown as { observedHolder: string | undefined; observedLeaseTime: number };
  try {
    assert.equal(election.healthError(0), undefined);
    internal.observedHolder = "instance";
    internal.observedLeaseTime = performance.now();
    assert.equal(election.healthError(0), undefined);
    internal.observedLeaseTime = performance.now() - 10_000;
    assert.equal(election.healthError(0), "failed election to renew leadership on lease controller");
  } finally {
    await store.close();
  }
});

test("lease expiry rejects missing or malformed holders and durations", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const election = new LeaseLeaderElection(store, registry, {
    namespace: "test", leaseName: "controller", identity: "instance",
  }) as unknown as {
    observedLeaseTime: number;
    leaseHasExpired(spec: Record<string, unknown> | undefined): boolean;
  };
  const valid = { holderIdentity: "instance", leaseDurationSeconds: 15 };

  try {
    election.observedLeaseTime = performance.now();
    assert.equal(election.leaseHasExpired(undefined), true);
    assert.equal(election.leaseHasExpired({ leaseDurationSeconds: 15 }), true);
    assert.equal(election.leaseHasExpired({ ...valid, holderIdentity: "" }), true);
    assert.equal(election.leaseHasExpired({ ...valid, leaseDurationSeconds: "15" }), true);
    assert.equal(election.leaseHasExpired({ ...valid, leaseDurationSeconds: 1.5 }), true);
    assert.equal(election.leaseHasExpired({ ...valid, leaseDurationSeconds: 0 }), true);
    assert.equal(election.leaseHasExpired(valid), false);

    election.observedLeaseTime = performance.now() - 16_000;
    assert.equal(election.leaseHasExpired(valid), true);
  } finally {
    await store.close();
  }
});

test("coordinated election watches candidates, recreates deleted entries and collects expired ones", { timeout: 15_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const leases = registry.getByPlural("leases", "coordination.k8s.io", "v1")!;
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const errors: unknown[] = [], onError = (error: unknown) => { errors.push(error); };
  await store.create(candidates, { apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
    metadata: { name: "expired", namespace: "test" }, spec: { leaseName: "controller", renewTime: coordinationTime(Date.now() - 31 * 60_000) } });
  const election = new CoordinatedLeaderElectionController(store, registry, async (resource, candidate) => {
    await store.delete(resource, candidate.metadata.namespace, candidate.metadata.name!, candidate.metadata.resourceVersion);
  }, onError);
  const candidate = new LeaseCandidateController(store, registry, { namespace: "test", name: "old", leaseName: "controller",
    binaryVersion: "1.36.0", emulationVersion: "1.36.0", onError });
  const tasks = [election.run(stop.signal), candidate.run(stop.signal)];
  try {
    await eventually(async () => (await store.get(leases, "test", "controller"))?.spec?.holderIdentity === "old");
    await eventually(async () => (await store.get(candidates, "test", "expired")) === undefined);
    const original = (await store.get(candidates, "test", "old"))!;
    await store.delete(candidates, "test", "old", original.metadata.resourceVersion);
    await eventually(async () => {
      const current = await store.get(candidates, "test", "old");
      return current !== undefined && current.metadata.uid !== original.metadata.uid;
    });
    assert.deepEqual(errors, []);
  } finally { stop.abort(); await Promise.all(tasks); await store.close(); }
});

test("coordinated election skips expired candidates without names", { timeout: 5_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const candidates = registry.getByPlural("leasecandidates", "coordination.k8s.io", "v1beta1")!;
  const malformed: KubernetesObject = { apiVersion: "coordination.k8s.io/v1beta1", kind: "LeaseCandidate",
    metadata: { namespace: "test" }, spec: { renewTime: coordinationTime(Date.now() - 31 * 60_000) } };
  const originalList = store.list.bind(store);
  store.list = async (resource, namespace) => {
    const listed = await originalList(resource, namespace);
    return resource === candidates ? { ...listed, items: [malformed] } : listed;
  };
  let deleteCalls = 0;
  const election = new CoordinatedLeaderElectionController(store, registry, async () => { deleteCalls++; });
  const running = election.run(stop.signal);
  try {
    await new Promise<void>((resolve) => setTimeout(resolve, 20));
    assert.equal(deleteCalls, 0);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});
