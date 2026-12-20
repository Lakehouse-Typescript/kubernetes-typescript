import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { oldestEmulationVersion } from "../src/api/coordination.js";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { coordinatedCandidateIdentity, coordinationTime, CoordinatedLeaderElectionController, LeaseCandidateController } from "../src/cluster/coordinated-leader-election.js";
import { LeaseLeaderElection } from "../src/cluster/lease-leader-election.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";
import { waitForAbort } from "../src/storage/watch-loop.js";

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
