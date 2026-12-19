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
