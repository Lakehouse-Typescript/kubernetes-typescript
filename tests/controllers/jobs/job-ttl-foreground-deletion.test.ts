import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { GarbageCollectorController } from "../../../src/cluster/garbage-collector.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const jobs = registry.getByPlural("jobs", "batch", "v1")!, pods = registry.getByPlural("pods")!;
const past = new Date(Date.now() - 120_000).toISOString();

const job = (conditions: Record<string, unknown>[], metadata: Partial<KubernetesObject["metadata"]> = {}): KubernetesObject => ({
  apiVersion: "batch/v1", kind: "Job", metadata: { name: "work", namespace: "ns", uid: "job-uid", generation: 1, ...metadata },
  spec: { ttlSecondsAfterFinished: 60, manualSelector: true, selector: { matchLabels: { app: "work" } },
    template: { metadata: { labels: { app: "work" } }, spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] } } },
  status: { conditions },
});
const complete = { type: "Complete", status: "True", reason: "CompletionsReached", message: "done", lastTransitionTime: past };

async function sync(store: MemoryObjectStore): Promise<KubernetesObject | undefined> {
  const errors: unknown[] = [];
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition): Promise<void>;
  };
  await controller.reconcile(jobs, pods);
  assert.deepEqual(errors, []);
  return store.get(jobs, "ns", "work");
}

test("an expired Job is marked for foreground deletion once", async () => {
  const store = new MemoryObjectStore();
  try {
    await store.create(jobs, job([complete], { finalizers: ["example.test/hold", "orphan"] }));
    const expired = await sync(store);
    assert.ok(expired?.metadata.deletionTimestamp);
    assert.equal(expired.metadata.deletionGracePeriodSeconds, 0);
    assert.equal(expired.metadata.generation, 2);
    assert.deepEqual(expired.metadata.finalizers, ["example.test/hold", "foregroundDeletion"]);
    assert.deepEqual(await sync(store), expired);
  } finally { await store.close(); }
});

test("the TTL also applies to a Job managed by another controller", async () => {
  const store = new MemoryObjectStore();
  try {
    const external = job([complete]);
    external.spec!.managedBy = "example.test/controller";
    await store.create(jobs, external);
    assert.deepEqual((await sync(store))?.metadata.finalizers, ["foregroundDeletion"]);
  } finally { await store.close(); }
});

test("a Job expires by its true terminal condition", async () => {
  const store = new MemoryObjectStore();
  try {
    await store.create(jobs, job([
      { ...complete, status: "False" },
      { type: "Failed", status: "True", reason: "BackoffLimitExceeded", message: "failed", lastTransitionTime: new Date().toISOString() },
    ]));
    const current = await sync(store);
    assert.ok(current);
    assert.equal(current.metadata.deletionTimestamp, undefined);
  } finally { await store.close(); }
});

test("an expired Job stays until the garbage collector has removed its Pods", { timeout: 30_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  const stop = new AbortController(), store = server.store, namespace = "default";
  const running: Promise<void>[] = [];
  const until = async (check: () => Promise<boolean>) => {
    for (let attempt = 0; attempt < 400; attempt++) {
      if (await check()) return;
      await delay(25);
    }
    assert.fail("condition was not reached");
  };
  await server.listen();
  try {
    await store.create(jobs, job([complete], { namespace }));
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "work-1", namespace, labels: { app: "work" }, finalizers: ["example.test/hold"],
      ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "work", uid: "job-uid", controller: true, blockOwnerDeletion: true }] },
    spec: { containers: [{ name: "work", image: "example" }] } });
    running.push(
      new GarbageCollectorController(store, server.registry, (resource, object) => server.updateObjectFromGarbageCollector(resource, object),
        (resource, object, policy) => server.deleteObjectFromGarbageCollector(resource, object, policy)).run(stop.signal),
      new JobController(store, server.registry, {
        deletePod: (resource, pod) => server.deleteObjectFromGarbageCollector(resource, pod, "Background"),
      }).run(stop.signal),
    );
    await until(async () => (await store.get(jobs, namespace, "work"))?.metadata.deletionTimestamp !== undefined &&
      (await store.get(pods, namespace, "work-1"))?.metadata.deletionTimestamp !== undefined);
    await delay(250);
    assert.deepEqual((await store.get(jobs, namespace, "work"))?.metadata.finalizers, ["foregroundDeletion"]);
    const held = (await store.get(pods, namespace, "work-1"))!;
    delete held.metadata.finalizers;
    await server.updateObjectFromGarbageCollector(pods, held);
    await until(async () => await store.get(pods, namespace, "work-1") === undefined && await store.get(jobs, namespace, "work") === undefined);
  } finally {
    stop.abort();
    await Promise.allSettled(running);
    await server.close();
    await store.close?.();
  }
});
