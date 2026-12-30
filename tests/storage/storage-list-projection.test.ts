import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../src/storage/etcd-v3-object-store.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { projectStoreObject, type ObjectStore } from "../../src/storage/object-store.js";
import { ReadCachingObjectStore } from "../../src/storage/read-caching-object-store.js";
import { FakeEtcdGateway } from "../helpers/fake-etcd-gateway.js";

const pods = new ResourceRegistry().getByPlural("pods")!;

function pod(namespace: string, name: string): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { namespace, name, uid: namespace + "/" + name, labels: { app: "web" } },
    spec: { nodeName: "node-1", containers: [{ name: "web", image: "example" }] },
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
  };
}

async function checkProjection(store: ObjectStore): Promise<void> {
  for (const [namespace, name] of [["z", "a"], ["a", "z"], ["a", "a"]]) {
    await store.create(pods, pod(namespace!, name!));
  }
  const full = await store.list(pods);
  const projected = await store.list(pods, undefined, {
    metadataFields: ["uid", "labels"], specFields: ["nodeName"], statusFields: ["phase", "conditions"],
  });
  assert.equal(projected.revision, full.revision);
  assert.deepEqual(projected.items.map((item) => item.metadata.uid), ["a/a", "a/z", "z/a"]);
  assert.deepEqual(projected.items[0], {
    apiVersion: "v1", kind: "Pod", metadata: { uid: "a/a", labels: { app: "web" } },
    spec: { nodeName: "node-1" },
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] },
  });
  projected.items[0]!.metadata.labels!.app = "changed";
  (projected.items[0]!.status!.conditions as Array<{ status: string }>)[0]!.status = "False";
  const original = (await store.get(pods, "a", "a"))!;
  assert.equal(original.metadata.labels?.app, "web");
  assert.deepEqual(original.status?.conditions, [{ type: "Ready", status: "True" }]);
  assert.ok(original.spec);
  const projectedGet = (await store.get(pods, "a", "a", { projection: {
    metadataFields: ["uid", "labels", "resourceVersion"], specFields: ["containers"], statusFields: ["phase", "conditions"],
  } }))!;
  assert.deepEqual(projectedGet, { apiVersion: "v1", kind: "Pod", metadata: {
    uid: "a/a", labels: { app: "web" }, resourceVersion: original.metadata.resourceVersion,
  }, spec: { containers: [{ name: "web", image: "example" }] }, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
  projectedGet.metadata.labels!.app = "changed";
  (projectedGet.spec!.containers as Array<{ image: string }>)[0]!.image = "changed";
  (projectedGet.status!.conditions as Array<{ status: string }>)[0]!.status = "False";
  assert.deepEqual(await store.get(pods, "a", "a"), original);
  assert.equal(await store.get(pods, "a", "missing", { projection: { metadataFields: ["uid"] } }), undefined);
  assert.equal((await store.list(pods, "z", { metadataFields: ["name"] })).items[0]?.status, undefined);
  const [nodesOnly, containersOnly] = await Promise.all([
    store.list(pods, "a", { metadataFields: ["name"], specFields: ["nodeName"] }, { podNodeName: "node-1" }),
    store.list(pods, "a", { metadataFields: ["name"], specFields: ["containers"] }, { podNodeName: "node-1" }),
  ]);
  assert.deepEqual(nodesOnly.items[0]?.spec, { nodeName: "node-1" });
  assert.deepEqual(containersOnly.items[0]?.spec, { containers: [{ name: "web", image: "example" }] });
}

test("memory and cached lists project independent snapshots", async () => {
  for (const cached of [false, true]) {
    const backing = new MemoryObjectStore();
    const store = cached ? new ReadCachingObjectStore(backing) : backing;
    try { await checkProjection(store); }
    finally {
      await store.close();
      if (cached) await backing.close();
    }
  }
});

test("etcd projected lists preserve ordering and full stored objects", async () => {
  const gateway = new FakeEtcdGateway();
  const endpoint = await gateway.listen();
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint], compactionIntervalMs: 0 });
  try { await checkProjection(store); }
  finally { await store.close(); await gateway.close(); }
});

test("projected objects preserve shared and special values in independent copies", () => {
  const shared = { value: "original" };
  const cycle: Record<string, unknown> = { shared };
  cycle.self = cycle;
  const source: KubernetesObject = { ...pod("ns", "p"), spec: { shared, cycle, date: new Date(1234) },
    status: { shared } };
  const copy = projectStoreObject(source, { metadataFields: ["name"], specFields: ["shared", "cycle", "date"], statusFields: ["shared"] });
  const copiedShared = copy.spec!.shared as typeof shared;
  const copiedCycle = copy.spec!.cycle as typeof cycle;
  assert.notEqual(copiedShared, shared);
  assert.equal(copy.status!.shared, copiedShared);
  assert.equal(copiedCycle.self, copiedCycle);
  assert.equal(copiedCycle.shared, copiedShared);
  assert.deepEqual(copy.spec!.date, new Date(1234));
  copiedShared.value = "changed";
  assert.equal(shared.value, "original");
});
