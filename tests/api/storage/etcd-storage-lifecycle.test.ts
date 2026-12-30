import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ApiError, type ApiErrorReason } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";

const endpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;
const registry = new ResourceRegistry();
const maps = registry.getByPlural("configmaps")!, events = registry.getByPlural("events")!;

function object(kind: string, name: string): KubernetesObject {
  return { apiVersion: "v1", kind, metadata: { name, namespace: "default" } };
}

function reason(expected: ApiErrorReason) {
  return (error: unknown) => error instanceof ApiError && error.reason === expected;
}

test("etcd transactions enforce preconditions and commit changes together", { skip: endpoint === undefined, timeout: 30_000 }, async () => {
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint!], prefix: "/kts-lifecycle/" + randomUUID() });
  try {
    await store.initialize();
    const first = object("ConfigMap", "first"), second = object("ConfigMap", "second");
    assert.deepEqual(await store.transact([]), []);
    await assert.rejects(store.transact([{ type: "create", resource: maps, object: first },
      { type: "create", resource: maps, object: first }]), reason("Invalid"));
    await assert.rejects(store.transact([{ type: "create", resource: maps, object: {
      ...first, metadata: { name: "missing-namespace" },
    } }]), reason("Invalid"));
    const [created] = await store.transact([{ type: "create", resource: maps, object: first }]);
    const version = created!.metadata.resourceVersion!;
    await assert.rejects(store.transact([{ type: "create", resource: maps, object: second },
      { type: "create", resource: maps, object: first }]), reason("AlreadyExists"));
    assert.equal(await store.get(maps, "default", "second"), undefined);
    await assert.rejects(store.transact([{ type: "update", resource: maps, object: second, expectedResourceVersion: version }]), reason("NotFound"));
    await assert.rejects(store.transact([{ type: "update", resource: maps, object: first, expectedResourceVersion: "1" }]), reason("Conflict"));
    const updated = await store.update(maps, { ...created!, data: { value: "new" } }, version);
    const [removed, replacement] = await store.transact([
      { type: "delete", resource: maps, object: updated, expectedResourceVersion: updated.metadata.resourceVersion! },
      { type: "create", resource: maps, object: second },
    ]);
    assert.equal(removed?.metadata.resourceVersion, replacement?.metadata.resourceVersion);
    assert.equal(await store.get(maps, "default", "first"), undefined);
    await assert.rejects(store.update(maps, { ...second, metadata: { name: "second", namespace: "default" } }, "bad"), reason("Conflict"));
    await assert.rejects(store.delete(maps, "default", "second", "bad"), reason("Conflict"));
    await store.delete(maps, "default", "second");
  } finally { await store.close(); }
});

test("etcd renews an expired Event lease and preserves subsequent writes", { skip: endpoint === undefined, timeout: 30_000 }, async () => {
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint!], prefix: "/kts-events/" + randomUUID(), eventTtlSeconds: 120 });
  const lease = () => (store as unknown as { eventLease?: { id: string } }).eventLease?.id;
  const revoke = async (id: string) => {
    const response = await fetch(endpoint + "/v3/lease/revoke", { method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ ID: id }) });
    assert.equal(response.ok, true, await response.text());
  };
  try {
    await store.initialize();
    await store.create(events, object("Event", "first"));
    const firstLease = lease();
    assert.ok(firstLease);
    await revoke(firstLease);
    await delay(10);
    await store.create(events, object("Event", "second"));
    assert.ok(lease());
    assert.notEqual(lease(), firstLease);
    assert.equal(await store.get(events, "default", "first"), undefined);
    assert.equal((await store.get(events, "default", "second"))?.metadata.name, "second");
    await revoke(lease()!);
  } finally { await store.close(); }
});
