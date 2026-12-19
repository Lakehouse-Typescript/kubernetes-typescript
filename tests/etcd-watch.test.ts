import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import { EtcdV3ObjectStore } from "../src/storage/etcd-v3-object-store.js";
import type { StoreChange, WatchOptions } from "../src/storage/object-store.js";

interface WatchMessageProcessor {
  processWatchMessage(
    line: string,
    options: WatchOptions,
    queue: { push(change: StoreChange): boolean },
    saveRevision: (revision: bigint) => void,
  ): Promise<void>;
}

const resource = new ResourceRegistry().getByPlural("configmaps");
if (resource === undefined) throw new Error("ConfigMap resource is not registered");

function value(name: string): string {
  return Buffer.from(JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" } })).toString("base64");
}

function processor(): WatchMessageProcessor {
  return new EtcdV3ObjectStore() as unknown as WatchMessageProcessor;
}

test("etcd watch accepts omitted PUT types and commits the complete response revision", async () => {
  const changes: StoreChange[] = [];
  const revisions: bigint[] = [];
  await processor().processWatchMessage(JSON.stringify({ result: { events: [
    { kv: { value: value("first"), create_revision: "10", mod_revision: "10" } },
    { type: "DELETE", kv: { mod_revision: "11" }, prev_kv: { value: value("first"), mod_revision: "10" } },
  ] } }), { resource }, { push: (change) => { changes.push(change); return true; } }, (revision) => revisions.push(revision));

  assert.deepEqual(changes.map((change) => change.type), ["ADDED", "DELETED"]);
  assert.equal(changes[1]?.object.metadata.resourceVersion, "11");
  assert.deepEqual(revisions, [11n]);
});

test("a failed decode leaves the whole etcd transaction revision available for replay", async () => {
  const revisions: bigint[] = [];
  const changes: StoreChange[] = [];
  const events = [
    { kv: { value: value("first"), create_revision: "12", mod_revision: "12" } },
    { kv: { value: Buffer.from("invalid").toString("base64"), create_revision: "12", mod_revision: "12" } },
  ];
  const queue = { push: (change: StoreChange) => { changes.push(change); return true; } };
  await assert.rejects(processor().processWatchMessage(JSON.stringify({ events }), { resource }, queue, (revision) => revisions.push(revision)));
  assert.equal(changes.length, 1);
  assert.deepEqual(revisions, []);

  events[1] = { kv: { value: value("second"), create_revision: "12", mod_revision: "12" } };
  await processor().processWatchMessage(JSON.stringify({ events }), { resource }, queue, (revision) => revisions.push(revision));
  assert.deepEqual(revisions, [12n]);
});

test("etcd watch requests a relist when a deletion cannot be reconstructed", async () => {
  const revisions: bigint[] = [];
  await assert.rejects(
    processor().processWatchMessage(JSON.stringify({ events: [{ type: "DELETE", kv: { mod_revision: "13" } }] }),
      { resource }, { push: () => true }, (revision) => revisions.push(revision)),
    (error: unknown) => error instanceof ApiError && error.reason === "Gone",
  );
  assert.deepEqual(revisions, []);
});
