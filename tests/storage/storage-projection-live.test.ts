import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../src/storage/etcd-v3-object-store.js";
import type { StoreWatchEvent } from "../../src/storage/object-store.js";

const endpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;

test("live etcd projects a paged watch at one revision and replays intervening writes", { skip: !endpoint, timeout: 60_000 }, async () => {
  const pods = new ResourceRegistry().getByPlural("pods")!;
  const options = { endpoints: [endpoint!], prefix: "/kts-projection/" + randomUUID(), compactionIntervalMs: 0 };
  const reader = new EtcdV3ObjectStore(options), writer = new EtcdV3ObjectStore(options);
  const pod = (index: number): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: {
    name: "pod-" + String(index).padStart(4, "0"), namespace: "default", uid: String(index), labels: { version: "old" },
  }, spec: { containers: [{ name: "web", image: "example" }] }, status: { phase: "Running" } });
  const next = async (events: AsyncIterable<StoreWatchEvent>): Promise<StoreWatchEvent | undefined> => {
    const timer = new AbortController();
    try {
      return await Promise.race([
        events[Symbol.asyncIterator]().next().then((result) => result.value as StoreWatchEvent | undefined),
        new Promise<never>((_resolve, reject) => {
          const timeout = setTimeout(() => reject(new Error("watch event timed out")), 5_000);
          timer.signal.addEventListener("abort", () => clearTimeout(timeout), { once: true });
        }),
      ]);
    } finally { timer.abort(); }
  };
  try {
    for (let start = 0; start < 1_002; start += 100) {
      await writer.transact(Array.from({ length: Math.min(100, 1_002 - start) }, (_, index) => ({
        type: "create" as const, resource: pods, object: pod(start + index),
      })));
    }
    const listPage = reader.listPage.bind(reader);
    let pages = 0;
    reader.listPage = async (...args) => {
      const page = await listPage(...args);
      if (++pages === 1) {
        const current = (await writer.get(pods, "default", "pod-1001"))!;
        await writer.update(pods, { ...current, metadata: { ...current.metadata, labels: { version: "new" } } });
        await writer.create(pods, pod(1_002));
      }
      return page;
    };
    const watch = await reader.watch({ resource: pods, namespace: "default", includeInitialState: true,
      metadataFields: ["name", "namespace", "uid", "labels"] });
    try {
      assert.equal(pages, 2);
      assert.equal(watch.initial.length, 1_002);
      assert.equal(watch.initial.at(-1)?.object.metadata.labels?.version, "old");
      assert.equal(watch.initial[0]?.object.spec, undefined);
      const modified = await next(watch.events), added = await next(watch.events);
      assert.equal(modified?.type, "MODIFIED");
      assert.equal(modified?.type === "MODIFIED" ? modified.object.metadata.labels?.version : undefined, "new");
      assert.equal(added?.type, "ADDED");
      const projected = await writer.list(pods, "default", { metadataFields: ["name"], statusFields: ["phase"] });
      assert.equal(projected.items.length, 1_003);
      assert.deepEqual(projected.items[0]?.status, { phase: "Running" });
      assert.equal(projected.items[0]?.spec, undefined);
    } finally { watch.close(); }
  } finally {
    try {
      const items = (await writer.list(pods)).items;
      for (let start = 0; start < items.length; start += 100) {
        await writer.transact(items.slice(start, start + 100).map((object) => ({
          type: "delete" as const, resource: pods, object, expectedResourceVersion: object.metadata.resourceVersion!,
        })));
      }
    } finally { await Promise.all([reader.close(), writer.close()]); }
  }
});
