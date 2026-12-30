import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { FakeEtcdGateway } from "../../helpers/fake-etcd-gateway.js";

const configMaps = new ResourceRegistry().getByPlural("configmaps")!;
const prefix = "/kubernetes-typescript/registry/core/v1/configmaps/default/";

function configMap(name: string, value = name): KubernetesObject {
  return { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" }, data: { value } };
}

function seed(gateway: FakeEtcdGateway): void {
  for (let index = 0; index < 1_001; index++) {
    const name = `item-${String(index).padStart(4, "0")}`;
    gateway.seed(prefix + name, Buffer.from(JSON.stringify(configMap(name))).toString("base64"), String(index + 2));
  }
}

type RangeReader = {
  listRangeRequest(body: Record<string, unknown>, requested?: string): Promise<unknown>;
};

test("etcd list pages retain the first revision across concurrent writes", { timeout: 30_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  seed(gateway);
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const reader = store as unknown as RangeReader;
  const range = reader.listRangeRequest.bind(store);
  let calls = 0;
  reader.listRangeRequest = async (...args) => {
    const result = await range(...args);
    if (++calls === 1) {
      await store.update(configMaps, configMap("item-1000", "changed"), "1002");
      await store.delete(configMaps, "default", "item-0999", "1001");
      await store.create(configMaps, configMap("zz-new"));
    }
    return result;
  };
  try {
    const snapshot = await store.list(configMaps, "default");
    assert.equal(calls, 2);
    assert.equal(snapshot.revision, "1002");
    assert.equal(snapshot.items.length, 1_001);
    assert.equal(snapshot.items.at(-2)?.metadata.name, "item-0999");
    assert.equal(snapshot.items.at(-1)?.data?.value, "item-1000");
    assert.deepEqual((await store.listAtRevision(configMaps, "default", snapshot.revision)).items, snapshot.items);
    const projected = await store.list(configMaps, "default", { metadataFields: ["resourceVersion"] });
    assert.equal(projected.items.length, 1_001);
    assert.equal(projected.items[0]?.metadata.name, undefined);
    assert.equal(projected.items.at(-1)?.metadata.resourceVersion, await store.currentRevision());
  } finally { await store.close(); await gateway.close(); }
});

test("etcd retries a compacted current list and preserves exact revision errors", { timeout: 30_000 }, async () => {
  const gateway = new FakeEtcdGateway();
  seed(gateway);
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const reader = store as unknown as RangeReader;
  const range = reader.listRangeRequest.bind(store);
  let calls = 0;
  let write = true;
  reader.listRangeRequest = async (...args) => {
    const result = await range(...args);
    if (++calls === 1) {
      if (write) {
        write = false;
        await store.create(configMaps, configMap("zz-new"));
      }
      gateway.failNext("/v3/kv/range", 400, { message: "etcdserver: required revision has been compacted" });
    }
    return result;
  };
  try {
    const current = await store.list(configMaps, "default");
    assert.equal(calls, 3);
    assert.equal(current.revision, "1003");
    assert.equal(current.items.at(-1)?.metadata.name, "zz-new");

    calls = 0;
    await assert.rejects(store.listAtRevision(configMaps, "default", "1002"),
      (error: unknown) => error instanceof ApiError && error.reason === "Gone");
    assert.equal(calls, 1);
  } finally { await store.close(); await gateway.close(); }
});

test("an exact name reads one etcd key and retains the list revision on hits and misses", async () => {
  const gateway = new FakeEtcdGateway();
  seed(gateway);
  const store = new EtcdV3ObjectStore({ endpoints: [await gateway.listen()], compactionIntervalMs: 0 });
  const reader = store as unknown as RangeReader;
  const range = reader.listRangeRequest.bind(store);
  const requests: Record<string, unknown>[] = [];
  reader.listRangeRequest = async (...args) => {
    requests.push(args[0]);
    return range(...args);
  };
  try {
    const options = { limit: 1, exactName: "item-0001" };
    const hit = await store.listPage(configMaps, "default", options);
    assert.equal(hit.revision, "1002");
    assert.equal(hit.items[0]?.metadata.resourceVersion, "3");
    assert.equal(hit.more, false);
    assert.deepEqual(requests.slice(), [{ key: Buffer.from(prefix + options.exactName).toString("base64") }]);
    await store.delete(configMaps, "default", options.exactName);
    const miss = await store.listPage(configMaps, "default", options);
    assert.equal(miss.revision, "1003");
    assert.deepEqual(miss.items, []);
    assert.deepEqual(await store.listPage(configMaps, "default", { ...options, revision: hit.revision }), hit);
    assert.equal(requests.at(-1)?.revision, hit.revision);
    await store.listPage(configMaps, undefined, options);
    assert.ok(requests.at(-1)?.range_end);
  } finally { await store.close(); await gateway.close(); }
});
