import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import type { ResourceRegistry } from "../../src/api/resources.js";
import { LegacyTokenTracking, legacyTokenTrackingConfigMap, parseUtcDate, utcDate } from "../../src/cluster/legacy-token-tracking.js";
import type { ObjectStore } from "../../src/storage/object-store.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { ResourceRegistry as DefaultResourceRegistry } from "../../src/api/resources.js";

async function eventually(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 2_000;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail("legacy token tracking did not converge");
    await delay(10);
  }
}

test("legacy token tracking validates dates and creates or repairs its tracking ConfigMap", async () => {
  assert.equal(parseUtcDate("2026-12-20"), Date.parse("2026-12-20T00:00:00Z"));
  for (const invalid of [undefined, null, 12, "2026-2-20", "2026-02-30", "not-a-date"]) {
    assert.equal(parseUtcDate(invalid), undefined);
  }
  assert.equal(utcDate(new Date("2026-12-20T23:00:00Z")), "2026-12-20");

  const store = new MemoryObjectStore(), registry = new DefaultResourceRegistry();
  const maps = registry.getByPlural("configmaps")!;
  const tracking = new LegacyTokenTracking(store, registry);
  await tracking.ensure();
  const created = (await store.get(maps, "kube-system", legacyTokenTrackingConfigMap))!;
  assert.match(String(created.data?.since), /^\d{4}-\d{2}-\d{2}$/);
  const createdVersion = created.metadata.resourceVersion;
  await tracking.ensure();
  assert.equal((await store.get(maps, "kube-system", legacyTokenTrackingConfigMap))?.metadata.resourceVersion, createdVersion);

  const invalid = { ...created, data: { unrelated: "kept", since: "bad" } };
  await store.update(maps, invalid, createdVersion);
  await tracking.ensure();
  const repaired = (await store.get(maps, "kube-system", legacyTokenTrackingConfigMap))!;
  assert.equal(repaired.data?.unrelated, "kept");
  assert.match(String(repaired.data?.since), /^\d{4}-\d{2}-\d{2}$/);
});

test("legacy token tracking handles absent resources and expected races", async () => {
  const registry = new DefaultResourceRegistry();
  const missingRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  const unusedStore = {} as ObjectStore;
  await new LegacyTokenTracking(unusedStore, missingRegistry).ensure();
  await new LegacyTokenTracking(unusedStore, missingRegistry).run(new AbortController().signal);

  const maps = registry.getByPlural("configmaps")!;
  const invalidObject = { apiVersion: "v1", kind: "ConfigMap", metadata: {
    name: legacyTokenTrackingConfigMap, namespace: "kube-system", resourceVersion: "1",
  }, data: { since: "bad" } };
  const conflictStore = {
    get: async () => invalidObject,
    update: async () => { throw new ApiError("Conflict", "concurrent update"); },
  } as unknown as ObjectStore;
  await new LegacyTokenTracking(conflictStore, registry).ensure();

  const unavailableStore = {
    get: async () => invalidObject,
    update: async () => { throw new Error("storage unavailable"); },
  } as unknown as ObjectStore;
  await assert.rejects(new LegacyTokenTracking(unavailableStore, registry).ensure(), /storage unavailable/);

  const existsStore = {
    get: async () => undefined,
    create: async () => { throw new ApiError("AlreadyExists", "created concurrently"); },
  } as unknown as ObjectStore;
  await new LegacyTokenTracking(existsStore, registry).ensure();

  const failedCreateStore = {
    get: async () => undefined,
    create: async () => { throw new Error("write failed"); },
  } as unknown as ObjectStore;
  await assert.rejects(new LegacyTokenTracking(failedCreateStore, registry).ensure(), /write failed/);
  assert.ok(maps);
});

test("legacy token tracking recreates a removed ConfigMap after its cooldown", { timeout: 5_000 }, async () => {
  const store = new MemoryObjectStore(), registry = new DefaultResourceRegistry(), maps = registry.getByPlural("configmaps")!;
  const tracking = new LegacyTokenTracking(store, registry);
  const abort = new AbortController();
  const originalNow = Date.now;
  const running = tracking.run(abort.signal);
  try {
    await eventually(async () => await store.get(maps, "kube-system", legacyTokenTrackingConfigMap) !== undefined);
    Date.now = () => originalNow() + 31 * 60_000;
    await store.delete(maps, "kube-system", legacyTokenTrackingConfigMap);
    await eventually(async () => {
      const current = await store.get(maps, "kube-system", legacyTokenTrackingConfigMap);
      return current !== undefined && parseUtcDate(current.data?.since) !== undefined;
    });
  } finally {
    Date.now = originalNow;
    abort.abort();
    await running;
  }
});
