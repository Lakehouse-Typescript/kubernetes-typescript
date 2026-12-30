import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { PersistentVolumeController } from "../../src/cluster/persistent-volume-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const volumes = registry.getByPlural("persistentvolumes")!, claims = registry.getByPlural("persistentvolumeclaims")!;

function volume(name: string, storage = "1Gi", spec: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolume", metadata: { name, uid: name },
    spec: { storageClassName: "fast", capacity: { storage }, accessModes: ["ReadWriteOnce"], persistentVolumeReclaimPolicy: "Retain", ...spec },
    status: { phase: "Available" } };
}

function claim(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { namespace: "ns", name, uid: name },
    spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } }, status: { phase: "Pending" } };
}

function reconcile(store: MemoryObjectStore, onError: (error: unknown) => void = () => undefined): Promise<void> {
  const controller = new PersistentVolumeController(store, registry, { onError }) as unknown as { reconcile(signal: AbortSignal): Promise<void> };
  return controller.reconcile(new AbortController().signal);
}

async function selections(store: MemoryObjectStore): Promise<Record<string, unknown>> {
  return Object.fromEntries((await store.list(claims)).items.map((item) => [item.metadata.name, item.spec?.volumeName]));
}

test("one pass gives each of several equal claims its own volume", async () => {
  const store = new MemoryObjectStore();
  for (const name of ["v1", "v2", "v3"]) await store.create(volumes, volume(name));
  for (const name of ["a", "b", "c", "d"]) await store.create(claims, claim(name));
  await reconcile(store);
  assert.deepEqual(await selections(store), { a: "v1", b: "v2", c: "v3", d: undefined });
  await store.close();
});

test("a claim prefers its reserved volume and otherwise the smallest one that fits", async () => {
  const store = new MemoryObjectStore();
  await store.create(volumes, volume("large", "10Gi"));
  await store.create(volumes, volume("small", "1Gi"));
  await store.create(volumes, volume("many-modes", "1Gi", { accessModes: ["ReadWriteOnce", "ReadOnlyMany"] }));
  await store.create(volumes, volume("reserved", "20Gi", { claimRef: { namespace: "ns", name: "b" } }));
  for (const name of ["a", "b", "c", "d"]) await store.create(claims, claim(name));
  await reconcile(store);
  assert.deepEqual(await selections(store), { a: "small", b: "reserved", c: "large", d: "many-modes" });
  await store.close();
});

test("one claim that cannot be updated does not stop binding of others", async () => {
  class RejectingStore extends MemoryObjectStore {
    override async update(resource: ResourceDefinition, object: KubernetesObject, ...rest: [string?]): Promise<KubernetesObject> {
      if (resource.plural === claims.plural && object.metadata.name === "a") throw new ApiError("Forbidden", "denied by policy");
      return super.update(resource, object, ...rest);
    }
  }
  const store = new RejectingStore(), errors: unknown[] = [];
  for (const name of ["v1", "v2"]) await store.create(volumes, volume(name));
  for (const name of ["a", "b"]) await store.create(claims, claim(name));
  await reconcile(store, (error) => errors.push(error)).catch(() => undefined);
  assert.equal((await selections(store)).b, "v2");
  assert.match(String(errors[0]), /denied by policy/);
  await store.close();
});
