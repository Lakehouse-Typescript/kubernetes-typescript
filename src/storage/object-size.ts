import type { KubernetesObject } from "../api/types.js";
import { cloneStoredObject } from "./clone-stored-object.js";
import type { StoreChange } from "./object-store.js";

export const objectSizeSampleLimit = 32;

// Stored versions are immutable. Cache their serialized size while they remain live.
const storedObjectSizes = new WeakMap<KubernetesObject, number>();

// Decoders already know the encoded length, so the object need not be serialized to measure it.
export function rememberObjectByteSize(object: KubernetesObject, bytes: number): void {
  storedObjectSizes.set(object, bytes);
}

export function storedObjectByteSize(object: KubernetesObject): number {
  const cached = storedObjectSizes.get(object);
  if (cached !== undefined) return cached;
  let size: number;
  try {
    size = Buffer.byteLength(JSON.stringify(object));
  } catch {
    // A value that cannot be serialized cannot safely be retained in a byte budget.
    size = Number.POSITIVE_INFINITY;
  }
  storedObjectSizes.set(object, size);
  return size;
}

// The API limits the bytes of a page. Measure each stored version once instead of every copy of it.
export function clonePageObject(stored: KubernetesObject): KubernetesObject {
  const copy = cloneStoredObject(stored);
  rememberObjectByteSize(copy, storedObjectByteSize(stored));
  return copy;
}

export function storedChangeByteSize(change: StoreChange): number {
  return 128 + storedObjectByteSize(change.object) +
    (change.previous === undefined ? 0 : storedObjectByteSize(change.previous));
}

export function averageSerializedObjectSize(objects: Iterable<KubernetesObject>): number {
  let bytes = 0;
  let count = 0;
  for (const object of objects) {
    const stored = { ...object, metadata: { ...object.metadata } };
    delete stored.metadata.resourceVersion;
    bytes += Buffer.byteLength(JSON.stringify(stored));
    count += 1;
    if (count >= objectSizeSampleLimit) break;
  }
  return count === 0 ? 0 : Math.floor(bytes / count);
}
