import type { KubernetesObject } from "../api/types.js";

export const objectSizeSampleLimit = 32;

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
