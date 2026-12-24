import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";

interface Encoding {
  resource: ResourceDefinition;
  format: string;
  chunk: Promise<Buffer>;
}

/**
 * Remembers how recent changes look on the wire. All watches of a resource receive the same object for a change,
 * so the first of them converts and encodes it for every other watch that asked for the same format.
 */
export class WatchEventEncodings {
  private readonly encodings = new Map<KubernetesObject, { bytes: number; entries: Encoding[] }>();
  private bytes = 0;

  constructor(private readonly maximumBytes = 16 * 1024 * 1024, private readonly maximumObjects = 4096) {}

  /** The object must be the one that the store shares between watches. */
  get(object: KubernetesObject, resource: ResourceDefinition, format: string, encode: () => Promise<Buffer>): Promise<Buffer> {
    const known = this.encodings.get(object);
    const existing = known?.entries.find((entry) => entry.resource === resource && entry.format === format);
    if (existing !== undefined) return existing.chunk;
    const encodings = known ?? { bytes: 0, entries: [] };
    if (known === undefined) this.encodings.set(object, encodings);
    const encoding = { resource, format, chunk: encode() };
    encodings.entries.push(encoding);
    encoding.chunk.then((chunk) => {
      if (this.encodings.get(object) !== encodings) return;
      encodings.bytes += chunk.byteLength;
      this.bytes += chunk.byteLength;
      this.evict();
    }, () => {
      // A conversion webhook can fail for one watch and work for the next.
      encodings.entries = encodings.entries.filter((entry) => entry !== encoding);
      if (encodings.entries.length === 0 && this.encodings.get(object) === encodings) this.encodings.delete(object);
    });
    return encoding.chunk;
  }

  private evict(): void {
    for (const [object, { bytes }] of this.encodings) {
      if (this.bytes <= this.maximumBytes && this.encodings.size <= this.maximumObjects) return;
      this.encodings.delete(object);
      this.bytes -= bytes;
    }
  }
}
