import { cloneStoredObject } from "./clone-stored-object.js";
import { AsyncQueue } from "./async-queue.js";
import { storedChangeByteSize } from "./object-size.js";
import type { StoreWatchEvent } from "./object-store.js";

export const defaultWatchQueueByteLimit = 8 * 1024 * 1024;

function watchEventByteSize(event: StoreWatchEvent): number {
  if (event.type === "BOOKMARK") return 64 + event.revision.length;
  return storedChangeByteSize(event);
}

export function createWatchQueue(copyEvents = false): AsyncQueue<StoreWatchEvent> {
  return new AsyncQueue({ maxBufferedBytes: defaultWatchQueueByteLimit, sizeOf: watchEventByteSize,
    ...(copyEvents ? { copy: cloneStoredObject } : {}) });
}
