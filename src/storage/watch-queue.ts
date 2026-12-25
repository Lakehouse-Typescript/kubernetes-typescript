import { cloneStoredObject } from "./clone-stored-object.js";
import { AsyncQueue } from "./async-queue.js";
import { storedChangeByteSize } from "./object-size.js";
import type { StoreWatchEvent } from "./object-store.js";

export const defaultWatchQueueByteLimit = 8 * 1024 * 1024;

function watchEventByteSize(event: StoreWatchEvent): number {
  if (event.type === "BOOKMARK") return 64 + event.revision.length;
  return storedChangeByteSize(event);
}

// The stored versions remember their shape, so copy them rather than the event that wraps them.
export function copyWatchEvent(event: StoreWatchEvent): StoreWatchEvent {
  if (event.type === "BOOKMARK") return { ...event };
  return { ...event, object: cloneStoredObject(event.object),
    ...(event.previous === undefined ? {} : { previous: cloneStoredObject(event.previous) }) };
}

export interface WatchQueueLimits {
  maxBufferedEvents?: number;
  maxBufferedBytes?: number;
}

export function createWatchQueue(copyEvents = false, limits: WatchQueueLimits = {}): AsyncQueue<StoreWatchEvent> {
  return new AsyncQueue({
    maxBufferedEvents: limits.maxBufferedEvents,
    maxBufferedBytes: limits.maxBufferedBytes ?? defaultWatchQueueByteLimit,
    sizeOf: watchEventByteSize,
    ...(copyEvents ? { copy: copyWatchEvent } : {}) });
}
