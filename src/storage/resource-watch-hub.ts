import { matchesWatchScope, WatchIndex } from "./watch-index.js";
import { createWatchQueue } from "./watch-queue.js";
import type { AsyncQueue } from "./async-queue.js";
import {
  projectObjectMetadata, projectWatchChange, watchMetadataChanged,
  type StoreChange, type StoreWatchEvent, type WatchOptions, type WatchSubscription,
} from "./object-store.js";
import { storedChangeByteSize } from "./object-size.js";
import { ApiError } from "../api/errors.js";

interface Subscriber {
  podNodeName?: string;
  exactName?: string;
  namespace?: string;
  metadataFields?: readonly string[];
  metadataChangesOnly: boolean;
  bookmarkCompleteRevisions: boolean;
  projectLiveChange?: WatchOptions["projectLiveChange"];
  projectedObjectsOwned?: boolean;
  revision: bigint;
  queue: AsyncQueue<StoreWatchEvent>;
}

const maxHistoryEvents = 1_024;
const maxHistoryBytes = 4 * 1024 * 1024;

// One upstream watch per resource. Recent events are retained because a client usually lists
// at one revision and starts watching from it a little later. Older revisions use a separate replay.
export class ResourceWatchHub {
  private readonly controller = new AbortController();
  private readonly index = new WatchIndex<Subscriber>();
  private readonly subscribers = new Set<Subscriber>();
  private readonly bookmarks = new Set<Subscriber>();
  private closed = false;
  private history: Array<{ change: StoreChange; revision: bigint; bytes: number } | undefined> = [];
  private historyStart = 0;
  private historyBytes = 0;
  // Every event after this revision is in the history.
  private historyFloor: bigint;
  private completedRevision = 0n;

  constructor(revision: bigint, private readonly onClose: () => void) {
    this.historyFloor = revision;
  }

  get signal(): AbortSignal { return this.controller.signal; }
  get isClosed(): boolean { return this.closed; }

  subscribe(options: WatchOptions, revision: bigint): Pick<WatchSubscription, "events" | "close"> | undefined {
    if (this.closed || revision < this.historyFloor) return undefined;
    const subscriber: Subscriber = {
      podNodeName: options.podNodeName, namespace: options.namespace, exactName: options.exactName, revision,
      queue: createWatchQueue(options.metadataFields === undefined && options.projectLiveChange === undefined && options.sharedEvents !== true),
      metadataChangesOnly: options.metadataChangesOnly === true,
      bookmarkCompleteRevisions: options.bookmarkCompleteRevisions === true,
      metadataFields: options.metadataFields === undefined ? undefined : [...options.metadataFields],
      projectLiveChange: options.projectLiveChange,
      projectedObjectsOwned: options.projectedObjectsOwned,
    };
    this.subscribers.add(subscriber);
    this.index.add(subscriber);
    if (options.allowBookmarks) this.bookmarks.add(subscriber);
    let bookmark = options.allowBookmarks === true && subscriber.bookmarkCompleteRevisions && this.completedRevision > revision;
    const complete = (): void => {
      if (bookmark) subscriber.queue.push({ type: "BOOKMARK", revision: this.completedRevision.toString() });
      bookmark = false;
    };
    for (let index = this.firstAfter(revision); index < this.history.length && this.subscribers.has(subscriber); index++) {
      const { change, revision: changeRevision } = this.history[index]!;
      // More events of the newest revision may still arrive, so the bookmark goes before it.
      if (changeRevision > this.completedRevision) complete();
      if (matchesWatchScope(subscriber, change)) {
        this.deliver(subscriber, change, changeRevision);
      }
    }
    complete();
    return { events: subscriber.queue, close: () => this.remove(subscriber) };
  }

  push(event: StoreWatchEvent): boolean {
    if (this.closed) return true;
    const revision = BigInt(event.revision);
    if (event.type === "BOOKMARK") {
      this.completedRevision = revision;
      for (const subscriber of this.bookmarks) {
        if (revision >= subscriber.revision && !subscriber.queue.push({ ...event })) this.remove(subscriber, this.overflowError());
      }
      return true;
    }

    this.remember(event, revision);
    this.index.forEachMatching(event, subscriber => this.deliver(subscriber, event, revision));
    return true;
  }

  completeRevision(revision: string): boolean {
    if (this.closed) return true;
    const completed = BigInt(revision);
    this.completedRevision = completed;
    for (const subscriber of this.bookmarks) {
      if (subscriber.bookmarkCompleteRevisions && completed >= subscriber.revision &&
          !subscriber.queue.push({ type: "BOOKMARK", revision })) this.remove(subscriber, this.overflowError());
    }
    return true;
  }

  close(): void { this.finish(); }
  fail(error: unknown): void { this.finish(error); }

  private deliver(subscriber: Subscriber, event: StoreChange, revision: bigint): void {
    if (revision <= subscriber.revision) {
      return;
    }
    const { metadataFields, metadataChangesOnly } = subscriber;
    if (metadataChangesOnly && !watchMetadataChanged(event, metadataFields)) {
      return;
    }
    let change: StoreChange | undefined = event;
    if (subscriber.projectLiveChange !== undefined) {
      try {
        change = projectWatchChange(event, subscriber.projectLiveChange, subscriber.projectedObjectsOwned === true, subscriber.podNodeName);
      } catch (error) {
        this.remove(subscriber, error);
        return;
      }
    } else if (metadataFields !== undefined) {
      change = { ...event, object: projectObjectMetadata(event.object, metadataFields),
        ...(event.previous === undefined ? {} : { previous: projectObjectMetadata(event.previous, metadataFields) }) };
    }
    // Full objects are copied when dequeued, so slow subscribers share the
    // immutable upstream event without retaining separate copies.
    if (change !== undefined && !subscriber.queue.push(change)) {
      this.remove(subscriber, this.overflowError());
    }
  }

  // A list usually ends at or near the latest revision. Skip every event
  // already in that snapshot, including all writes in the same transaction.
  private firstAfter(revision: bigint): number {
    let start = this.historyStart, end = this.history.length;
    if (start === end || this.history[end - 1]!.revision <= revision) return end;
    while (start < end) {
      const middle = (start + end) >>> 1;
      if (this.history[middle]!.revision <= revision) start = middle + 1;
      else end = middle;
    }
    return start;
  }

  private remember(change: StoreChange, revision: bigint): void {
    const bytes = storedChangeByteSize(change);
    if (bytes > maxHistoryBytes) {
      // Live subscribers still see this change. Earlier snapshots need a separate replay.
      this.history.length = this.historyStart = this.historyBytes = 0;
      this.historyFloor = revision;
      return;
    }
    this.history.push({ change, revision, bytes });
    this.historyBytes += bytes;
    while (this.history.length - this.historyStart > maxHistoryEvents || this.historyBytes > maxHistoryBytes) {
      const oldest = this.history[this.historyStart]!;
      this.history[this.historyStart++] = undefined;
      this.historyBytes -= oldest.bytes;
      this.historyFloor = oldest.revision;
    }
    // Compact empty slots in batches, after releasing the objects themselves.
    if (this.historyStart >= 256) {
      this.history = this.history.slice(this.historyStart);
      this.historyStart = 0;
    }
  }

  private overflowError(): ApiError {
    return new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource");
  }

  private remove(subscriber: Subscriber, error?: unknown): void {
    if (!this.subscribers.delete(subscriber)) {
      return;
    }
    this.index.delete(subscriber);
    this.bookmarks.delete(subscriber);
    if (error === undefined) subscriber.queue.close();
    else subscriber.queue.fail(error);
    if (this.subscribers.size === 0) {
      this.finish();
    }
  }

  private finish(error?: unknown): void {
    if (this.closed) return;
    this.closed = true;
    this.controller.abort();
    for (const subscriber of this.subscribers) {
      this.remove(subscriber, error);
    }
    this.history = [];
    this.historyStart = 0;
    this.onClose();
  }
}
