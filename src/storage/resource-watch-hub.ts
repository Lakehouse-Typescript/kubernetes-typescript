import { createWatchQueue } from "./watch-queue.js";
import type { AsyncQueue } from "./async-queue.js";
import {
  podNodeNameFor, projectObjectMetadata, projectWatchChange, watchMetadataChanged,
  type StoreChange, type StoreWatchEvent, type WatchOptions, type WatchSubscription,
} from "./object-store.js";
import { storedChangeByteSize } from "./object-size.js";
import { ApiError } from "../api/errors.js";

interface Subscriber {
  node?: string;
  namespace?: string;
  metadataFields?: readonly string[];
  metadataChangesOnly: boolean;
  bookmarkCompleteRevisions: boolean;
  projectLiveChange?: WatchOptions["projectLiveChange"];
  projectedObjectsOwned?: boolean;
  revision: bigint;
  queue: AsyncQueue<StoreWatchEvent>;
}

function matchesNode({ node }: Subscriber, change: StoreChange): boolean {
  return node === undefined || podNodeNameFor(change.object) === node ||
    change.previous !== undefined && podNodeNameFor(change.previous) === node;
}

const maxHistoryEvents = 1_024;
const maxHistoryBytes = 4 * 1024 * 1024;

// One upstream watch per resource. Recent events are retained because a client usually lists
// at one revision and starts watching from it a little later. Older revisions use a separate replay.
export class ResourceWatchHub {
  private readonly controller = new AbortController();
  private readonly all = new Set<Subscriber>();
  private readonly namespaces = new Map<string, Set<Subscriber>>();
  private readonly nodes = new Map<string, Set<Subscriber>>();
  private readonly bookmarks = new Set<Subscriber>();
  private subscriberCount = 0;
  private closed = false;
  private history: Array<{ change: StoreChange; bytes: number }> = [];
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
    const node = options.podNodeName;
    const subscriber: Subscriber = {
      node, namespace: options.namespace, revision,
      queue: createWatchQueue(options.metadataFields === undefined && options.projectLiveChange === undefined && options.sharedEvents !== true),
      metadataChangesOnly: options.metadataChangesOnly === true,
      bookmarkCompleteRevisions: options.bookmarkCompleteRevisions === true,
      metadataFields: options.metadataFields === undefined ? undefined : [...options.metadataFields],
      projectLiveChange: options.projectLiveChange,
      projectedObjectsOwned: options.projectedObjectsOwned,
    };
    if (node === undefined && options.namespace === undefined) this.all.add(subscriber);
    else {
      const groups = node === undefined ? this.namespaces : this.nodes;
      const key = node ?? options.namespace!;
      const subscribers = groups.get(key) ?? new Set<Subscriber>();
      subscribers.add(subscriber);
      groups.set(key, subscribers);
    }
    if (options.allowBookmarks) this.bookmarks.add(subscriber);
    this.subscriberCount++;
    const only = new Set([subscriber]);
    let bookmark = options.allowBookmarks === true && subscriber.bookmarkCompleteRevisions && this.completedRevision > revision;
    const complete = (): void => {
      if (bookmark) subscriber.queue.push({ type: "BOOKMARK", revision: this.completedRevision.toString() });
      bookmark = false;
    };
    for (let index = this.historyStart; index < this.history.length && !this.closed; index++) {
      const { change } = this.history[index]!, changeRevision = BigInt(change.revision);
      // More events of the newest revision may still arrive, so the bookmark goes before it.
      if (changeRevision > this.completedRevision) complete();
      if (changeRevision > revision && matchesNode(subscriber, change)) this.deliver(only, change, changeRevision);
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

    this.remember(event);
    this.deliver(this.all, event, revision);
    const namespace = event.object.metadata.namespace;
    if (namespace !== undefined) {
      const subscribers = this.namespaces.get(namespace);
      if (subscribers !== undefined) this.deliver(subscribers, event, revision);
    }
    if (this.nodes.size === 0) return true;
    const node = podNodeNameFor(event.object);
    const previousNode = event.previous === undefined ? node : podNodeNameFor(event.previous);
    const current = this.nodes.get(node);
    const previous = previousNode === node ? undefined : this.nodes.get(previousNode);
    if (current !== undefined) this.deliver(current, event, revision);
    if (previous !== undefined) this.deliver(previous, event, revision);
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

  private deliver(subscribers: Set<Subscriber>, event: StoreChange, revision: bigint): void {
    for (const subscriber of subscribers) {
      if (revision <= subscriber.revision) continue;
      if (subscriber.namespace !== undefined && subscriber.namespace !== event.object.metadata.namespace) continue;
      const { metadataFields, metadataChangesOnly } = subscriber;
      if (metadataChangesOnly && !watchMetadataChanged(event, metadataFields)) continue;
      let change: StoreChange | undefined = event;
      if (subscriber.projectLiveChange !== undefined) {
        try {
          change = projectWatchChange(event, subscriber.projectLiveChange, subscriber.projectedObjectsOwned === true, subscriber.node);
        } catch (error) {
          this.remove(subscriber, error);
          continue;
        }
      } else if (metadataFields !== undefined) {
        change = { ...event, object: projectObjectMetadata(event.object, metadataFields),
          ...(event.previous === undefined ? {} : { previous: projectObjectMetadata(event.previous, metadataFields) }) };
      }
      // Full objects are copied when dequeued, so slow subscribers share the
      // immutable upstream event without retaining separate copies.
      if (change !== undefined && !subscriber.queue.push(change)) this.remove(subscriber, this.overflowError());
    }
  }

  private remember(change: StoreChange): void {
    const bytes = storedChangeByteSize(change);
    this.history.push({ change, bytes });
    this.historyBytes += bytes;
    while (this.history.length - this.historyStart > maxHistoryEvents || this.historyBytes > maxHistoryBytes) {
      const oldest = this.history[this.historyStart++]!;
      this.historyBytes -= oldest.bytes;
      this.historyFloor = BigInt(oldest.change.revision);
    }
    // Release evicted events in batches so eviction stays constant time.
    if (this.historyStart >= 256) {
      this.history = this.history.slice(this.historyStart);
      this.historyStart = 0;
    }
  }

  private overflowError(): ApiError {
    return new ApiError("Gone", "watch consumer fell behind; reconnect and relist the resource");
  }

  private remove(subscriber: Subscriber, error?: unknown): void {
    const groups = subscriber.node === undefined ? this.namespaces : this.nodes;
    const key = subscriber.node ?? subscriber.namespace;
    const subscribers = key === undefined ? this.all : groups.get(key);
    if (subscribers === undefined || !subscribers.delete(subscriber)) return;
    if (key !== undefined && subscribers.size === 0) groups.delete(key);
    this.bookmarks.delete(subscriber);
    if (error === undefined) subscriber.queue.close();
    else subscriber.queue.fail(error);
    if (--this.subscriberCount === 0) this.finish();
  }

  private finish(error?: unknown): void {
    if (this.closed) return;
    this.closed = true;
    this.controller.abort();
    for (const subscribers of [this.all, ...this.namespaces.values(), ...this.nodes.values()]) {
      for (const subscriber of subscribers) {
        if (error === undefined) subscriber.queue.close();
        else subscriber.queue.fail(error);
      }
    }
    this.all.clear();
    this.namespaces.clear();
    this.nodes.clear();
    this.bookmarks.clear();
    this.subscriberCount = 0;
    this.history = [];
    this.historyStart = 0;
    this.onClose();
  }
}
