import { randomBytes, randomUUID } from "node:crypto";
import { ApiError } from "../api/errors.js";
import { record } from "../api/json.js";
import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

type EventType = "Normal" | "Warning";
type Bucket = { tokens: number; updated: number };
type Group = { messages: Set<string>; aggregated: boolean; last: number };

const cacheSize = 4096;
const aggregateInterval = 10 * 60 * 1000;
const refillInterval = 5 * 60 * 1000;
const burst = 25;

function remember<T>(cache: Map<string, T>, key: string, value: T): void {
  cache.delete(key);
  cache.set(key, value);
  if (cache.size > cacheSize) {
    const oldest = cache.keys().next().value;
    if (oldest !== undefined) cache.delete(oldest);
  }
}

function eventName(name: string, now: number): string {
  const candidate = name + "." + now.toString(16) + randomBytes(4).toString("hex");
  return candidate.length <= 253 ? candidate : randomUUID();
}

// Correlate legacy core/v1 Events by source, object, reason, and message.
export class ControllerEventRecorder {
  private readonly buckets = new Map<string, Bucket>();
  private readonly groups = new Map<string, Group>();
  private readonly names = new Map<string, string>();
  private readonly pending = new Map<string, Promise<void>>();

  constructor(
    private readonly store: ObjectStore,
    private readonly events: ResourceDefinition | undefined,
    private readonly component: string,
  ) {}

  async record(object: KubernetesObject, type: EventType, reason: string, message: string): Promise<void> {
    const { name, namespace, uid } = object.metadata;
    if (this.events === undefined || !name || !namespace || !uid) return;
    const subjectKey = JSON.stringify([this.component, object.apiVersion, object.kind, namespace, name, uid, type]);
    const previous = this.pending.get(subjectKey) ?? Promise.resolve();
    const operation = previous.then(
      () => this.write(object, type, reason, message, subjectKey),
      () => this.write(object, type, reason, message, subjectKey),
    );
    this.pending.set(subjectKey, operation);
    try {
      await operation;
    } finally {
      if (this.pending.get(subjectKey) === operation) this.pending.delete(subjectKey);
    }
  }

  private async write(object: KubernetesObject, type: EventType, reason: string, message: string, subjectKey: string): Promise<void> {
    const events = this.events;
    const { name, namespace, uid, resourceVersion } = object.metadata;
    if (events === undefined || !name || !namespace || !uid) return;
    const now = Date.now();
    const bucket = this.buckets.get(subjectKey) ?? { tokens: burst, updated: now };
    bucket.tokens = Math.min(burst, bucket.tokens + Math.max(0, now - bucket.updated) / refillInterval);
    bucket.updated = now;
    remember(this.buckets, subjectKey, bucket);
    if (bucket.tokens < 1) return;
    bucket.tokens -= 1;

    const groupKey = JSON.stringify([subjectKey, reason]);
    let group = this.groups.get(groupKey);
    if (group === undefined || now - group.last > aggregateInterval) {
      group = { messages: new Set(), aggregated: false, last: now };
    }
    group.last = now;
    if (!group.aggregated) {
      group.messages.add(message);
      if (group.messages.size >= 10) {
        group.aggregated = true;
        group.messages.clear();
      }
    }
    remember(this.groups, groupKey, group);
    const key = JSON.stringify([groupKey, group.aggregated ? null : message]);
    const text = group.aggregated ? "(combined from similar events): " + message : message;
    const timestamp = new Date(now).toISOString();

    for (let attempt = 0; attempt < 5; attempt += 1) {
      const existingName = this.names.get(key);
      if (existingName !== undefined) {
        const existing = await this.store.get(events, namespace, existingName);
        const reference = record(existing?.involvedObject);
        const source = record(existing?.source);
        if (existing !== undefined && reference?.uid === uid && source?.component === this.component &&
          existing.type === type && existing.reason === reason) {
          const count = typeof existing.count === "number" && Number.isSafeInteger(existing.count) ? existing.count : 1;
          const updated = { ...existing, message: text, count: Math.min(2_147_483_647, count + 1), lastTimestamp: timestamp };
          try {
            await this.store.update(events, updated, existing.metadata.resourceVersion);
            remember(this.names, key, existingName);
            return;
          } catch (error) {
            if (!(error instanceof ApiError) || (error.reason !== "Conflict" && error.reason !== "NotFound") || attempt === 4) throw error;
            if (error.reason === "NotFound") this.names.delete(key);
            continue;
          }
        }
        this.names.delete(key);
      }
      const createdName = eventName(name, now);
      try {
        await this.store.create(events, {
          apiVersion: "v1", kind: "Event", metadata: { name: createdName, namespace },
          involvedObject: { apiVersion: object.apiVersion, kind: object.kind, name, namespace, uid,
            ...(resourceVersion === undefined ? {} : { resourceVersion }) },
          type, reason, message: text, source: { component: this.component },
          reportingComponent: this.component, firstTimestamp: timestamp, lastTimestamp: timestamp, count: 1,
        });
        remember(this.names, key, createdName);
        return;
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "AlreadyExists" || attempt === 4) throw error;
      }
    }
  }
}
