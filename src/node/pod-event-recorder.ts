import type { KubernetesObject } from "../api/types.js";
import { KubernetesApiError, type KubernetesApiClient } from "./kubernetes-api-client.js";

type EventClient = Pick<KubernetesApiClient, "create" | "patch">;
type RecordedEvent = { name: string; count: number };
const cacheLimit = 4096;

export class PodEventRecorder {
  private readonly events = new Map<string, RecordedEvent>();
  private readonly pending = new Map<string, Promise<void>>();

  constructor(private readonly api: EventClient, private readonly nodeName: string) {}

  warning(pod: KubernetesObject, reason: string, message: string, signal?: AbortSignal): Promise<void> {
    return this.recordEvent(pod, "Warning", reason, message, signal);
  }

  normal(pod: KubernetesObject, reason: string, message: string, signal?: AbortSignal, fieldPath?: string): Promise<void> {
    return this.recordEvent(pod, "Normal", reason, message, signal, fieldPath);
  }

  private async recordEvent(
    pod: KubernetesObject, type: "Normal" | "Warning", reason: string, message: string, signal?: AbortSignal, fieldPath?: string,
  ): Promise<void> {
    const { name, namespace, uid } = pod.metadata;
    if (!name || !namespace || !uid || signal?.aborted) return;
    const key = JSON.stringify([uid, type, reason, message, fieldPath]);
    const previous = this.pending.get(key) ?? Promise.resolve();
    const operation = previous.catch(() => undefined).then(async () => {
      if (signal?.aborted) return;
      const path = `/api/v1/namespaces/${encodeURIComponent(namespace)}/events`;
      const timestamp = new Date().toISOString();
      const existing = this.events.get(key);
      if (existing !== undefined) {
        const count = Math.min(2_147_483_647, existing.count + 1);
        try {
          await this.api.patch(`${path}/${encodeURIComponent(existing.name)}`, { count, lastTimestamp: timestamp }, signal);
          this.remember(key, { name: existing.name, count });
          return;
        } catch (error) {
          if (!(error instanceof KubernetesApiError) || error.statusCode !== 404) throw error;
          this.events.delete(key);
        }
      }
      const created = await this.api.create<KubernetesObject>(path, {
        apiVersion: "v1", kind: "Event", metadata: { generateName: `kubelet-${uid.slice(0, 8)}-`, namespace },
        involvedObject: { apiVersion: "v1", kind: "Pod", namespace, name, uid,
          ...(fieldPath === undefined ? {} : { fieldPath }),
          ...(pod.metadata.resourceVersion === undefined ? {} : { resourceVersion: pod.metadata.resourceVersion }) },
        reason, message, source: { component: "kubelet", host: this.nodeName }, firstTimestamp: timestamp,
        lastTimestamp: timestamp, count: 1, type, reportingComponent: "kubelet", reportingInstance: this.nodeName,
      }, signal);
      if (created.metadata.name) this.remember(key, { name: created.metadata.name, count: 1 });
    });
    this.pending.set(key, operation);
    try { await operation; }
    finally { if (this.pending.get(key) === operation) this.pending.delete(key); }
  }

  private remember(key: string, event: RecordedEvent): void {
    this.events.delete(key);
    this.events.set(key, event);
    if (this.events.size > cacheLimit) {
      const oldest = this.events.keys().next().value;
      if (oldest !== undefined) this.events.delete(oldest);
    }
  }
}
