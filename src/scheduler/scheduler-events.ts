import { randomBytes, randomUUID } from "node:crypto";
import { hostname } from "node:os";
import { ApiError } from "../api/errors.js";
import { record } from "../api/json.js";
import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

type EventType = "Normal" | "Warning";

const reasons: Record<string, string> = {
  NodeName: "node(s) didn't match the requested node name",
  NodeUnschedulable: "node(s) were unschedulable",
  NodeAffinity: "node(s) didn't match Pod's node affinity/selector",
  TaintToleration: "node(s) had taints that the pod didn't tolerate",
  NodePorts: "node(s) didn't have free ports for the requested pod ports",
  PodTopologySpread: "node(s) didn't match pod topology spread constraints",
  InterPodAffinity: "node(s) didn't match pod affinity rules",
  VolumeRestrictions: "node(s) had no available disk",
  NodeVolumeLimits: "node(s) exceed max volume count",
  VolumeZone: "node(s) had no available volume zone",
  VolumeBinding: "node(s) didn't find available persistent volumes to bind",
  DynamicResources: "node(s) didn't satisfy resource claim requirements",
  NodeDeclaredFeatures: "node(s) did not declare the required features",
  Extender: "node(s) were rejected by a scheduler extender",
};

export function schedulerFailureReason(plugin: string): string {
  return reasons[plugin] ?? "node(s) failed " + plugin;
}

export function schedulingFailureMessage(nodeCount: number, failures: ReadonlyMap<string, number>): string {
  if (nodeCount === 0) return "no nodes available to schedule pods";
  const details = [...failures].filter(([, count]) => count > 0)
    .map(([reason, count]) => count + " " + reason).sort();
  return "0/" + nodeCount + " nodes are available:" + (details.length === 0 ? "" : " " + details.join(", ") + ".");
}

function truncatedNote(message: string): string {
  const bytes = Buffer.from(message);
  return bytes.length <= 1024 ? message : bytes.subarray(0, 1020).toString("utf8").replace(/\uFFFD$/, "") + " ...";
}

function objectReference({ apiVersion, kind, metadata: { name, namespace, uid, resourceVersion } }: KubernetesObject): Record<string, unknown> {
  return { apiVersion, kind, ...Object.fromEntries(Object.entries({ name, namespace, uid, resourceVersion }).filter(([, value]) => value !== undefined)) };
}

// Record scheduler events as events.k8s.io/v1 series in the core Event store.
export class SchedulerEventRecorder {
  private readonly entries = new Map<string, string>();
  private readonly pending = new Map<string, Promise<void>>();
  private readonly host = hostname();

  constructor(private readonly store: ObjectStore, private readonly events: ResourceDefinition | undefined) {}

  async record(
    pod: KubernetesObject, scheduler: string, type: EventType, reason: string, action: string, message: string, related?: KubernetesObject,
  ): Promise<void> {
    const { name, namespace, uid, resourceVersion } = pod.metadata;
    if (this.events === undefined || !name || !namespace || !uid) return;
    const key = JSON.stringify([scheduler, pod.apiVersion, pod.kind, namespace, name, uid, resourceVersion, type, reason, action]);
    const previous = this.pending.get(key) ?? Promise.resolve();
    const write = (): Promise<void> => this.write(pod, scheduler, type, reason, action, message, key, related);
    const operation = previous.then(write, write);
    this.pending.set(key, operation);
    try { await operation; }
    finally { if (this.pending.get(key) === operation) this.pending.delete(key); }
  }

  private async write(
    pod: KubernetesObject, scheduler: string, type: EventType, reason: string, action: string, message: string, key: string,
    related: KubernetesObject | undefined,
  ): Promise<void> {
    const { name, namespace, uid, resourceVersion } = pod.metadata;
    const events = this.events;
    if (events === undefined || !name || !namespace || !uid) return;
    for (let attempt = 0; attempt < 5; attempt++) {
      const now = new Date().toISOString();
      const cached = this.entries.get(key);
      if (cached !== undefined) {
        const existing = await this.store.get(events, namespace, cached);
        if (existing !== undefined && record(existing.involvedObject)?.uid === uid) {
          const series = record(existing.series);
          const count = typeof series?.count === "number" ? series.count : 1;
          const updated = { ...existing, series: { count: Math.min(2_147_483_647, count + 1), lastObservedTime: now } };
          try {
            await this.store.update(events, updated, existing.metadata.resourceVersion);
            this.entries.delete(key);
            this.entries.set(key, cached);
            return;
          } catch (error) {
            if (!(error instanceof ApiError) || (error.reason !== "NotFound" && error.reason !== "Conflict") || attempt === 4) throw error;
            if (error.reason === "Conflict") continue;
          }
        }
        this.entries.delete(key);
      }
      const candidate = name + "." + Date.now().toString(16) + randomBytes(4).toString("hex");
      const eventName = candidate.length <= 253 ? candidate : randomUUID();
      try {
        await this.store.create(events, {
          apiVersion: "v1", kind: "Event", metadata: { name: eventName, namespace },
          involvedObject: { apiVersion: pod.apiVersion, kind: pod.kind, name, namespace, uid,
            ...(resourceVersion === undefined ? {} : { resourceVersion }) },
          ...(related === undefined ? {} : { related: objectReference(related) }),
          type, reason, action, message: truncatedNote(message),
          eventTime: now, reportingComponent: scheduler, reportingInstance: scheduler + "-" + this.host,
          source: { component: scheduler },
        });
      } catch (error) {
        if (error instanceof ApiError && error.reason === "AlreadyExists" && attempt < 4) continue;
        throw error;
      }
      this.entries.set(key, eventName);
      if (this.entries.size > 4096) {
        const oldest = this.entries.keys().next().value;
        if (oldest !== undefined) this.entries.delete(oldest);
      }
      return;
    }
  }
}
