import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

export const TRIGGER_TIME_ANNOTATION = "endpoints.kubernetes.io/last-change-trigger-time";

interface ServiceState { service: number; pods: Map<string, number> }

function time(value: unknown): number {
  const parsed = typeof value === "string" ? Date.parse(value) : NaN;
  return Number.isNaN(parsed) ? 0 : parsed;
}

function podTriggerTime(pod: KubernetesObject): number {
  return time(records(record(pod.status)?.conditions).find((condition) => condition.type === "Ready")?.lastTransitionTime);
}

// Find the earliest Service or Pod change since the previous sync of a Service.
export class EndpointTriggerTimes {
  private readonly services = new Map<string, ServiceState>();

  observe(key: string, service: KubernetesObject, pods: readonly KubernetesObject[]): string | undefined {
    const previous = this.services.get(key);
    const state: ServiceState = { service: time(service.metadata.creationTimestamp), pods: new Map() };
    let earliest = previous === undefined || state.service > previous.service ? state.service : 0;
    for (const pod of pods) {
      const name = pod.metadata.name, changed = podTriggerTime(pod);
      if (name === undefined || changed === 0) continue;
      state.pods.set(name, changed);
      if (previous !== undefined && changed > (previous.pods.get(name) ?? 0) && (earliest === 0 || changed < earliest)) earliest = changed;
    }
    this.services.set(key, state);
    // Kubernetes timestamps have a precision of one second.
    return earliest === 0 ? undefined : new Date(Math.floor(earliest / 1_000) * 1_000).toISOString().replace(".000Z", "Z");
  }

  delete(key: string): void { this.services.delete(key); }
}
