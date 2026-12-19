import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";

export interface DecreasingMemoryLimits {
  pod?: bigint;
  containers: Map<string, bigint>;
}

function decreases(current: bigint | undefined, desired: bigint | undefined): desired is bigint {
  return desired !== undefined && desired > 0n && (current === undefined || current === 0n || desired < current);
}

export function decreasingMemoryLimits(
  previous: KubernetesObject,
  desired: KubernetesObject,
  previousPodLimit: bigint | undefined,
  desiredPodLimit: bigint | undefined,
): DecreasingMemoryLimits {
  const previousSpec = record(previous.spec) ?? {};
  const desiredSpec = record(desired.spec) ?? {};
  const status = record(previous.status) ?? {};
  const result: DecreasingMemoryLimits = { containers: new Map() };
  if (decreases(previousPodLimit, desiredPodLimit)) result.pod = desiredPodLimit;
  for (const [field, statusField] of [
    ["containers", "containerStatuses"],
    ["initContainers", "initContainerStatuses"],
  ] as const) {
    const current = records(previousSpec[field]);
    const statuses = records(status[statusField]);
    for (const container of records(desiredSpec[field])) {
      if (field === "initContainers" && container.restartPolicy !== "Always") continue;
      const name = typeof container.name === "string" ? container.name : undefined;
      if (name === undefined || !statuses.some((entry) => entry.name === name && record(entry.state)?.running !== undefined)) continue;
      const old = current.find((entry) => entry.name === name);
      const limit = (entry: unknown): bigint | undefined =>
        parseResourceQuantity(record(record(record(entry)?.resources)?.limits)?.memory, "memory");
      const next = limit(container);
      if (decreases(limit(old), next)) result.containers.set(name, next);
    }
  }
  return result;
}

export function memoryResizeError(
  limits: DecreasingMemoryLimits,
  podUsage: bigint | undefined,
  containerUsage: ReadonlyMap<string, bigint>,
): string | undefined {
  const errors: string[] = [];
  const check = (subject: string, limit: bigint, usage: bigint | undefined): void => {
    if (usage === undefined) errors.push(`missing ${subject} memory usage`);
    else if (usage >= limit) errors.push(`attempting to set ${subject} memory limit (${limit}) below current usage (${usage})`);
  };
  if (limits.pod !== undefined) check("pod", limits.pod, podUsage);
  for (const [name, limit] of limits.containers) check(`container "${name}"`, limit, containerUsage.get(name));
  return errors.length === 0 ? undefined : `cannot decrease memory limits: ${errors.join("; ")}`;
}
