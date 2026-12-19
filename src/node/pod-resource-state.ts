import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { podRequests } from "../scheduler/default-scheduler.js";
import { parseResourceQuantity, type ResourceVector } from "../scheduler/quantities.js";

type JsonRecord = Record<string, unknown>;

function quantityList(values: ResourceVector): JsonRecord {
  return Object.fromEntries([...values].map(([name, value]) => [name,
    name === "cpu" ? value % 1000n === 0n ? String(value / 1000n) : `${value}m` : String(value)]));
}

export function effectivePodResourceState(pod: KubernetesObject): { resources?: JsonRecord; allocatedResources: JsonRecord } {
  const declared = record(pod.spec?.resources);
  const resources = declared && (record(declared.requests) || record(declared.limits))
    ? structuredClone(declared) : undefined;
  return {
    ...(resources === undefined ? {} : { resources }),
    allocatedResources: quantityList(podRequests(pod, { excludeOverhead: true })),
  };
}

export function podLevelResizeChanged(pod: KubernetesObject, status: JsonRecord): boolean {
  const desired = record(pod.spec?.resources);
  if (!desired) return false;
  const previous = record(status.resources);
  if (!previous) return records(status.containerStatuses).some((entry) => record(entry.state)?.running !== undefined);
  for (const section of ["requests", "limits"]) for (const name of ["cpu", "memory"]) {
    const desiredValue = record(desired[section])?.[name];
    if (desiredValue === undefined) continue;
    if (parseResourceQuantity(desiredValue, name) !== parseResourceQuantity(record(previous[section])?.[name], name)) return true;
  }
  return false;
}

export function podWithReportedLevelResources(pod: KubernetesObject, status: JsonRecord, mode: "max" | "reported" | "allocated"): KubernetesObject {
  const result = structuredClone(pod);
  const spec = record(result.spec), desired = record(spec?.resources), reported = record(status.resources);
  if (!spec || !desired) return result;
  if (!reported) {
    if (mode === "reported") delete spec.resources;
    return result;
  }
  const resources = structuredClone(desired);
  for (const section of ["requests", "limits"]) {
    const wanted = record(desired[section]) ?? {};
    const actual = record(reported[section]) ?? {};
    const values = structuredClone(wanted);
    for (const name of ["cpu", "memory"]) {
      if (!Object.hasOwn(wanted, name)) continue;
      const old = parseResourceQuantity(actual[name], name), next = parseResourceQuantity(wanted[name], name);
      const allocated = section === "requests" ? record(status.allocatedResources)?.[name] : undefined;
      const allocatedTotal = parseResourceQuantity(allocated, name);
      const allocatedValue = allocatedTotal;
      if (mode !== "max" || (old !== undefined && (next === undefined || old > next))) {
        if (actual[name] === undefined) delete values[name];
        else values[name] = actual[name];
      }
      const current = parseResourceQuantity(values[name], name);
      if (mode !== "reported" && allocatedValue !== undefined && (current === undefined || allocatedValue > current)) {
        values[name] = quantityList(new Map([[name, allocatedValue]]))[name];
      }
    }
    if (Object.keys(values).length) resources[section] = values;
    else delete resources[section];
  }
  spec.resources = resources;
  return result;
}
