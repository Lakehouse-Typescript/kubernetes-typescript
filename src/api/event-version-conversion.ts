import type { ResourceDefinition } from "./resources.js";
import type { KubernetesObject } from "./types.js";

export function isEventsV1(resource: ResourceDefinition): boolean {
  return resource.customResourceDefinition === undefined && resource.group === "events.k8s.io" &&
    resource.version === "v1" && resource.plural === "events" && resource.kind === "Event";
}

const sharedFields = ["eventTime", "series", "action", "related", "reason", "type", "reportingInstance"];
const fieldPairs = [
  ["involvedObject", "regarding"],
  ["message", "note"],
  ["source", "deprecatedSource"],
  ["firstTimestamp", "deprecatedFirstTimestamp"],
  ["lastTimestamp", "deprecatedLastTimestamp"],
  ["count", "deprecatedCount"],
  ["reportingComponent", "reportingController"],
] as const;

function convertEvent(object: KubernetesObject, toEvents: boolean): KubernetesObject {
  const result: KubernetesObject = {
    apiVersion: toEvents ? "events.k8s.io/v1" : "v1",
    kind: "Event",
    metadata: structuredClone(object.metadata),
  };
  for (const field of sharedFields) {
    if (Object.hasOwn(object, field)) result[field] = structuredClone(object[field]);
  }
  for (const [coreField, eventsField] of fieldPairs) {
    const from = toEvents ? coreField : eventsField;
    const to = toEvents ? eventsField : coreField;
    if (Object.hasOwn(object, from)) result[to] = structuredClone(object[from]);
    else if (coreField === "involvedObject" || coreField === "source") result[to] = {};
  }
  if (toEvents && !Object.hasOwn(result, "eventTime")) result.eventTime = null;
  return result;
}

export function eventToCore(object: KubernetesObject): KubernetesObject {
  return object.apiVersion === "v1" ? structuredClone(object) : convertEvent(object, false);
}

export function eventToEventsV1(object: KubernetesObject): KubernetesObject {
  return object.apiVersion === "events.k8s.io/v1" ? structuredClone(object) : convertEvent(object, true);
}
