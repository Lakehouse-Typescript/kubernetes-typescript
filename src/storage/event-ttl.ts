import { isEventsV1 } from "../api/event-version-conversion.js";
import type { ResourceDefinition } from "../api/resources.js";

export const defaultEventTtlSeconds = 3600;

export function eventTtlSeconds(value = defaultEventTtlSeconds): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > 9_223_372_036) {
    throw new Error("Event TTL must be an integer from 0 to 9223372036 seconds");
  }
  return value;
}

export function isExpiringEvent(resource: ResourceDefinition): boolean {
  return isEventsV1(resource) || (resource.customResourceDefinition === undefined && resource.group === "" &&
    resource.version === "v1" && resource.plural === "events" && resource.kind === "Event");
}
