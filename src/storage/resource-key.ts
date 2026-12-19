import type { ResourceDefinition } from "../api/resources.js";
import { builtinStorageVersion } from "../api/builtin-version-conversion.js";
import { isEventsV1 } from "../api/event-version-conversion.js";

// Custom resources share one collection across all served and stored versions.
export function storageKeyVersion(resource: ResourceDefinition): string {
  if (resource.customResourceDefinition !== undefined) return "_custom";
  if (resource.storageVersion !== undefined) return resource.storageVersion;
  const builtin = builtinStorageVersion(resource);
  if (builtin !== undefined) return builtin;
  return resource.version;
}

export function storageKeyGroup(resource: ResourceDefinition): string {
  return isEventsV1(resource) ? "" : resource.group;
}

export function storageResourceKey(resource: ResourceDefinition): string {
  return storageKeyGroup(resource) + "/" + storageKeyVersion(resource) + "/" + resource.plural;
}
