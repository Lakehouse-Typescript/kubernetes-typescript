import { builtinApiLifecycle, introducedIn137 } from "./builtin-api-lifecycle.js";
import type { EmulationVersion } from "../config/effective-version.js";
import type { ResourceDefinition } from "./resources.js";

export interface ApiDeprecation {
  warning: string;
  removedRelease?: string;
}

export function introducedAfter(resource: ResourceDefinition, version: EmulationVersion): boolean {
  return resource.customResourceDefinition === undefined && version === "1.36" &&
    introducedIn137.has(`${resource.group}/${resource.version}/${resource.kind}`);
}

export function builtinDeprecation(resource: ResourceDefinition, version: EmulationVersion = "1.37"): ApiDeprecation | undefined {
  if (resource.customResourceDefinition !== undefined) return undefined;
  const lifecycle = builtinApiLifecycle[`${resource.group}/${resource.version}/${resource.kind}`];
  if (!lifecycle) return undefined;
  const [deprecated, removed] = lifecycle;
  if (Number(deprecated.split(".")[1]) > Number(version.split(".")[1])) return undefined;
  const apiVersion = resource.group ? `${resource.group}/${resource.version}` : resource.version;
  return {
    warning: `${apiVersion} ${resource.kind} is deprecated in v${deprecated}+` + (removed ? `, unavailable in v${removed}+` : ""),
    ...(removed ? { removedRelease: removed } : {}),
  };
}
