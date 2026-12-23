import { readFileSync } from "node:fs";
import type { ResourceDefinition } from "./resources.js";
import type { EmulationVersion } from "../config/effective-version.js";

type StatusDefaults = Record<string, Record<string, unknown>>;
const defaults = new Map<EmulationVersion, StatusDefaults>();

export function initialBuiltinStatus(resource: ResourceDefinition): Record<string, unknown> | undefined {
  if (resource.customResourceDefinition !== undefined || !resource.subresources?.includes("status")) return undefined;
  // Upstream defaults this phase when it decodes the claim, so the generated catalog does not hold it.
  if (resource.apiVersion === "v1" && resource.kind === "PersistentVolumeClaim") return { phase: "Pending" };
  const version = resource.schemaVersion ?? "1.37";
  let catalog = defaults.get(version);
  if (catalog === undefined) {
    catalog = JSON.parse(readFileSync(new URL(`../../upstream/v${version}/status-defaults.json`, import.meta.url), "utf8")) as StatusDefaults;
    defaults.set(version, catalog);
  }
  const status = catalog[resource.apiVersion + "/" + resource.kind];
  return status === undefined ? undefined : structuredClone(status);
}
