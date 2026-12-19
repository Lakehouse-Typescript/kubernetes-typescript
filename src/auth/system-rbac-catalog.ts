import { readFileSync } from "node:fs";
import type { EmulationVersion } from "../config/effective-version.js";

export interface BootstrapEntry {
  metadata: {
    name: string;
    namespace?: string;
    labels?: Record<string, string>;
    annotations?: Record<string, string>;
  };
  rules?: unknown[];
  aggregationRule?: { clusterRoleSelectors: unknown[] };
  roleRef?: Record<string, string>;
  subjects?: unknown[];
}

export const bootstrapKinds = ["clusterRoles", "clusterRoleBindings", "roles", "roleBindings"] as const;
export type BootstrapKind = (typeof bootstrapKinds)[number];
type BootstrapEntries = Record<BootstrapKind, BootstrapEntry[]>;
type BootstrapDifference = Record<BootstrapKind, { remove: string[]; upsert: BootstrapEntry[] }>;

interface BootstrapCatalog {
  base: BootstrapEntries;
  emulation136: BootstrapDifference;
  genericWorkload: Record<EmulationVersion, BootstrapDifference>;
  compositePodGroup: Record<string, unknown[]>;
}

let catalog: BootstrapCatalog | undefined;

function entryKey(entry: BootstrapEntry): string {
  return (entry.metadata.namespace ?? "") + "/" + entry.metadata.name;
}

function applyDifference(entries: BootstrapEntries, difference: BootstrapDifference): void {
  for (const kind of bootstrapKinds) {
    const current = new Map(entries[kind].map((entry) => [entryKey(entry), entry]));
    for (const key of difference[kind].remove) current.delete(key);
    for (const entry of difference[kind].upsert) current.set(entryKey(entry), structuredClone(entry));
    entries[kind] = [...current.values()];
  }
}

export function systemRbacEntries(version: EmulationVersion, genericWorkload: boolean, compositePodGroup: boolean): BootstrapEntries {
  catalog ??= JSON.parse(readFileSync(new URL("../../upstream/v1.37/rbac-bootstrap.json", import.meta.url), "utf8")) as BootstrapCatalog;
  const entries = structuredClone(catalog.base);
  if (version === "1.36") applyDifference(entries, catalog.emulation136);
  if (genericWorkload) applyDifference(entries, catalog.genericWorkload[version]);
  if (genericWorkload && compositePodGroup) {
    for (const role of entries.clusterRoles) {
      const additions = catalog.compositePodGroup[role.metadata.name];
      if (additions !== undefined) role.rules = [...(role.rules ?? []), ...structuredClone(additions)];
    }
  }
  return entries;
}
