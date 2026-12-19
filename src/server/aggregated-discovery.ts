import { isRecord } from "../api/types.js";

export const aggregatedDiscoveryMediaType = "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList";

export function legacyResourcesToDiscovery(value: unknown): Array<Record<string, unknown>> | undefined {
  if (!Array.isArray(value) || value.some((entry) => !isRecord(entry) || typeof entry.name !== "string")) return undefined;
  const entries = value as Array<Record<string, unknown>>;
  const resources = new Map<string, Record<string, unknown>>();
  const responseKind = (entry: Record<string, unknown>): Record<string, unknown> => ({
    group: typeof entry.group === "string" ? entry.group : "",
    version: typeof entry.version === "string" ? entry.version : "",
    kind: typeof entry.kind === "string" ? entry.kind : "",
  });
  for (const entry of entries) {
    const name = String(entry.name);
    if (name.includes("/")) continue;
    resources.set(name, {
      resource: name, scope: entry.namespaced === true ? "Namespaced" : "Cluster", responseKind: responseKind(entry),
      verbs: entry.verbs ?? [], singularResource: entry.singularName ?? "",
      ...(entry.shortNames === undefined ? {} : { shortNames: entry.shortNames }),
      ...(entry.categories === undefined ? {} : { categories: entry.categories }),
    });
  }
  for (const entry of entries) {
    const name = String(entry.name);
    const slash = name.indexOf("/");
    if (slash < 0) continue;
    const parentName = name.slice(0, slash);
    const scope = entry.namespaced === true ? "Namespaced" : "Cluster";
    let parent = resources.get(parentName);
    if (parent === undefined) {
      parent = { resource: parentName, scope, responseKind: responseKind({}) };
      resources.set(parentName, parent);
    }
    if (parent.scope !== scope) return undefined;
    const subresources = Array.isArray(parent.subresources) ? parent.subresources : [];
    subresources.push({ subresource: name.slice(slash + 1), verbs: entry.verbs ?? [], responseKind: responseKind(entry) });
    parent.subresources = subresources;
  }
  return [...resources.values()];
}

export function remoteVersionDiscovery(value: unknown, group: string, version: string): Record<string, unknown> | undefined {
  if (!isRecord(value) || value.kind !== "APIGroupDiscoveryList" || !Array.isArray(value.items)) return undefined;
  for (const item of value.items) {
    if (!isRecord(item) || !isRecord(item.metadata) || item.metadata.name !== group || !Array.isArray(item.versions)) continue;
    const entry = item.versions.find((candidate: unknown) => isRecord(candidate) && candidate.version === version);
    if (isRecord(entry) && (Array.isArray(entry.resources) || entry.resources == null)) {
      return { ...structuredClone(entry), resources: structuredClone(entry.resources ?? []) };
    }
  }
  return undefined;
}
