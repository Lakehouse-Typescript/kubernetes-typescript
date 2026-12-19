import { record } from "../api/json.js";

interface PolicyRule {
  verbs: string[];
  apiGroups?: string[];
  resources?: string[];
  resourceNames?: string[];
  nonResourceURLs?: string[];
}

function stringList(value: unknown): string[] | undefined {
  if (value === undefined) return [];
  return Array.isArray(value) && value.every((item): item is string => typeof item === "string") ? value : undefined;
}

function breakdownRule(value: unknown): PolicyRule[] | undefined {
  const rule = record(value);
  if (rule === undefined) return undefined;
  const verbs = stringList(rule.verbs);
  const groups = stringList(rule.apiGroups);
  const resources = stringList(rule.resources);
  const names = stringList(rule.resourceNames);
  const urls = stringList(rule.nonResourceURLs);
  if (!verbs?.length || groups === undefined || resources === undefined || names === undefined || urls === undefined) return undefined;
  if (urls.length > 0) {
    if (groups.length || resources.length || names.length) return undefined;
    return urls.flatMap((url) => verbs.map((verb) => ({ verbs: [verb], nonResourceURLs: [url] })));
  }
  if (!groups.length || !resources.length) return undefined;
  const result: PolicyRule[] = [];
  for (const group of groups) {
    for (const resource of resources) {
      for (const verb of verbs) {
        for (const name of names.length ? names : [undefined]) {
          result.push({ verbs: [verb], apiGroups: [group], resources: [resource], ...(name === undefined ? {} : { resourceNames: [name] }) });
        }
      }
    }
  }
  return result;
}

function resourceCovers(granted: string, requested: string): boolean {
  if (granted === "*" || granted === requested) return true;
  const slash = requested.indexOf("/");
  return slash >= 0 && granted === "*/" + requested.slice(slash + 1);
}

function urlCovers(granted: string, requested: string): boolean {
  return granted === requested || (granted.endsWith("*") && requested.startsWith(granted.replace(/\*+$/, "")));
}

function covers(grantedValue: unknown, requested: PolicyRule): boolean {
  const granted = record(grantedValue);
  if (granted === undefined) return false;
  const verbs = stringList(granted.verbs);
  const groups = stringList(granted.apiGroups);
  const resources = stringList(granted.resources);
  const names = stringList(granted.resourceNames);
  const urls = stringList(granted.nonResourceURLs);
  if (!verbs || !groups || !resources || !names || !urls) return false;
  if (!verbs.includes("*") && !verbs.includes(requested.verbs[0]!)) return false;
  if (requested.nonResourceURLs !== undefined) {
    return groups.length === 0 && resources.length === 0 && names.length === 0 &&
      urls.some((url) => urlCovers(url, requested.nonResourceURLs![0]!));
  }
  if (urls.length > 0) return false;
  return (groups.includes("*") || groups.includes(requested.apiGroups![0]!)) &&
    resources.some((resource) => resourceCovers(resource, requested.resources![0]!)) &&
    (names.length === 0 || (requested.resourceNames !== undefined && names.includes(requested.resourceNames[0]!)));
}

// Kubernetes compares individual verb, group, resource and name combinations.
export function uncoveredPolicyRules(requested: readonly unknown[], granted: readonly unknown[], includeNonResource = true): unknown[] {
  const missing: unknown[] = [];
  for (const value of requested) {
    const rules = breakdownRule(value);
    if (rules === undefined || (!includeNonResource && rules.some((rule) => rule.nonResourceURLs !== undefined))) {
      missing.push(value);
      continue;
    }
    for (const rule of rules) {
      if (!granted.some((candidate) => covers(candidate, rule))) missing.push(rule);
    }
  }
  return missing;
}

export function policyRulesAreSubset(requested: readonly unknown[], granted: readonly unknown[], includeNonResource = true): boolean {
  return uncoveredPolicyRules(requested, granted, includeNonResource).length === 0;
}
