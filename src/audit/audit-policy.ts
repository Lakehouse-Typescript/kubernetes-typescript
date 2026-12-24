import { record } from "../api/json.js";
import { parseGoYamlConfiguration } from "../util/go-yaml.js";
import { readFileSync } from "node:fs";

export type AuditLevel = "None" | "Metadata" | "Request" | "RequestResponse";
export type AuditStage = "RequestReceived" | "ResponseStarted" | "ResponseComplete" | "Panic";

export interface AuditGroupResources {
  group: string;
  resources: string[];
  resourceNames: string[];
}

export interface AuditPolicyRule {
  level: AuditLevel;
  users: string[];
  userGroups: string[];
  verbs: string[];
  resources: AuditGroupResources[];
  namespaces: string[];
  nonResourceURLs: string[];
  omitStages: AuditStage[];
  omitManagedFields?: boolean;
}

export interface AuditPolicy {
  rules: AuditPolicyRule[];
  omitStages: AuditStage[];
  omitManagedFields: boolean;
}

export interface AuditRequestMatch {
  username: string;
  groups: string[];
  verb: string;
  nonResourceURL?: string;
  group?: string;
  resource?: string;
  subresource?: string;
  namespace?: string;
  name?: string;
}

const levels = new Set<AuditLevel>(["None", "Metadata", "Request", "RequestResponse"]);
const stages = new Set<AuditStage>(["RequestReceived", "ResponseStarted", "ResponseComplete", "Panic"]);


function stringArray(value: unknown, field: string, optional = true): string[] {
  if (value === undefined && optional) return [];
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string")) {
    throw new Error("audit policy " + field + " must be an array of strings");
  }
  return value as string[];
}

function stageArray(value: unknown, field: string): AuditStage[] {
  const entries = stringArray(value, field);
  for (const entry of entries) {
    if (!stages.has(entry as AuditStage)) throw new Error("audit policy " + field + " contains an unsupported stage " + entry);
  }
  return entries as AuditStage[];
}

function level(value: unknown, field: string): AuditLevel {
  if (typeof value !== "string" || !levels.has(value as AuditLevel)) {
    throw new Error("audit policy " + field + " must be None, Metadata, Request, or RequestResponse");
  }
  return value as AuditLevel;
}

function parseResourceRules(value: unknown, field: string): AuditGroupResources[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error("audit policy " + field + " must be an array");
  return value.map((entry, index) => {
    const rule = record(entry);
    if (rule === undefined) throw new Error("audit policy " + field + "[" + index + "] must be an object");
    const group = rule.group === undefined ? "" : rule.group;
    if (typeof group !== "string") throw new Error("audit policy " + field + "[" + index + "].group must be a string");
    const resources = stringArray(rule.resources, field + "[" + index + "].resources");
    const resourceNames = stringArray(rule.resourceNames, field + "[" + index + "].resourceNames");
    if (group.includes("/") || (group.includes("*") && group !== "*")) {
      throw new Error("audit policy " + field + "[" + index + "].group must be an API group name or *");
    }
    for (const [resourceIndex, pattern] of resources.entries()) {
      const segments = pattern.split("/");
      const wildcard = pattern.includes("*");
      const validWildcard = pattern === "*" || (
        segments.length === 2 &&
        segments.every((segment) => segment !== "") &&
        ((segments[0] === "*" && segments[1] !== "*") || (segments[0] !== "*" && segments[1] === "*"))
      );
      if (
        pattern === "" ||
        segments.length > 2 ||
        segments.some((segment) => segment === "") ||
        (wildcard && !validWildcard)
      ) {
        throw new Error("audit policy " + field + "[" + index + "].resources[" + resourceIndex + "] is not a valid resource pattern");
      }
    }
    if (resourceNames.length > 0 && resources.length === 0) {
      throw new Error("audit policy " + field + "[" + index + "].resourceNames requires resources");
    }
    return { group, resources, resourceNames };
  });
}

function parseRule(value: unknown, index: number): AuditPolicyRule {
  const rule = record(value);
  if (rule === undefined) throw new Error("audit policy rules[" + index + "] must be an object");
  const resources = parseResourceRules(rule.resources, "rules[" + index + "].resources");
  const nonResourceURLs = stringArray(rule.nonResourceURLs, "rules[" + index + "].nonResourceURLs");
  if (resources.length > 0 && nonResourceURLs.length > 0) {
    throw new Error("audit policy rules[" + index + "] cannot combine resources and nonResourceURLs");
  }
  for (const pattern of nonResourceURLs) {
    if (!pattern.startsWith("/")) {
      throw new Error("audit policy rules[" + index + "] nonResourceURLs must begin with /");
    }
    const wildcard = pattern.indexOf("*");
    if (wildcard !== -1 && (wildcard !== pattern.length - 1 || pattern.indexOf("*", wildcard + 1) !== -1)) {
      throw new Error("audit policy rules[" + index + "] nonResourceURLs may use * only as the final character");
    }
  }
  if (rule.omitManagedFields !== undefined && typeof rule.omitManagedFields !== "boolean") {
    throw new Error("audit policy rules[" + index + "].omitManagedFields must be a boolean");
  }
  return {
    level: level(rule.level, "rules[" + index + "].level"),
    users: stringArray(rule.users, "rules[" + index + "].users"),
    userGroups: stringArray(rule.userGroups, "rules[" + index + "].userGroups"),
    verbs: stringArray(rule.verbs, "rules[" + index + "].verbs"),
    resources,
    namespaces: stringArray(rule.namespaces, "rules[" + index + "].namespaces"),
    nonResourceURLs,
    omitStages: stageArray(rule.omitStages, "rules[" + index + "].omitStages"),
    ...(typeof rule.omitManagedFields === "boolean" ? { omitManagedFields: rule.omitManagedFields } : {}),
  };
}

export function loadAuditPolicy(path: string): AuditPolicy {
  let value: unknown;
  try {
    value = parseGoYamlConfiguration(readFileSync(path, "utf8"));
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid YAML";
    throw new Error("could not read audit policy " + path + ": " + detail, { cause: error });
  }
  const policy = record(value);
  if (policy === undefined || policy.apiVersion !== "audit.k8s.io/v1" || policy.kind !== "Policy") {
    throw new Error("audit policy must be an audit.k8s.io/v1 Policy object");
  }
  if (!Array.isArray(policy.rules) || policy.rules.length === 0) {
    throw new Error("audit policy rules must contain at least one rule");
  }
  if (policy.omitManagedFields !== undefined && typeof policy.omitManagedFields !== "boolean") {
    throw new Error("audit policy omitManagedFields must be a boolean");
  }
  return {
    rules: policy.rules.map(parseRule),
    omitStages: stageArray(policy.omitStages, "omitStages"),
    omitManagedFields: policy.omitManagedFields === true,
  };
}

function matchPattern(pattern: string, value: string): boolean {
  if (pattern === "*") return true;
  if (pattern.endsWith("*")) return value.startsWith(pattern.slice(0, -1));
  return pattern === value;
}

function matchResourcePattern(pattern: string, resource: AuditRequestMatch): boolean {
  const base = resource.resource ?? "";
  const full = resource.subresource === undefined ? base : base + "/" + resource.subresource;
  return pattern === "*" ||
    pattern === full ||
    (resource.subresource !== undefined && pattern === base + "/*") ||
    (resource.subresource !== undefined && pattern === "*/" + resource.subresource);
}

function ruleMatches(rule: AuditPolicyRule, request: AuditRequestMatch): boolean {
  if (rule.users.length > 0 && !rule.users.some((name) => name === request.username || name === "*")) return false;
  if (rule.userGroups.length > 0 && !rule.userGroups.some((group) => request.groups.includes(group) || group === "*")) return false;
  if (rule.verbs.length > 0 && !rule.verbs.some((verb) => verb === request.verb || verb === "*")) return false;

  if (rule.nonResourceURLs.length > 0) {
    return rule.namespaces.length === 0 && request.nonResourceURL !== undefined &&
      rule.nonResourceURLs.some((pattern) => matchPattern(pattern, request.nonResourceURL ?? ""));
  }
  if (rule.resources.length === 0) {
    if (rule.namespaces.length === 0) return true;
    if (request.nonResourceURL !== undefined || request.resource === undefined) return false;
    return rule.namespaces.includes(request.namespace ?? "");
  }
  if (request.nonResourceURL !== undefined || request.resource === undefined) return false;
  if (rule.namespaces.length > 0 && !rule.namespaces.includes(request.namespace ?? "")) return false;

  return rule.resources.some((resourceRule) => {
    if (resourceRule.group !== "*" && resourceRule.group !== (request.group ?? "")) return false;
    if (resourceRule.resources.length > 0 && !resourceRule.resources.some((pattern) => matchResourcePattern(pattern, request))) return false;
    if (resourceRule.resourceNames.length > 0 && (request.name === undefined || !resourceRule.resourceNames.includes(request.name))) return false;
    return true;
  });
}

export function matchingAuditRule(policy: AuditPolicy, request: AuditRequestMatch): AuditPolicyRule {
  return policy.rules.find((rule) => ruleMatches(rule, request)) ?? {
    level: "None",
    users: [],
    userGroups: [],
    verbs: [],
    resources: [],
    namespaces: [],
    nonResourceURLs: [],
    omitStages: [],
  };
}
