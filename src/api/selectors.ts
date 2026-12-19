import { ApiError } from "./errors.js";
import { record, records } from "./json.js";
import type { ResourceDefinition } from "./resources.js";
import { type KubernetesObject } from "./types.js";

type Operator = "equals" | "notEquals" | "in" | "notIn" | "exists" | "notExists" | "greaterThan" | "lessThan";

interface Requirement {
  key: string;
  operator: Operator;
  values: string[];
}

const labelNamePattern = /^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/;
const dnsSubdomainPattern = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?(?:\.[a-z0-9](?:[-a-z0-9]*[a-z0-9])?)*$/;

function validLabelKey(key: string): boolean {
  const parts = key.split("/");
  if (parts.length > 2) return false;
  const name = parts.at(-1) ?? "";
  const prefix = parts.length === 2 ? parts[0] : undefined;
  return name.length <= 63 && labelNamePattern.test(name) &&
    (prefix === undefined || (prefix.length <= 253 && dnsSubdomainPattern.test(prefix)));
}

function validLabelValue(value: string): boolean {
  return value === "" || (value.length <= 63 && labelNamePattern.test(value));
}

function selectorError(value: string): never {
  throw new ApiError("BadRequest", "invalid label selector: " + value);
}

function labelTokens(value: string): string[] {
  const tokens: string[] = [];
  for (let index = 0; index < value.length;) {
    const character = value[index]!;
    if (/[ \t\r\n]/.test(character)) {
      index += 1;
    } else if ("=!(),<>".includes(character)) {
      const pair = value.slice(index, index + 2);
      const token = pair === "!=" || pair === "==" ? pair : character;
      tokens.push(token);
      index += token.length;
    } else {
      const start = index;
      while (index < value.length && !/[ \t\r\n=!(),<>]/.test(value[index]!)) index += 1;
      tokens.push(value.slice(start, index));
    }
  }
  return tokens;
}

function integerLabel(value: string): bigint | undefined {
  if (!/^[+-]?\d+$/.test(value)) return undefined;
  const number = BigInt(value);
  return number >= -(1n << 63n) && number < (1n << 63n) ? number : undefined;
}

export function exactFieldSelectorValue(value: string | null, key: string): string | undefined {
  let requirements: Requirement[];
  try {
    requirements = parseFieldSelector(value);
  } catch {
    return undefined;
  }
  const matches = requirements.filter((requirement) => requirement.key === key);
  if (matches.length !== 1 || matches[0]?.operator !== "equals") return undefined;
  return matches[0].values[0];
}

export function parseLabelSelector(value: string | null): Requirement[] {
  if (value === null) return [];
  const tokens = labelTokens(value);
  const requirements: Requirement[] = [];
  const symbols = new Set(["=", "==", "!=", "!", "(", ")", ",", "<", ">"]);
  let index = 0;
  while (index < tokens.length) {
    const negative = tokens[index] === "!";
    if (negative) index += 1;
    const key = tokens[index++];
    if (key === undefined || symbols.has(key) || !validLabelKey(key)) selectorError(value);
    const next = tokens[index];
    if (next === undefined || next === ",") {
      requirements.push({ key, operator: negative ? "notExists" : "exists", values: [] });
    } else {
      if (negative) selectorError(value);
      const operator = tokens[index++];
      if (operator === "in" || operator === "notin") {
        if (tokens[index++] !== "(") selectorError(value);
        const values: string[] = [];
        let expectingValue = true;
        while (true) {
          const token = tokens[index++];
          if (token === undefined) selectorError(value);
          if (token === ")") {
            if (expectingValue) values.push("");
            break;
          }
          if (token === ",") {
            if (expectingValue) values.push("");
            expectingValue = true;
          } else {
            if (!expectingValue || symbols.has(token) || !validLabelValue(token)) selectorError(value);
            values.push(token);
            expectingValue = false;
          }
        }
        requirements.push({ key, operator: operator === "in" ? "in" : "notIn", values: [...new Set(values)] });
      } else {
        const operators: Record<string, Operator> = {
          "=": "equals", "==": "equals", "!=": "notEquals", ">": "greaterThan", "<": "lessThan",
        };
        const parsed = operator !== undefined && Object.hasOwn(operators, operator) ? operators[operator] : undefined;
        if (parsed === undefined) selectorError(value);
        const token = tokens[index];
        const operand = token === undefined || token === "," ? "" : tokens[index++]!;
        if (symbols.has(operand) || !validLabelValue(operand) ||
          ((parsed === "greaterThan" || parsed === "lessThan") && integerLabel(operand) === undefined)) selectorError(value);
        requirements.push({ key, operator: parsed, values: [operand] });
      }
    }
    if (index < tokens.length && (tokens[index++] !== "," || index === tokens.length)) selectorError(value);
  }
  return requirements;
}

function labelValue(labels: Record<string, unknown> | undefined, key: string): string | undefined {
  const value = labels?.[key];
  return typeof value === "string" ? value : undefined;
}

export function matchesLabels(object: KubernetesObject, requirements: Requirement[]): boolean {
  const labels = object.metadata.labels;
  for (const requirement of requirements) {
    const actual = labelValue(labels, requirement.key);
    switch (requirement.operator) {
      case "exists":
        if (actual === undefined) return false;
        break;
      case "notExists":
        if (actual !== undefined) return false;
        break;
      case "equals":
        if (actual !== requirement.values[0]) return false;
        break;
      case "notEquals":
        if (actual === requirement.values[0]) return false;
        break;
      case "in":
        if (actual === undefined || !requirement.values.includes(actual)) return false;
        break;
      case "notIn":
        if (actual !== undefined && requirement.values.includes(actual)) return false;
        break;
      case "greaterThan":
      case "lessThan": {
        const left = actual === undefined ? undefined : integerLabel(actual);
        const right = integerLabel(requirement.values[0] ?? "");
        if (left === undefined || right === undefined ||
          (requirement.operator === "greaterThan" ? left <= right : left >= right)) return false;
        break;
      }
    }
  }
  return true;
}

const metadataFields = ["metadata.name", "metadata.namespace"];
const eventReferenceFields = ["kind", "namespace", "name", "uid", "apiVersion", "resourceVersion", "fieldPath"];
const builtinFieldSelectors: Record<string, readonly string[]> = {
  "/Pod": [...metadataFields, "spec.nodeName", "spec.restartPolicy", "spec.schedulerName", "spec.serviceAccountName",
    "spec.hostNetwork", "status.phase", "status.podIP", "status.podIPs", "status.nominatedNodeName", "spec.host"],
  "/Node": ["metadata.name", "spec.unschedulable"],
  "/Namespace": ["metadata.name", "status.phase"],
  "/ReplicationController": [...metadataFields, "status.replicas"],
  "/Secret": [...metadataFields, "type"],
  "/Service": [...metadataFields, "spec.clusterIP", "spec.type"],
  "/Event": [...metadataFields, ...eventReferenceFields.map((field) => "involvedObject." + field),
    "reason", "reportingComponent", "source", "type"],
  "events.k8s.io/Event": [...metadataFields, ...eventReferenceFields.map((field) => "regarding." + field),
    "reason", "reportingController", "type"],
  "batch/Job": [...metadataFields, "status.successful"],
  "coordination.k8s.io/LeaseCandidate": [...metadataFields, "spec.leaseName"],
  "certificates.k8s.io/CertificateSigningRequest": ["metadata.name", "spec.signerName"],
  "certificates.k8s.io/ClusterTrustBundle": ["metadata.name", "spec.signerName"],
  "certificates.k8s.io/PodCertificateRequest": ["metadata.name", "spec.signerName", "spec.podName", "spec.nodeName"],
  "resource.k8s.io/ResourceSlice": ["metadata.name", "spec.nodeName", "spec.driver", "spec.pool.name"],
};

function fieldSelectorKey(resource: ResourceDefinition, key: string): string {
  const allowed = resource.customResourceDefinition !== undefined
    ? ["metadata.name", ...(resource.namespaced ? ["metadata.namespace"] : []), ...(resource.customSelectableFields ?? [])]
    : builtinFieldSelectors[resource.group + "/" + resource.kind] ?? metadataFields;
  if (!allowed.includes(key)) throw new ApiError("BadRequest", "field label not supported: " + key);
  return resource.group === "" && resource.kind === "Pod" && key === "spec.host" ? "spec.nodeName" : key;
}

function fieldValue(object: KubernetesObject, key: string): string {
  const coreKind = object.apiVersion === "v1" ? object.kind : undefined;
  if (coreKind === "Pod" && key === "status.podIPs") return "";
  if (coreKind === "Pod" && key === "status.podIP") {
    const ip = records(object.status?.podIPs)[0]?.ip;
    return typeof ip === "string" ? ip : "";
  }
  if (object.kind === "Job" && object.apiVersion.startsWith("batch/") && key === "status.successful") {
    return String(object.status?.succeeded ?? 0);
  }
  if (coreKind === "ReplicationController" && key === "status.replicas") return String(object.status?.replicas ?? 0);
  if ((coreKind === "Pod" && key === "spec.hostNetwork") || (coreKind === "Node" && key === "spec.unschedulable")) {
    const field = key.slice("spec.".length);
    return String(object.spec?.[field] === true);
  }
  if (coreKind === "Event" && key === "source") {
    const component = record(object.source)?.component;
    if (typeof component === "string" && component !== "") return component;
    return typeof object.reportingComponent === "string" ? object.reportingComponent : "";
  }
  let value: unknown = object;
  for (const segment of key.split(".")) {
    const current = record(value);
    if (current === undefined || !Object.hasOwn(current, segment)) return "";
    value = current[segment];
  }
  return typeof value === "string" || typeof value === "number" || typeof value === "boolean" ? String(value) : "";
}

export function parseFieldSelector(value: string | null, resource?: ResourceDefinition): Requirement[] {
  if (value === null || value === "") return [];
  const terms: string[] = [];
  let start = 0;
  let escaped = false;
  for (let index = 0; index < value.length; index += 1) {
    const character = value[index];
    if (escaped) escaped = false;
    else if (character === "\\") escaped = true;
    else if (character === ",") {
      terms.push(value.slice(start, index));
      start = index + 1;
    }
  }
  terms.push(value.slice(start));
  const requirements: Requirement[] = [];
  for (const term of terms) {
    if (term === "") continue;
    const match = /!=|==|=/.exec(term);
    if (match === null) throw new ApiError("BadRequest", "invalid field selector: " + value);
    const key = term.slice(0, match.index);
    const raw = term.slice(match.index + match[0].length);
    let operand = "";
    for (let index = 0; index < raw.length; index += 1) {
      const character = raw[index]!;
      if (character === "\\") {
        const next = raw[++index];
        if (next !== "\\" && next !== "," && next !== "=") {
          throw new ApiError("BadRequest", "invalid escape in field selector: " + value);
        }
        operand += next;
      } else {
        if (character === "=" || character === ",") throw new ApiError("BadRequest", "invalid field selector: " + value);
        operand += character;
      }
    }
    requirements.push({
      key: resource === undefined ? key : fieldSelectorKey(resource, key),
      operator: match[0] === "!=" ? "notEquals" : "equals", values: [operand],
    });
  }
  return requirements;
}

export function matchesFields(object: KubernetesObject, requirements: Requirement[]): boolean {
  return requirements.every((requirement) => {
    const actual = fieldValue(object, requirement.key);
    switch (requirement.operator) {
      case "equals":
        return actual === requirement.values[0];
      case "notEquals":
        return actual !== requirement.values[0];
      default:
        return false;
    }
  });
}
