import { isDeepStrictEqual } from "node:util";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";
import { mandatoryFlowControlSpec } from "./api-priority-and-fairness.js";

const flowControlApiVersion = "flowcontrol.apiserver.k8s.io/v1";
const preserveZeroConcurrencySharesAnnotation = "flowcontrol.k8s.io/v1beta3-preserve-zero-concurrency-shares";
const maxFlowSchemaMatchingPrecedence = 10_000;
const supportedVerbs = new Set([
  "get",
  "list",
  "create",
  "update",
  "delete",
  "deletecollection",
  "patch",
  "watch",
  "proxy",
]);
const subjectFields = ["serviceAccount", "user", "group"] as const;

function cause(
  causes: StatusCause[],
  reason: string,
  message: string,
  field: string,
): void {
  causes.push({ reason, message, field });
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function dnsLabel(value: string): boolean {
  return value.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
}

function dnsSubdomain(value: string): boolean {
  return value.length <= 253 && value.split(".").every(dnsLabel);
}

function validateStringSet(
  values: string[],
  path: string,
  fieldName: string,
  causes: StatusCause[],
  supported?: Set<string>,
): void {
  if (values.length === 0) {
    cause(causes, "FieldValueRequired", `${fieldName} must contain at least one value`, path);
    return;
  }
  if (values.includes("*")) {
    if (values.length > 1) cause(causes, "FieldValueInvalid", "if '*' is present, it must be the only value", path);
    return;
  }
  if (supported !== undefined && values.some((value) => !supported.has(value))) {
    cause(causes, "FieldValueNotSupported", `${fieldName} contains an unsupported value`, path);
  }
}

function validateSubject(subject: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  const kind = subject.kind;
  if (kind !== "ServiceAccount" && kind !== "User" && kind !== "Group") {
    cause(causes, "FieldValueNotSupported", "must be ServiceAccount, User, or Group", `${path}.kind`);
    return;
  }
  const selectedField = kind === "ServiceAccount" ? "serviceAccount" : kind.toLowerCase();
  for (const field of subjectFields) {
    const value = subject[field];
    if (field !== selectedField && value !== undefined && value !== null) {
      cause(causes, "FieldValueForbidden", `${field} is forbidden when subject kind is ${kind}`, `${path}.${field}`);
    }
  }
  const identity = isRecord(subject[selectedField]) ? subject[selectedField] : undefined;
  if (identity === undefined) {
    cause(causes, "FieldValueRequired", `${selectedField} is required when subject kind is ${kind}`, `${path}.${selectedField}`);
    return;
  }
  const name = identity.name;
  if (typeof name !== "string" || name.length === 0) {
    cause(causes, "FieldValueRequired", "name is required", `${path}.${selectedField}.name`);
  } else if (kind === "ServiceAccount" && name !== "*" && !dnsSubdomain(name)) {
    cause(causes, "FieldValueInvalid", "must be a DNS subdomain or '*'", `${path}.${selectedField}.name`);
  }
  if (kind === "ServiceAccount") {
    const namespace = identity.namespace;
    if (typeof namespace !== "string" || namespace.length === 0) {
      cause(causes, "FieldValueRequired", "namespace is required for a service account", `${path}.serviceAccount.namespace`);
    } else if (!dnsLabel(namespace)) {
      cause(causes, "FieldValueInvalid", "must be a DNS label", `${path}.serviceAccount.namespace`);
    }
  }
}

function validateResourceRule(rule: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  validateStringSet(strings(rule.verbs), `${path}.verbs`, "verbs", causes, supportedVerbs);
  validateStringSet(strings(rule.apiGroups), `${path}.apiGroups`, "apiGroups", causes);
  validateStringSet(strings(rule.resources), `${path}.resources`, "resources", causes);
  const namespaces = strings(rule.namespaces);
  if (namespaces.length === 0 && rule.clusterScope !== true) {
    cause(causes, "FieldValueRequired", "resource rules that are not cluster scoped must supply at least one namespace", `${path}.namespaces`);
  } else if (namespaces.includes("*")) {
    if (namespaces.length > 1) cause(causes, "FieldValueInvalid", "if '*' is present, it must be the only namespace", `${path}.namespaces`);
  } else {
    namespaces.forEach((namespace, index) => {
      if (!dnsLabel(namespace)) {
        cause(causes, "FieldValueInvalid", "must be '*' or a DNS label", `${path}.namespaces[${index}]`);
      }
    });
  }
}

function validateNonResourcePath(value: string, path: string, causes: StatusCause[]): void {
  if (value.length === 0) {
    cause(causes, "FieldValueInvalid", "must not be empty", path);
    return;
  }
  if (value === "/") return;
  if (!value.startsWith("/")) cause(causes, "FieldValueInvalid", "must start with slash", path);
  if (value.includes(" ")) cause(causes, "FieldValueInvalid", "must not contain whitespace", path);
  if (value.includes("//")) cause(causes, "FieldValueInvalid", "must not contain double slash", path);
  const wildcardCount = [...value].filter((character) => character === "*").length;
  if (wildcardCount > 1 || (wildcardCount === 1 && !value.endsWith("/*"))) {
    cause(causes, "FieldValueInvalid", "wildcard can only do suffix matching", path);
  }
}

function validateNonResourceRule(rule: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  validateStringSet(strings(rule.verbs), `${path}.verbs`, "verbs", causes, supportedVerbs);
  const urls = strings(rule.nonResourceURLs);
  if (urls.length === 0) {
    cause(causes, "FieldValueRequired", "nonResourceURLs must contain at least one value", `${path}.nonResourceURLs`);
  } else if (urls.includes("*")) {
    if (urls.length > 1) cause(causes, "FieldValueInvalid", "if '*' is present, it must be the only URL", `${path}.nonResourceURLs`);
  } else {
    urls.forEach((value, index) => validateNonResourcePath(value, `${path}.nonResourceURLs[${index}]`, causes));
  }
}

function validateFlowSchema(object: KubernetesObject, causes: StatusCause[]): void {
  const name = object.metadata.name ?? "";
  if (!dnsSubdomain(name)) {
    cause(causes, "FieldValueInvalid", "must be a DNS subdomain", "metadata.name");
  }
  const spec = isRecord(object.spec) ? object.spec : {};
  const precedence = spec.matchingPrecedence;
  if (
    typeof precedence !== "number" ||
    !Number.isInteger(precedence) ||
    precedence <= 0 ||
    precedence > maxFlowSchemaMatchingPrecedence
  ) {
    cause(
      causes,
      "FieldValueInvalid",
      `must be a positive value no greater than ${maxFlowSchemaMatchingPrecedence}`,
      "spec.matchingPrecedence",
    );
  } else if (precedence === 1 && name !== "exempt") {
    cause(causes, "FieldValueInvalid", "only the schema named 'exempt' may have matchingPrecedence 1", "spec.matchingPrecedence");
  }
  const distinguisher = isRecord(spec.distinguisherMethod) ? spec.distinguisherMethod.type : undefined;
  if (distinguisher !== undefined && distinguisher !== "ByUser" && distinguisher !== "ByNamespace") {
    cause(causes, "FieldValueNotSupported", "must be ByUser or ByNamespace", "spec.distinguisherMethod.type");
  }
  const priorityLevel = isRecord(spec.priorityLevelConfiguration) ? spec.priorityLevelConfiguration.name : undefined;
  if (typeof priorityLevel !== "string" || priorityLevel.length === 0) {
    cause(causes, "FieldValueRequired", "must reference a priority level", "spec.priorityLevelConfiguration.name");
  } else if (!dnsSubdomain(priorityLevel)) {
    cause(causes, "FieldValueInvalid", "must be a DNS subdomain", "spec.priorityLevelConfiguration.name");
  }
  records(spec.rules).forEach((rule, index) => {
    const path = `spec.rules[${index}]`;
    const subjects = records(rule.subjects);
    if (subjects.length === 0) {
      cause(causes, "FieldValueRequired", "subjects must contain at least one value", `${path}.subjects`);
    }
    subjects.forEach((subject, subjectIndex) => validateSubject(subject, `${path}.subjects[${subjectIndex}]`, causes));
    const resourceRules = records(rule.resourceRules);
    const nonResourceRules = records(rule.nonResourceRules);
    if (resourceRules.length === 0 && nonResourceRules.length === 0) {
      cause(causes, "FieldValueRequired", "at least one resourceRules or nonResourceRules entry is required", path);
    }
    resourceRules.forEach((entry, ruleIndex) =>
      validateResourceRule(entry, `${path}.resourceRules[${ruleIndex}]`, causes));
    nonResourceRules.forEach((entry, ruleIndex) =>
      validateNonResourceRule(entry, `${path}.nonResourceRules[${ruleIndex}]`, causes));
  });
  const mandatorySpec = mandatoryFlowControlSpec("FlowSchema", name);
  if (mandatorySpec !== undefined && !isDeepStrictEqual(spec, mandatorySpec)) {
    cause(causes, "FieldValueInvalid", `spec of '${name}' must equal the fixed value`, "spec");
  }
  validateStatusConditions(object, "status", causes);
}

function validatePercent(value: unknown, path: string, causes: StatusCause[]): void {
  if (typeof value === "number" && (!Number.isInteger(value) || value < 0 || value > 100)) {
    cause(causes, "FieldValueInvalid", "must be between 0 and 100, inclusive", path);
  }
}

function validateExempt(exempt: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  const shares = exempt.nominalConcurrencyShares;
  if (typeof shares === "number" && (!Number.isInteger(shares) || shares < 0)) {
    cause(causes, "FieldValueInvalid", "must be a non-negative integer", `${path}.nominalConcurrencyShares`);
  }
  validatePercent(exempt.lendablePercent, `${path}.lendablePercent`, causes);
}

function validatePriorityLevel(object: KubernetesObject, causes: StatusCause[]): void {
  const name = object.metadata.name ?? "";
  if (!dnsSubdomain(name)) {
    cause(causes, "FieldValueInvalid", "must be a DNS subdomain", "metadata.name");
  }
  const annotations = isRecord(object.metadata.annotations) ? object.metadata.annotations : undefined;
  if (annotations !== undefined && Object.hasOwn(annotations, preserveZeroConcurrencySharesAnnotation)) {
    cause(
      causes,
      "FieldValueForbidden",
      `annotation '${preserveZeroConcurrencySharesAnnotation}' is forbidden`,
      "metadata.annotations",
    );
  }
  const spec = isRecord(object.spec) ? object.spec : {};
  const type = spec.type;
  if ((name === "exempt") !== (type === "Exempt")) {
    cause(causes, "FieldValueInvalid", "must be 'Exempt' if and only if name is 'exempt'", "spec.type");
  }
  if (type === "Exempt") {
    if (spec.limited !== undefined && spec.limited !== null) {
      cause(causes, "FieldValueForbidden", "must be nil if the type is not Limited", "spec.limited");
    }
    if (isRecord(spec.exempt)) validateExempt(spec.exempt, "spec.exempt", causes);
  } else if (type === "Limited") {
    if (spec.exempt !== undefined && spec.exempt !== null) {
      cause(causes, "FieldValueForbidden", "must be nil if the type is Limited", "spec.exempt");
    }
    const limited = isRecord(spec.limited) ? spec.limited : undefined;
    if (limited === undefined) {
      cause(causes, "FieldValueRequired", "must not be empty when type is Limited", "spec.limited");
    } else {
      const shares = limited.nominalConcurrencyShares;
      if (typeof shares === "number" && (!Number.isInteger(shares) || shares < 0)) {
        cause(causes, "FieldValueInvalid", "must be a non-negative integer", "spec.limited.nominalConcurrencyShares");
      }
      validatePercent(limited.lendablePercent, "spec.limited.lendablePercent", causes);
      const borrowingLimit = limited.borrowingLimitPercent;
      if (typeof borrowingLimit === "number" && (!Number.isInteger(borrowingLimit) || borrowingLimit < 0)) {
        cause(causes, "FieldValueInvalid", "if specified, must be a non-negative integer", "spec.limited.borrowingLimitPercent");
      }
      const response = isRecord(limited.limitResponse) ? limited.limitResponse : undefined;
      if (response === undefined) {
        cause(causes, "FieldValueRequired", "limitResponse is required", "spec.limited.limitResponse");
      } else if (response.type === "Reject") {
        if (response.queuing !== undefined && response.queuing !== null) {
          cause(causes, "FieldValueForbidden", "must be nil when limitResponse.type is Reject", "spec.limited.limitResponse.queuing");
        }
      } else if (response.type === "Queue") {
        const queuing = isRecord(response.queuing) ? response.queuing : undefined;
        if (queuing === undefined) {
          cause(causes, "FieldValueRequired", "queuing is required when limitResponse.type is Queue", "spec.limited.limitResponse.queuing");
        } else {
          const queues = queuing.queues;
          const handSize = queuing.handSize;
          const queueLengthLimit = queuing.queueLengthLimit;
          if (typeof queues !== "number" || !Number.isInteger(queues) || queues <= 0 || queues > 10_000_000) {
            cause(causes, "FieldValueInvalid", "must be positive and no greater than 10000000", "spec.limited.limitResponse.queuing.queues");
          }
          if (typeof handSize !== "number" || !Number.isInteger(handSize) || handSize <= 0 ||
            (typeof queues === "number" && handSize > queues)) {
            cause(causes, "FieldValueInvalid", "must be positive and no greater than queues", "spec.limited.limitResponse.queuing.handSize");
          }
          if (typeof queues === "number" && queues > 0 && typeof handSize === "number" &&
            handSize > 0 && Math.ceil(Math.log2(queues) * handSize) > 60) {
            cause(causes, "FieldValueInvalid", "shuffle sharding requires more than 60 bits of entropy", "spec.limited.limitResponse.queuing.handSize");
          }
          if (typeof queueLengthLimit !== "number" || !Number.isInteger(queueLengthLimit) || queueLengthLimit <= 0) {
            cause(causes, "FieldValueInvalid", "must be positive", "spec.limited.limitResponse.queuing.queueLengthLimit");
          }
        }
      } else {
        cause(causes, "FieldValueNotSupported", "must be Queue or Reject", "spec.limited.limitResponse.type");
      }
    }
  } else {
    cause(causes, "FieldValueNotSupported", "must be Exempt or Limited", "spec.type");
  }
  const mandatorySpec = mandatoryFlowControlSpec("PriorityLevelConfiguration", name);
  if (mandatorySpec !== undefined) {
    const comparable = structuredClone(spec);
    if (Object.hasOwn(mandatorySpec, "exempt")) comparable.exempt = structuredClone(mandatorySpec.exempt);
    else delete comparable.exempt;
    if (!isDeepStrictEqual(comparable, mandatorySpec)) {
      cause(causes, "FieldValueInvalid", name === "exempt"
        ? "spec except for the exempt configuration must equal the fixed value"
        : `spec of '${name}' must equal the fixed value`, "spec");
    }
  }
  validateStatusConditions(object, "status", causes);
}

function validateStatusConditions(object: KubernetesObject, field: "status", causes: StatusCause[]): void {
  const status = isRecord(object[field]) ? object[field] : {};
  const conditionField = "conditions";
  const seen = new Set<string>();
  records(status[conditionField]).forEach((condition, index) => {
    const type = condition.type;
    if (typeof type !== "string" || type.length === 0) {
      cause(causes, "FieldValueRequired", "type is required", `status.${conditionField}[${index}].type`);
    } else if (seen.has(type)) {
      cause(causes, "FieldValueDuplicate", "condition type must be unique", `status.${conditionField}[${index}].type`);
    } else {
      seen.add(type);
    }
  });
}

export function validateFlowControlObject(object: KubernetesObject): StatusCause[] {
  if (object.apiVersion !== flowControlApiVersion) return [];
  const causes: StatusCause[] = [];
  if (object.kind === "FlowSchema") validateFlowSchema(object, causes);
  if (object.kind === "PriorityLevelConfiguration") validatePriorityLevel(object, causes);
  return causes;
}
import { records } from "../api/json.js";
