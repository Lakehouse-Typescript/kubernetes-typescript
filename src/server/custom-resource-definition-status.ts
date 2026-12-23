import { isDeepStrictEqual } from "node:util";
import { defaultCustomResourceDefinition } from "../api/custom-resource-defaults.js";
import { record, records } from "../api/json.js";
import type { KubernetesObject, StatusCause } from "../api/types.js";
import { validDns1035Label } from "../api/validation-names.js";

export const customResourceCleanupFinalizer = "customresourcecleanup.apiextensions.k8s.io";
const approvalAnnotation = "api-approved.kubernetes.io";
const approvalDocumentation = "see https://github.com/kubernetes/enhancements/pull/1111";

type Fields = Record<string, unknown>;

export interface DefinitionCondition {
  type: string;
  status: "True" | "False" | "Unknown";
  reason: string;
  message: string;
}

export function definitionGroup(definition: KubernetesObject): string {
  return typeof definition.spec?.group === "string" ? definition.spec.group : "";
}

export function definitionConditionIsTrue(definition: KubernetesObject, type: string): boolean {
  return records(definition.status?.conditions).some((condition) => condition.type === type && condition.status === "True");
}

/** Returns the conditions with one of them set. Its transition time changes only with its status. */
export function withDefinitionCondition(conditions: unknown, condition: DefinitionCondition, now = new Date()): Fields[] {
  const current = records(conditions);
  const previous = current.find((entry) => entry.type === condition.type);
  const lastTransitionTime = previous?.status === condition.status && typeof previous.lastTransitionTime === "string"
    ? previous.lastTransitionTime : now.toISOString();
  const next = { ...previous, ...condition, lastTransitionTime };
  return previous === undefined ? [...current, next] : current.map((entry) => entry === previous ? next : entry);
}

function nameCauses(definition: KubernetesObject): StatusCause[] {
  const defaulted = structuredClone(definition);
  defaultCustomResourceDefinition(defaulted);
  const names = record(defaulted.spec?.names) ?? {}, causes: StatusCause[] = [];
  const label = "must be a DNS label of at most 63 characters that starts with a letter";
  const check = (value: unknown, field: string, mixedCase = false): void => {
    if (typeof value !== "string" || value === "") return;
    if (!validDns1035Label(mixedCase ? value.toLowerCase() : value)) {
      causes.push({ reason: "FieldValueInvalid", message: mixedCase ? "may have mixed case, but otherwise " + label : label, field });
    }
  };
  check(names.plural, "spec.names.plural");
  check(names.singular, "spec.names.singular");
  check(names.kind, "spec.names.kind", true);
  check(names.listKind, "spec.names.listKind", true);
  strings(names.shortNames).forEach((name, index) => check(name, `spec.names.shortNames[${index}]`));
  strings(names.categories).forEach((name, index) => check(name, `spec.names.categories[${index}]`));
  records(definition.spec?.versions).forEach((version, index) => check(version.name, `spec.versions[${index}].name`));
  if (names.kind !== "" && names.kind === names.listKind) {
    causes.push({ reason: "FieldValueInvalid", message: "kind and listKind may not be the same", field: "spec.names.listKind" });
  }
  if (!definitionGroup(definition).includes(".")) {
    causes.push({ reason: "FieldValueInvalid", message: "should be a domain with at least one dot", field: "spec.group" });
  }
  return causes;
}

/** Checks the names in a definition. An update may keep names that an older release accepted. */
export function definitionNameCauses(definition: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  const causes = nameCauses(definition);
  if (causes.length === 0 || previous === undefined) return causes;
  const tolerated = new Set(nameCauses(previous).map((cause) => cause.field));
  return causes.filter((cause) => !tolerated.has(cause.field));
}

interface Approval extends DefinitionCondition {
  missingOrInvalid: boolean;
}

function approval(definition: KubernetesObject): Approval | undefined {
  if (!/(?:^|\.)(?:k8s|kubernetes)\.io$/.test(definitionGroup(definition))) return undefined;
  const annotation = definition.metadata.annotations?.[approvalAnnotation] ?? "";
  const type = "KubernetesAPIApprovalPolicyConformant";
  const requirement = `protected groups must have approval annotation "${approvalAnnotation}"`;
  if (annotation === "") {
    return { type, status: "False", reason: "MissingAnnotation", message: `${requirement}, ${approvalDocumentation}`, missingOrInvalid: true };
  }
  if (annotation.startsWith("unapproved")) {
    return { type, status: "False", reason: "UnapprovedAnnotation", message: "not approved: " + JSON.stringify(annotation), missingOrInvalid: false };
  }
  if (URL.canParse(annotation) && new URL(annotation).host !== "") {
    return { type, status: "True", reason: "ApprovedAnnotation", message: "approved in " + annotation, missingOrInvalid: false };
  }
  return { type, status: "False", reason: "InvalidAnnotation", missingOrInvalid: true,
    message: `${requirement} with either a URL or a reason starting with "unapproved", ${approvalDocumentation}` };
}

/** Community groups need an approval annotation. An update may leave a missing or invalid one as it is. */
export function definitionApprovalCauses(definition: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  const next = approval(definition);
  if (next === undefined || !next.missingOrInvalid) return [];
  if (previous !== undefined && approval(previous)?.reason === next.reason) return [];
  return [{ reason: next.reason === "MissingAnnotation" ? "FieldValueRequired" : "FieldValueInvalid", message: next.message,
    field: `metadata.annotations[${approvalAnnotation}]` }];
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

/**
 * Accepts the requested names that no other definition of the group uses. A definition is established once
 * all its names have been accepted, and stays established when a later change asks for a name that is taken.
 */
export function definitionStatus(definition: KubernetesObject, others: KubernetesObject[], now = new Date()): Fields {
  const status = record(definition.status) ?? {};
  const defaulted = structuredClone(definition);
  defaultCustomResourceDefinition(defaulted);
  const requested = record(defaulted.spec?.names) ?? {}, previous = record(status.acceptedNames) ?? {};
  const resources = new Set<unknown>(), kinds = new Set<unknown>();
  for (const other of others) {
    const names = record(other.status?.acceptedNames) ?? {};
    for (const name of [names.plural, names.singular, ...strings(names.shortNames)]) resources.add(name);
    for (const name of [names.kind, names.listKind]) kinds.add(name);
  }
  for (const names of [resources, kinds]) {
    names.delete(undefined);
    names.delete("");
  }
  const accepted: Fields = { ...previous };
  let conflict: Pick<DefinitionCondition, "reason" | "message"> | undefined;
  const accept = (field: string, reason: string, used: Set<unknown>): void => {
    if (requested[field] !== previous[field] && used.has(requested[field])) {
      conflict = { reason, message: JSON.stringify(requested[field]) + " is already in use" };
    } else accepted[field] = requested[field];
  };
  accept("plural", "PluralConflict", resources);
  accept("singular", "SingularConflict", resources);
  const ownShortNames = new Set(strings(previous.shortNames));
  const taken = [...new Set(strings(requested.shortNames))].filter((name) => !ownShortNames.has(name) && resources.has(name));
  if (taken.length > 0) {
    const messages = taken.map((name) => JSON.stringify(name) + " is already in use");
    conflict = { reason: "ShortNamesConflict", message: messages.length === 1 ? messages[0]! : "[" + messages.join(", ") + "]" };
  } else accepted.shortNames = requested.shortNames;
  accept("kind", "KindConflict", kinds);
  accept("listKind", "ListKindConflict", kinds);
  accepted.categories = requested.categories;
  for (const [field, value] of Object.entries(accepted)) if (value === undefined || value === null) delete accepted[field];
  // Upstream always writes these two names.
  accepted.plural ??= "";
  accepted.kind ??= "";

  let conditions = withDefinitionCondition(status.conditions, conflict === undefined
    ? { type: "NamesAccepted", status: "True", reason: "NoConflicts", message: "no conflicts found" }
    : { type: "NamesAccepted", status: "False", ...conflict }, now);
  if (!definitionConditionIsTrue(definition, "Established")) {
    conditions = withDefinitionCondition(conditions, conflict === undefined
      ? { type: "Established", status: "True", reason: "InitialNamesAccepted", message: "the initial names have been accepted" }
      : { type: "Established", status: "False", reason: "NotAccepted", message: "not all names are accepted" }, now);
  }
  const conformance = approval(definition);
  if (conformance !== undefined) {
    const { missingOrInvalid: _missingOrInvalid, ...condition } = conformance;
    conditions = withDefinitionCondition(conditions, condition, now);
  }
  const versions = records(definition.spec?.versions);
  const storageVersion = versions.find((version) => version.storage === true)?.name;
  const storedVersions = strings(status.storedVersions);
  if (typeof storageVersion === "string" && !storedVersions.includes(storageVersion)) storedVersions.push(storageVersion);
  return { ...status, acceptedNames: structuredClone(accepted), conditions,
    observedGeneration: definition.metadata.generation ?? 1, storedVersions };
}

/** Returns the definition as it is served, which is under its accepted names. */
export function servedDefinition(definition: KubernetesObject): KubernetesObject {
  const accepted = record(definition.status?.acceptedNames);
  if (accepted === undefined || isDeepStrictEqual(accepted, definition.spec?.names)) return definition;
  return { ...definition, spec: { ...definition.spec, names: accepted } };
}

/** Marks a definition for deletion. The API server removes the finalizer after the last custom resource is gone. */
export function markDefinitionTerminating(definition: KubernetesObject, now = new Date()): void {
  definition.metadata.deletionTimestamp ??= now.toISOString();
  definition.metadata.finalizers = [...new Set([...(definition.metadata.finalizers ?? []), customResourceCleanupFinalizer])];
  setTerminating(definition, "True", "InstanceDeletionPending",
    "CustomResourceDefinition marked for deletion; CustomResource deletion will begin soon", now);
}

export function setTerminating(definition: KubernetesObject, status: "True" | "False", reason: string, message: string, now = new Date()): void {
  const conditions = withDefinitionCondition(definition.status?.conditions, { type: "Terminating", status, reason, message }, now);
  definition.status = { ...definition.status, conditions };
}
