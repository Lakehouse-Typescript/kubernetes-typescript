import { validateLabelSelector } from "./label-selector-validation.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validateDnsSubdomain } from "./validation-names.js";

const rbacGroup = "rbac.authorization.k8s.io";

function pathSegment(value: unknown): value is string {
  return typeof value === "string" && value !== "" && value !== "." && value !== ".." && !/[/%]/.test(value);
}

function add(causes: StatusCause[], field: string, message: string, reason = "FieldValueInvalid"): void {
  causes.push({ reason, field, message });
}

function policyRule(value: unknown, field: string, namespaced: boolean, causes: StatusCause[]): void {
  const rule = isRecord(value) ? value : {};
  const verbs = Array.isArray(rule.verbs) ? rule.verbs : [];
  const groups = Array.isArray(rule.apiGroups) ? rule.apiGroups : [];
  const resources = Array.isArray(rule.resources) ? rule.resources : [];
  const names = Array.isArray(rule.resourceNames) ? rule.resourceNames : [];
  const urls = Array.isArray(rule.nonResourceURLs) ? rule.nonResourceURLs : [];
  if (!verbs.length) add(causes, field + ".verbs", "must contain at least one verb", "FieldValueRequired");
  if (urls.length) {
    if (namespaced) add(causes, field + ".nonResourceURLs", "namespaced rules cannot apply to non-resource URLs");
    if (groups.length || resources.length || names.length) add(causes, field + ".nonResourceURLs", "cannot be combined with resource rules");
    return;
  }
  if (!groups.length) add(causes, field + ".apiGroups", "must contain at least one API group", "FieldValueRequired");
  if (!resources.length) add(causes, field + ".resources", "must contain at least one resource", "FieldValueRequired");
}

function bindingSubject(value: unknown, field: string, namespaced: boolean, causes: StatusCause[]): void {
  const subject = isRecord(value) ? value : {};
  if (typeof subject.name !== "string" || subject.name === "") add(causes, field + ".name", "is required", "FieldValueRequired");
  switch (subject.kind) {
    case "ServiceAccount":
      if (typeof subject.name === "string" && subject.name !== "" && !validateDnsSubdomain(subject.name)) {
        add(causes, field + ".name", "must be a valid DNS subdomain");
      }
      if (subject.apiGroup != null && subject.apiGroup !== "") add(causes, field + ".apiGroup", "must be empty", "FieldValueNotSupported");
      if (!namespaced && (typeof subject.namespace !== "string" || subject.namespace === "")) {
        add(causes, field + ".namespace", "is required for a cluster role binding", "FieldValueRequired");
      }
      break;
    case "User":
    case "Group":
      if (subject.apiGroup !== rbacGroup) add(causes, field + ".apiGroup", "must be " + rbacGroup, "FieldValueNotSupported");
      break;
    default:
      add(causes, field + ".kind", "must be ServiceAccount, User or Group", "FieldValueNotSupported");
  }
}

export function rbacCauses(object: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  if (object.metadata.name !== undefined && !pathSegment(object.metadata.name)) {
    add(causes, "metadata.name", "must be a valid path segment");
  }
  if (object.kind === "Role" || object.kind === "ClusterRole") {
    for (const [index, rule] of (Array.isArray(object.rules) ? object.rules : []).entries()) {
      policyRule(rule, "rules[" + index + "]", object.kind === "Role", causes);
    }
    if (object.kind === "ClusterRole" && object.aggregationRule != null) {
      const aggregation = isRecord(object.aggregationRule) ? object.aggregationRule : {};
      const selectors = Array.isArray(aggregation.clusterRoleSelectors) ? aggregation.clusterRoleSelectors : [];
      if (!selectors.length) add(causes, "aggregationRule.clusterRoleSelectors", "must contain at least one selector", "FieldValueRequired");
      const oldAggregation = isRecord(previous?.aggregationRule) ? previous.aggregationRule : {};
      const oldSelectors = Array.isArray(oldAggregation.clusterRoleSelectors) ? oldAggregation.clusterRoleSelectors : [];
      const oldCauses: StatusCause[] = [];
      oldSelectors.forEach((selector) => validateLabelSelector(selector, "", oldCauses));
      selectors.forEach((selector, index) => validateLabelSelector(selector, "aggregationRule.clusterRoleSelectors[" + index + "]", causes, oldCauses.length > 0));
    }
  } else if (object.kind === "RoleBinding" || object.kind === "ClusterRoleBinding") {
    const ref = isRecord(object.roleRef) ? object.roleRef : {};
    if (ref.apiGroup !== rbacGroup) add(causes, "roleRef.apiGroup", "must be " + rbacGroup, "FieldValueNotSupported");
    if (ref.kind !== "ClusterRole" && (object.kind !== "RoleBinding" || ref.kind !== "Role")) {
      add(causes, "roleRef.kind", object.kind === "RoleBinding" ? "must be Role or ClusterRole" : "must be ClusterRole", "FieldValueNotSupported");
    }
    if (ref.name == null || ref.name === "") add(causes, "roleRef.name", "is required", "FieldValueRequired");
    else if (!pathSegment(ref.name)) add(causes, "roleRef.name", "must be a valid path segment");
    for (const [index, subject] of (Array.isArray(object.subjects) ? object.subjects : []).entries()) {
      bindingSubject(subject, "subjects[" + index + "]", object.kind === "RoleBinding", causes);
    }
  }
  return causes;
}
