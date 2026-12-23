import { record } from "../api/json.js";
import { ApiError, invalid } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, StatusCause } from "../api/types.js";
import type { AuthorizationAttributes, RbacAuthorizer } from "../auth/rbac-authorizer.js";
import type { UserInfo } from "../auth/authentication.js";
import type { ObjectStore } from "../storage/object-store.js";
import type { Environment } from "@marcbachmann/cel-js";
import { CelCostBudget, celCostBudget, CelCostError, celMatchConditionCostBudget, shareCelBudget } from "../server/kubernetes-cel-cost.js";
import { policyExpressionEvaluator } from "./policy-variables.js";
import { policyMatchConditions } from "./policy-match-conditions.js";
import { connectObjectSelectorMatches, connectWireObject, podConnectKind, proxyConnectKind } from "../api/connect-options.js";

const admissionRegistrationGroup = "admissionregistration.k8s.io";
const failureAuditAnnotation = "validation.policy.admission.k8s.io/validation_failure";

type RecordValue = Record<string, unknown>;
type PolicyOperation = "CREATE" | "UPDATE" | "DELETE" | "CONNECT";

export interface ValidatingAdmissionPolicyRequest {
  uid: string;
  resource: ResourceDefinition;
  route: {
    namespace?: string;
    name?: string;
    subresource?: string;
  };
  operation: PolicyOperation;
  object?: KubernetesObject;
  oldObject?: KubernetesObject;
  user: UserInfo;
  dryRun: boolean;
  options?: unknown;
  admissionWarnings: string[];
  convertParameter?: (
    object: KubernetesObject,
    resource: ResourceDefinition,
    namespace: string | undefined,
  ) => Promise<KubernetesObject>;
  evaluateExpression: (expression: string, context: Record<string, unknown>) => unknown;
  addAuditAnnotation: (key: string, value: string) => void;
}

export class AdmissionPolicyAuthorizationDecision {
  constructor(private readonly result: Promise<boolean>) {}

  async allowed(): Promise<boolean> {
    try {
      return await this.result;
    } catch {
      return false;
    }
  }

  async denied(): Promise<boolean> {
    try {
      return !(await this.result);
    } catch {
      return false;
    }
  }

  async errored(): Promise<boolean> {
    try {
      await this.result;
      return false;
    } catch {
      return true;
    }
  }

  async reason(): Promise<string> {
    try {
      return (await this.result) ? "RBAC: allowed" : "RBAC: denied";
    } catch {
      return "RBAC: authorization check failed";
    }
  }

  async error(): Promise<string> {
    try {
      await this.result;
      return "";
    } catch (error) {
      return error instanceof Error ? error.message : String(error);
    }
  }
}

export class AdmissionPolicyResourceCheck {
  constructor(
    private readonly authorizer: RbacAuthorizer,
    private readonly user: UserInfo,
    private readonly attributes: Omit<AuthorizationAttributes, "verb">,
  ) {}

  group(group: string): AdmissionPolicyResourceCheck {
    return this.with({ group });
  }

  resource(resource: string): AdmissionPolicyResourceCheck {
    if (resource.trim() === "") throw new Error("resource must not be empty");
    return this.with({ resource });
  }

  namespace(namespace: string): AdmissionPolicyResourceCheck {
    return this.with({ namespace });
  }

  name(name: string): AdmissionPolicyResourceCheck {
    return this.with({ name });
  }

  subresource(subresource: string): AdmissionPolicyResourceCheck {
    return this.with({ subresource });
  }

  fieldSelector(fieldSelector: string): AdmissionPolicyResourceCheck {
    return this.with({ fieldSelector });
  }

  labelSelector(labelSelector: string): AdmissionPolicyResourceCheck {
    return this.with({ labelSelector });
  }

  check(verb: string): AdmissionPolicyAuthorizationDecision {
    return new AdmissionPolicyAuthorizationDecision(
      this.authorizer.isAllowed(this.user, { ...this.attributes, verb }),
    );
  }

  private with(attributes: Partial<AuthorizationAttributes>): AdmissionPolicyResourceCheck {
    return new AdmissionPolicyResourceCheck(this.authorizer, this.user, { ...this.attributes, ...attributes });
  }
}

export class AdmissionPolicyPathCheck {
  constructor(private readonly authorizer: RbacAuthorizer, private readonly user: UserInfo, private readonly path: string) {}

  check(verb: string): AdmissionPolicyAuthorizationDecision {
    return new AdmissionPolicyAuthorizationDecision(this.authorizer.isAllowed(this.user, { verb, nonResourceURL: this.path }));
  }
}

export class AdmissionPolicyAuthorizer {
  readonly requestResource: AdmissionPolicyResourceCheck;

  constructor(
    private readonly authorizer: RbacAuthorizer,
    private readonly user: UserInfo,
    private readonly requestAttributes: Omit<AuthorizationAttributes, "verb">,
  ) {
    this.requestResource = new AdmissionPolicyResourceCheck(authorizer, user, requestAttributes);
  }

  group(group: string): AdmissionPolicyResourceCheck {
    return new AdmissionPolicyResourceCheck(this.authorizer, this.user, { group });
  }

  path(path: string): AdmissionPolicyPathCheck {
    if (path.trim() === "") throw new Error("path must not be empty");
    return new AdmissionPolicyPathCheck(this.authorizer, this.user, path);
  }

  serviceAccount(namespace: string, name: string): AdmissionPolicyAuthorizer {
    const label = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/;
    if (name.length > 253 || !name.split(".").every((part) => part.length <= 63 && label.test(part))) {
      throw new Error("Invalid service account name");
    }
    if (namespace.length > 63 || !label.test(namespace)) throw new Error("Invalid service account namespace");
    return new AdmissionPolicyAuthorizer(this.authorizer, {
      username: "system:serviceaccount:" + namespace + ":" + name,
      groups: ["system:serviceaccounts", "system:serviceaccounts:" + namespace, "system:authenticated"],
    }, this.requestAttributes);
  }
}

export function registerAdmissionPolicyAuthorizerCel(environment: Environment): void {
  environment
    .registerType("AdmissionPolicyAuthorizationDecision", { ctor: AdmissionPolicyAuthorizationDecision, fields: {} })
    .registerType("AdmissionPolicyResourceCheck", { ctor: AdmissionPolicyResourceCheck, fields: {} })
    .registerType("AdmissionPolicyPathCheck", { ctor: AdmissionPolicyPathCheck, fields: {} })
    .registerType("AdmissionPolicyAuthorizer", {
      ctor: AdmissionPolicyAuthorizer,
      fields: { requestResource: "AdmissionPolicyResourceCheck" },
    })
    .registerFunction(
      "AdmissionPolicyAuthorizer.group(string): AdmissionPolicyResourceCheck",
      (authorizer, group) => authorizer.group(group),
    )
    .registerFunction("AdmissionPolicyAuthorizer.path(string): AdmissionPolicyPathCheck", (authorizer, path) => authorizer.path(path))
    .registerFunction("AdmissionPolicyAuthorizer.serviceAccount(string, string): AdmissionPolicyAuthorizer",
      (authorizer, namespace, name) => authorizer.serviceAccount(namespace, name))
    .registerFunction(
      "AdmissionPolicyResourceCheck.group(string): AdmissionPolicyResourceCheck",
      (check, group) => check.group(group),
    )
    .registerFunction(
      "AdmissionPolicyResourceCheck.resource(string): AdmissionPolicyResourceCheck",
      (check, resource) => check.resource(resource),
    )
    .registerFunction(
      "AdmissionPolicyResourceCheck.namespace(string): AdmissionPolicyResourceCheck",
      (check, namespace) => check.namespace(namespace),
    )
    .registerFunction(
      "AdmissionPolicyResourceCheck.name(string): AdmissionPolicyResourceCheck",
      (check, name) => check.name(name),
    )
    .registerFunction(
      "AdmissionPolicyResourceCheck.subresource(string): AdmissionPolicyResourceCheck",
      (check, subresource) => check.subresource(subresource),
    )
    .registerFunction("AdmissionPolicyResourceCheck.fieldSelector(string): AdmissionPolicyResourceCheck", (check, value) => check.fieldSelector(value))
    .registerFunction("AdmissionPolicyResourceCheck.labelSelector(string): AdmissionPolicyResourceCheck", (check, value) => check.labelSelector(value))
    .registerFunction("AdmissionPolicyPathCheck.check(string): AdmissionPolicyAuthorizationDecision", (check, verb) => check.check(verb))
    .registerFunction(
      "AdmissionPolicyResourceCheck.check(string): AdmissionPolicyAuthorizationDecision",
      (check, verb) => check.check(verb),
    )
    .registerFunction("AdmissionPolicyAuthorizationDecision.allowed(): bool", (decision) => decision.allowed())
    .registerFunction("AdmissionPolicyAuthorizationDecision.denied(): bool", (decision) => decision.denied())
    .registerFunction("AdmissionPolicyAuthorizationDecision.errored(): bool", (decision) => decision.errored())
    .registerFunction("AdmissionPolicyAuthorizationDecision.reason(): string", (decision) => decision.reason())
    .registerFunction("AdmissionPolicyAuthorizationDecision.error(): string", (decision) => decision.error());
}


function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function stringLabels(value: unknown): Record<string, string> {
  const labels = record(value);
  if (labels === undefined) return {};
  return Object.fromEntries(Object.entries(labels).filter((entry): entry is [string, string] => typeof entry[1] === "string"));
}

function labelSelectorMatches(selector: unknown, labels: Record<string, string>): boolean {
  if (selector === undefined || selector === null) return true;
  const value = record(selector);
  if (value === undefined) return false;
  const matchLabels = record(value.matchLabels) ?? {};
  if (Object.entries(matchLabels).some(([key, expected]) => typeof expected !== "string" || labels[key] !== expected)) return false;
  const expressions = Array.isArray(value.matchExpressions) ? value.matchExpressions : [];
  return expressions.every((rawExpression) => {
    const expression = record(rawExpression);
    if (expression === undefined || typeof expression.key !== "string") return false;
    const actual = labels[expression.key];
    const values = strings(expression.values);
    switch (expression.operator) {
      case "In": return actual !== undefined && values.includes(actual);
      case "NotIn": return actual === undefined || !values.includes(actual);
      case "Exists": return actual !== undefined;
      case "DoesNotExist": return actual === undefined;
      default: return false;
    }
  });
}

export function resourcePatternMatches(pattern: string, resource: string, subresource: string | undefined): boolean {
  const separator = pattern.indexOf("/");
  if (separator < 0) return (pattern === "*" || pattern === resource) && subresource === undefined;
  const patternResource = pattern.slice(0, separator);
  const patternSubresource = pattern.slice(separator + 1);
  if (patternResource !== "*" && patternResource !== resource) return false;
  if (patternSubresource === "*") return patternResource === "*" || subresource !== undefined;
  return subresource !== undefined && patternSubresource === subresource;
}

function ruleMatches(
  ruleValue: unknown,
  resource: ResourceDefinition,
  subresource: string | undefined,
  operation: PolicyOperation,
  matchPolicy: unknown,
  registry: ResourceRegistry,
): boolean {
  const rule = record(ruleValue);
  if (rule === undefined) return false;
  const includes = (candidateList: unknown, candidate: string): boolean =>
    Array.isArray(candidateList) && candidateList.some((entry) => entry === "*" || entry === candidate);
  if (!includes(rule.operations, operation)) return false;
  if (!Array.isArray(rule.resources) || !rule.resources.some((entry) =>
    typeof entry === "string" && resourcePatternMatches(entry, resource.plural, subresource))) return false;
  const groups = strings(rule.apiGroups);
  const versions = strings(rule.apiVersions);
  const exact = groups.some((group) => (group === "*" || group === resource.group) &&
    versions.some((version) => version === "*" || version === resource.version));
  let matched = exact;
  if (!matched && matchPolicy !== "Exact") {
    for (const group of groups) {
      for (const version of versions) {
        if (group === "*" || version === "*") continue;
        const equivalent = registry.getByPlural(resource.plural, group, version) ??
          registry.getByKind(resource.kind, group, version);
        if (equivalent?.kind === resource.kind && equivalent.namespaced === resource.namespaced) {
          matched = true;
          break;
        }
      }
      if (matched) break;
    }
  }
  if (!matched) return false;
  const requestedScope = resource.namespaced ? "Namespaced" : "Cluster";
  return rule.scope === undefined || rule.scope === "*" || rule.scope === requestedScope;
}

export function rulesMatch(
  rulesValue: unknown,
  resource: ResourceDefinition,
  subresource: string | undefined,
  operation: PolicyOperation,
  matchPolicy: unknown,
  registry: ResourceRegistry,
): boolean {
  return Array.isArray(rulesValue) && rulesValue.some((rule) =>
    ruleMatches(rule, resource, subresource, operation, matchPolicy, registry));
}

export function objectSelectorMatches(
  selector: unknown,
  object: KubernetesObject | undefined,
  oldObject: KubernetesObject | undefined,
): boolean {
  if (selector === undefined || selector === null) return true;
  const newMatches = object !== undefined && labelSelectorMatches(selector, stringLabels(object.metadata.labels));
  const oldMatches = oldObject !== undefined && labelSelectorMatches(selector, stringLabels(oldObject.metadata.labels));
  return newMatches || oldMatches;
}

function apiVersionParts(value: unknown): { group: string; version: string } | undefined {
  if (typeof value !== "string" || value === "") return undefined;
  const separator = value.indexOf("/");
  return separator < 0
    ? { group: "", version: value }
    : { group: value.slice(0, separator), version: value.slice(separator + 1) };
}

function validationActions(value: unknown): string[] {
  return strings(value);
}

export function appendCause(
  causes: StatusCause[],
  field: string,
  message: string,
  reason: StatusCause["reason"] = "FieldValueInvalid",
): void {
  causes.push({ reason, message, field });
}

export function validatePolicyExpression(
  expression: unknown,
  field: string,
  causes: StatusCause[],
  checkExpression: (expression: string) => { valid: boolean; type?: string; error?: Error },
  expected: "bool" | "string" | "stringOrNull" | "any",
): void {
  if (typeof expression !== "string" || expression === "") {
    appendCause(causes, field, "expression is required", "FieldValueRequired");
    return;
  }
  try {
    const checked = checkExpression(expression);
    if (!checked.valid) throw checked.error ?? new Error("expression could not be checked");
    if (expected === "bool" && checked.type !== "bool" && checked.type !== "dyn") {
      appendCause(causes, field, "expression must evaluate to a boolean");
    } else if (expected === "string" && checked.type !== "string" && checked.type !== "dyn") {
      appendCause(causes, field, "expression must evaluate to a string");
    } else if (expected === "stringOrNull" && checked.type !== "string" && checked.type !== "null" && checked.type !== "dyn") {
      appendCause(causes, field, "expression must evaluate to a string or null");
    }
  } catch (error) {
    appendCause(causes, field, error instanceof Error ? error.message : "expression is not valid CEL");
  }
}

export function validatePolicyResourceRules(
  value: unknown,
  field: string,
  required: boolean,
  causes: StatusCause[],
): void {
  if (value === undefined && !required) return;
  if (!Array.isArray(value)) {
    appendCause(causes, field, required ? "must contain at least one resource rule" : "must be an array", "FieldValueRequired");
    return;
  }
  if (required && value.length === 0) appendCause(causes, field, "must contain at least one resource rule", "FieldValueRequired");
  value.forEach((rawRule, index) => {
    const rule = record(rawRule);
    const prefix = field + "[" + index + "]";
    if (rule === undefined) {
      appendCause(causes, prefix, "must be an object");
      return;
    }
    for (const key of ["apiGroups", "apiVersions", "resources"] as const) {
      const entries = strings(rule[key]);
      if (entries.length === 0) appendCause(causes, prefix + "." + key, "must contain at least one value", "FieldValueRequired");
      if (entries.includes("*") && entries.length !== 1) appendCause(causes, prefix + "." + key, "wildcard must be the only value");
    }
    const operations = strings(rule.operations);
    if (operations.length === 0) appendCause(causes, prefix + ".operations", "must contain at least one operation", "FieldValueRequired");
    if (operations.includes("*") && operations.length !== 1) appendCause(causes, prefix + ".operations", "wildcard must be the only value");
    if (operations.some((operation) => !["*", "CREATE", "UPDATE", "DELETE", "CONNECT"].includes(operation))) {
      appendCause(causes, prefix + ".operations", "contains an unsupported operation");
    }
    if (rule.scope !== undefined && !["*", "Cluster", "Namespaced"].includes(String(rule.scope))) {
      appendCause(causes, prefix + ".scope", "must be *, Cluster, or Namespaced");
    }
  });
}

export function validateAdmissionPolicyConfiguration(
  resource: ResourceDefinition,
  object: KubernetesObject,
  checkExpression: (expression: string) => { valid: boolean; type?: string; error?: Error },
  forMutation = false,
): void {
  if (resource.group !== admissionRegistrationGroup || resource.version !== "v1") return;
  const causes: StatusCause[] = [];
  if (resource.plural === "validatingadmissionpolicies") {
    const spec = record(object.spec) ?? {};
    const constraints = record(spec.matchConstraints);
    if (constraints === undefined) {
      appendCause(causes, "spec.matchConstraints", "is required", "FieldValueRequired");
    } else {
      validatePolicyResourceRules(constraints.resourceRules, "spec.matchConstraints.resourceRules", true, causes);
      validatePolicyResourceRules(constraints.excludeResourceRules, "spec.matchConstraints.excludeResourceRules", false, causes);
      if (constraints.matchPolicy !== undefined && !["Exact", "Equivalent"].includes(String(constraints.matchPolicy))) {
        appendCause(causes, "spec.matchConstraints.matchPolicy", "must be Exact or Equivalent");
      }
      for (const [index, rule] of (Array.isArray(constraints.resourceRules) ? constraints.resourceRules : []).entries()) {
        const value = record(rule);
        if (value === undefined) continue;
        const groups = strings(value.apiGroups);
        const versions = strings(value.apiVersions);
        const resources = strings(value.resources);
        if (!forMutation && (groups.includes(admissionRegistrationGroup) || groups.includes("*")) &&
          (versions.includes("v1") || versions.includes("*")) &&
          ["validatingadmissionpolicies", "validatingadmissionpolicybindings"].some((protectedResource) =>
            resources.some((pattern) =>
              resourcePatternMatches(pattern, protectedResource, undefined) ||
              resourcePatternMatches(pattern, protectedResource, "status")))) {
          appendCause(causes, "spec.matchConstraints.resourceRules[" + index + "]", "must not match ValidatingAdmissionPolicy or ValidatingAdmissionPolicyBinding");
        }
      }
    }
    if (spec.failurePolicy !== undefined && !["Ignore", "Fail"].includes(String(spec.failurePolicy))) {
      appendCause(causes, "spec.failurePolicy", "must be Ignore or Fail");
    }
    const conditions = Array.isArray(spec.matchConditions) ? spec.matchConditions : [];
    if (conditions.length > 64) appendCause(causes, "spec.matchConditions", "may contain at most 64 conditions");
    const conditionNames = new Set<string>();
    conditions.forEach((rawCondition, index) => {
      const condition = record(rawCondition);
      const field = "spec.matchConditions[" + index + "]";
      if (condition === undefined || typeof condition.name !== "string") {
        appendCause(causes, field + ".name", "is required", "FieldValueRequired");
      } else if (conditionNames.has(condition.name)) {
        appendCause(causes, field + ".name", "must be unique");
      } else {
        conditionNames.add(condition.name);
      }
      validatePolicyExpression(condition?.expression, field + ".expression", causes, checkExpression, "bool");
    });
    const validations = Array.isArray(spec.validations) ? spec.validations : [];
    validations.forEach((rawValidation, index) => {
      const validation = record(rawValidation);
      const field = "spec.validations[" + index + "]";
      validatePolicyExpression(validation?.expression, field + ".expression", causes, checkExpression, "bool");
      if (typeof validation?.expression === "string" && validation.expression.includes("\n") &&
        (typeof validation.message !== "string" || validation.message.length === 0)) {
        appendCause(causes, field + ".message", "is required when expression contains line breaks", "FieldValueRequired");
      }
      if (typeof validation?.message === "string" && validation.message.includes("\n")) {
        appendCause(causes, field + ".message", "must not contain line breaks");
      }
      if (validation?.messageExpression !== undefined) {
        validatePolicyExpression(validation.messageExpression, field + ".messageExpression", causes, checkExpression, "string");
      }
      if (validation?.reason !== undefined && !["Unauthorized", "Forbidden", "Invalid", "RequestEntityTooLarge"].includes(String(validation.reason))) {
        appendCause(causes, field + ".reason", "must be Unauthorized, Forbidden, Invalid, or RequestEntityTooLarge");
      }
    });
    const variables = Array.isArray(spec.variables) ? spec.variables : [];
    const variableNames = new Set<string>();
    variables.forEach((rawVariable, index) => {
      const variable = record(rawVariable);
      const field = "spec.variables[" + index + "]";
      if (variable === undefined || typeof variable.name !== "string" || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(variable.name)) {
        appendCause(causes, field + ".name", "must be a valid CEL identifier", "FieldValueInvalid");
      } else if (variableNames.has(variable.name)) {
        appendCause(causes, field + ".name", "must be unique");
      } else {
        variableNames.add(variable.name);
      }
      validatePolicyExpression(variable?.expression, field + ".expression", causes, checkExpression, "any");
    });
    const auditAnnotations = Array.isArray(spec.auditAnnotations) ? spec.auditAnnotations : [];
    const auditKeys = new Set<string>();
    auditAnnotations.forEach((rawAnnotation, index) => {
      const annotation = record(rawAnnotation);
      const field = "spec.auditAnnotations[" + index + "]";
      if (annotation === undefined || typeof annotation.key !== "string" || annotation.key.length === 0 || annotation.key.length > 63) {
        appendCause(causes, field + ".key", "must be a qualified name with at most 63 characters", "FieldValueInvalid");
      } else if (auditKeys.has(annotation.key)) {
        appendCause(causes, field + ".key", "must be unique");
      } else {
        auditKeys.add(annotation.key);
      }
      validatePolicyExpression(annotation?.valueExpression, field + ".valueExpression", causes, checkExpression, "stringOrNull");
    });
    if (validations.length === 0 && auditAnnotations.length === 0) {
      appendCause(causes, "spec", "at least one validation or audit annotation is required", "FieldValueRequired");
    }
  } else if (resource.plural === "validatingadmissionpolicybindings") {
    const spec = record(object.spec) ?? {};
    if (typeof spec.policyName !== "string" || spec.policyName === "") {
      appendCause(causes, "spec.policyName", "is required", "FieldValueRequired");
    }
    const actions = validationActions(spec.validationActions);
    if (actions.length === 0) appendCause(causes, "spec.validationActions", "must contain at least one action", "FieldValueRequired");
    if (actions.some((action) => !["Deny", "Warn", "Audit"].includes(action))) {
      appendCause(causes, "spec.validationActions", "actions must be Deny, Warn, or Audit");
    }
    if (new Set(actions).size !== actions.length) appendCause(causes, "spec.validationActions", "must not contain duplicate actions");
    if (actions.includes("Deny") && actions.includes("Warn")) {
      appendCause(causes, "spec.validationActions", "Deny and Warn cannot be used together");
    }
    const paramRef = record(spec.paramRef);
    if (paramRef !== undefined) {
      const hasName = typeof paramRef.name === "string" && paramRef.name !== "";
      const hasSelector = paramRef.selector !== undefined && paramRef.selector !== null;
      if (hasName === hasSelector) appendCause(causes, "spec.paramRef", "exactly one of name or selector is required");
      if (paramRef.parameterNotFoundAction !== "Allow" && paramRef.parameterNotFoundAction !== "Deny") {
        appendCause(causes, "spec.paramRef.parameterNotFoundAction", "must be Allow or Deny", "FieldValueRequired");
      }
    }
    const matchResources = record(spec.matchResources);
    if (matchResources !== undefined) {
      validatePolicyResourceRules(matchResources.resourceRules, "spec.matchResources.resourceRules", false, causes);
      validatePolicyResourceRules(matchResources.excludeResourceRules, "spec.matchResources.excludeResourceRules", false, causes);
      if (matchResources.matchPolicy !== undefined && !["Exact", "Equivalent"].includes(String(matchResources.matchPolicy))) {
        appendCause(causes, "spec.matchResources.matchPolicy", "must be Exact or Equivalent");
      }
    }
  }
  if (causes.length > 0) throw invalid(resource.kind, object.metadata.name, causes);
}

export class ValidatingAdmissionPolicyAdmission {
  constructor(
    protected readonly store: ObjectStore,
    protected readonly registry: ResourceRegistry,
    protected readonly authorizer: RbacAuthorizer,
  ) {}

  async admit(request: ValidatingAdmissionPolicyRequest): Promise<void> {
    if (request.resource.group === admissionRegistrationGroup &&
      ["validatingadmissionpolicies", "validatingadmissionpolicybindings"].includes(request.resource.plural)) return;
    const policyResource = this.registry.getByPlural("validatingadmissionpolicies", admissionRegistrationGroup, "v1");
    const bindingResource = this.registry.getByPlural("validatingadmissionpolicybindings", admissionRegistrationGroup, "v1");
    if (policyResource === undefined || bindingResource === undefined) return;
    const [policiesResult, bindingsResult] = await Promise.all([
      this.store.list(policyResource),
      this.store.list(bindingResource),
    ]);
    const policies = new Map(policiesResult.items.flatMap((policy) =>
      typeof policy.metadata.name === "string" ? [[policy.metadata.name, policy] as const] : []));
    const namespaceResource = this.registry.getByPlural("namespaces");
    const namespaceObject = request.resource.namespaced && request.route.namespace !== undefined && namespaceResource !== undefined
      ? await this.store.get(namespaceResource, undefined, request.route.namespace)
      : undefined;
    const denials: ApiError[] = [];
    const auditAnnotationValues = new Map<string, Set<string>>();
    const validationFailures: Array<Record<string, unknown>> = [];

    for (const binding of bindingsResult.items) {
      const bindingSpec = record(binding.spec) ?? {};
      const policyName = typeof bindingSpec.policyName === "string" ? bindingSpec.policyName : undefined;
      if (policyName === undefined) continue;
      const policy = policies.get(policyName);
      if (policy === undefined) continue;
      const policySpec = record(policy.spec) ?? {};
      const constraints = record(policySpec.matchConstraints);
      const bindingMatches = record(bindingSpec.matchResources);
      if (constraints === undefined) continue;
      const policyMatchPolicy = constraints.matchPolicy ?? "Equivalent";
      const bindingMatchPolicy = bindingMatches?.matchPolicy ?? "Equivalent";
      if (!rulesMatch(constraints.resourceRules, request.resource, request.route.subresource, request.operation, policyMatchPolicy, this.registry)) continue;
      if (rulesMatch(constraints.excludeResourceRules, request.resource, request.route.subresource, request.operation, policyMatchPolicy, this.registry)) continue;
      if (bindingMatches !== undefined && Array.isArray(bindingMatches.resourceRules) && bindingMatches.resourceRules.length > 0 &&
        !rulesMatch(bindingMatches.resourceRules, request.resource, request.route.subresource, request.operation, bindingMatchPolicy, this.registry)) continue;
      if (bindingMatches !== undefined && rulesMatch(bindingMatches.excludeResourceRules, request.resource, request.route.subresource, request.operation, bindingMatchPolicy, this.registry)) continue;
      if (!(await this.namespaceSelectorMatches(constraints.namespaceSelector, request, namespaceObject)) ||
        !(await this.namespaceSelectorMatches(bindingMatches?.namespaceSelector, request, namespaceObject))) continue;
      const selectorMatches = (selector: unknown): boolean => request.operation === "CONNECT"
        ? connectObjectSelectorMatches(selector) : objectSelectorMatches(selector, request.object, request.oldObject);
      if (!selectorMatches(constraints.objectSelector) || !selectorMatches(bindingMatches?.objectSelector)) continue;

      const failurePolicy = policySpec.failurePolicy === "Ignore" ? "Ignore" : "Fail";
      const actions = validationActions(bindingSpec.validationActions);
      let params: Array<KubernetesObject | null>;
      try {
        params = await this.parametersFor(policySpec, bindingSpec, request);
      } catch (error) {
        if (error instanceof ApiError) throw error;
        if (failurePolicy === "Ignore") continue;
        this.recordFailure(error instanceof Error ? error.message : String(error), policyName, binding.metadata.name, -1, actions, denials, validationFailures, request.admissionWarnings);
        continue;
      }
      if (params.length === 0) {
        const parameterNotFoundAction = record(bindingSpec.paramRef)?.parameterNotFoundAction;
        if (parameterNotFoundAction === "Allow") continue;
        if (failurePolicy === "Ignore") continue;
        this.recordFailure("no parameters matched the policy binding", policyName, binding.metadata.name, -1, actions, denials, validationFailures, request.admissionWarnings);
        continue;
      }

      for (const paramsValue of params) {
        const context = this.celContext(request, namespaceObject, paramsValue, policySpec.paramKind !== undefined);
        const matchContext = shareCelBudget<Record<string, unknown>>({ ...context, namespaceObject: null }, new CelCostBudget(celMatchConditionCostBudget));
        shareCelBudget(context, new CelCostBudget(celCostBudget));
        delete matchContext.variables;
        try {
          if (!(await policyMatchConditions(policySpec.matchConditions, (expression) =>
            request.evaluateExpression(expression, matchContext)))) continue;
        } catch (error) {
          if (failurePolicy === "Fail") {
            this.recordFailure("match condition evaluation failed: " + (error instanceof Error ? error.message : String(error)), policyName, binding.metadata.name, -1, actions, denials, validationFailures, request.admissionWarnings);
          }
          continue;
        }

        const evaluate = policyExpressionEvaluator(policySpec, context, request.evaluateExpression);

        const validations = Array.isArray(policySpec.validations) ? policySpec.validations : [];
        for (const [index, rawValidation] of validations.entries()) {
          const validation = record(rawValidation);
          if (validation === undefined || typeof validation.expression !== "string") continue;
          let result: unknown;
          try {
            result = await evaluate(validation.expression);
            if (typeof result !== "boolean") throw new Error("validation expression must evaluate to a boolean");
          } catch (error) {
            if (failurePolicy === "Ignore") continue;
            const message = "validation expression evaluation failed: " + (error instanceof Error ? error.message : String(error));
            this.recordFailure(message, policyName, binding.metadata.name, index, actions, denials, validationFailures, request.admissionWarnings);
            if (error instanceof CelCostError && error.budgetExhausted) break;
            continue;
          }
          if (result === true) continue;
          const message = await this.validationMessage(validation, context, (expression) => evaluate(expression));
          this.recordFailure(message, policyName, binding.metadata.name, index, actions, denials, validationFailures, request.admissionWarnings, validation.reason);
        }

        const auditAnnotations = Array.isArray(policySpec.auditAnnotations) ? policySpec.auditAnnotations : [];
        shareCelBudget(context, new CelCostBudget(celCostBudget));
        for (const rawAnnotation of auditAnnotations) {
          const annotation = record(rawAnnotation);
          if (annotation === undefined || typeof annotation.key !== "string" || typeof annotation.valueExpression !== "string") continue;
          try {
            const result = await evaluate(annotation.valueExpression);
            if (result === null || result === "") continue;
            if (typeof result !== "string") throw new Error("audit annotation expression must evaluate to a string or null");
            const key = policyName + "/" + annotation.key;
            const values = auditAnnotationValues.get(key) ?? new Set<string>();
            values.add(result.slice(0, 10_000));
            auditAnnotationValues.set(key, values);
          } catch (error) {
            if (failurePolicy === "Fail") {
              this.recordFailure("audit annotation evaluation failed: " + (error instanceof Error ? error.message : String(error)), policyName, binding.metadata.name, -1, actions, denials, validationFailures, request.admissionWarnings);
            }
          }
        }
      }
    }

    if (validationFailures.length > 0) {
      request.addAuditAnnotation(failureAuditAnnotation, JSON.stringify(validationFailures));
    }
    for (const [key, values] of auditAnnotationValues) {
      request.addAuditAnnotation(key, [...values].join(","));
    }
    if (denials.length > 0) throw denials[0];
  }

  protected async namespaceSelectorMatches(
    selector: unknown,
    request: ValidatingAdmissionPolicyRequest,
    namespaceObject: KubernetesObject | undefined,
  ): Promise<boolean> {
    if (selector === undefined || selector === null) return true;
    if (request.resource.kind === "Namespace") {
      const object = request.object ?? request.oldObject;
      return object !== undefined && labelSelectorMatches(selector, stringLabels(object.metadata.labels));
    }
    if (!request.resource.namespaced) return true;
    if (request.route.namespace === undefined || namespaceObject === undefined) return false;
    return labelSelectorMatches(selector, stringLabels(namespaceObject.metadata.labels));
  }

  protected celContext(
    request: ValidatingAdmissionPolicyRequest,
    namespaceObject: KubernetesObject | undefined,
    params: KubernetesObject | null,
    hasParamKind: boolean,
  ): Record<string, unknown> {
    const resource = request.resource;
    const connectKind = request.operation === "CONNECT" ? proxyConnectKind(resource, request.route.subresource) ??
      (resource.group === "" && resource.plural === "pods" ? podConnectKind(request.route.subresource) : undefined) : undefined;
    const admissionKind = connectKind !== undefined ? { group: "", version: "v1", kind: connectKind } : request.route.subresource === "eviction"
      ? { group: "policy", version: "v1", kind: "Eviction" }
      : { group: resource.group, version: resource.version, kind: resource.kind };
    const admissionResource = { group: resource.group, version: resource.version, resource: resource.plural };
    return {
      object: request.operation === "CONNECT" && request.object !== undefined ? connectWireObject(request.object) : request.object ?? null,
      oldObject: request.oldObject ?? null,
      request: {
        uid: request.uid,
        kind: admissionKind,
        resource: admissionResource,
        requestKind: admissionKind,
        requestResource: admissionResource,
        operation: request.operation,
        ...(request.route.name === undefined ? {} : { name: request.route.name }),
        ...(request.route.namespace === undefined ? {} : { namespace: request.route.namespace }),
        ...(request.route.subresource === undefined ? {} : { subResource: request.route.subresource, requestSubResource: request.route.subresource }),
        userInfo: {
          username: request.user.username,
          ...(request.user.uid === undefined ? {} : { uid: request.user.uid }),
          groups: request.user.groups,
          extra: request.user.extra ?? {},
        },
        dryRun: request.dryRun,
        ...(request.options === undefined ? {} : { options: request.options }),
      },
      namespaceObject: namespaceObject ?? null,
      authorizer: new AdmissionPolicyAuthorizer(this.authorizer, request.user, {
        group: resource.group,
        resource: resource.plural,
        ...(request.route.subresource === undefined ? {} : { subresource: request.route.subresource }),
        ...(request.route.namespace === undefined ? {} : { namespace: request.route.namespace }),
        ...(request.route.name === undefined ? {} : { name: request.route.name }),
      }),
      ...(hasParamKind ? { params } : {}),
      variables: {},
    };
  }

  protected async parametersFor(
    policySpec: RecordValue,
    bindingSpec: RecordValue,
    request: ValidatingAdmissionPolicyRequest,
  ): Promise<Array<KubernetesObject | null>> {
    const paramKind = record(policySpec.paramKind);
    if (paramKind === undefined) return [null];
    const apiVersion = apiVersionParts(paramKind.apiVersion);
    if (apiVersion === undefined || typeof paramKind.kind !== "string") {
      throw new Error("policy paramKind must identify an API version and kind");
    }
    const resource = this.registry.getByKind(paramKind.kind, apiVersion.group, apiVersion.version);
    if (resource === undefined) throw new Error("policy paramKind does not identify a registered resource");
    const paramRef = record(bindingSpec.paramRef);
    if (paramRef === undefined) return [null];
    const hasName = typeof paramRef.name === "string" && paramRef.name !== "";
    const hasSelector = paramRef.selector !== undefined && paramRef.selector !== null;
    if (hasName === hasSelector) throw new Error("binding paramRef must specify exactly one of name or selector");
    const namespace = resource.namespaced
      ? typeof paramRef.namespace === "string" && paramRef.namespace !== "" ? paramRef.namespace : request.route.namespace
      : undefined;
    if (resource.namespaced && namespace === undefined) return [];
    if (!resource.namespaced && paramRef.namespace !== undefined && paramRef.namespace !== "") {
      throw new Error("binding paramRef namespace cannot be set for a cluster-scoped parameter kind");
    }
    const authorization: AuthorizationAttributes = {
      verb: hasName ? "get" : "list",
      group: resource.group,
      resource: resource.plural,
      ...(namespace === undefined ? {} : { namespace }),
      ...(hasName ? { name: paramRef.name as string } : {}),
    };
    if (!(await this.authorizer.isAllowed(request.user, authorization))) {
      throw new ApiError("Forbidden", "User \"" + request.user.username + "\" cannot " + authorization.verb + " policy parameter " + resource.plural + (namespace === undefined ? "" : " in namespace " + namespace));
    }
    if (hasName) {
      const object = await this.store.get(resource, namespace, paramRef.name as string);
      if (object === undefined) return [];
      return [request.convertParameter === undefined ? object : await request.convertParameter(object, resource, namespace)];
    }
    const items = (await this.store.list(resource, namespace)).items;
    const selected = items.filter((object) => labelSelectorMatches(paramRef.selector, stringLabels(object.metadata.labels)));
    return request.convertParameter === undefined
      ? selected
      : await Promise.all(selected.map((object) => request.convertParameter?.(object, resource, namespace) ?? object));
  }

  private async validationMessage(
    validation: RecordValue,
    context: Record<string, unknown>,
    evaluateExpression: ValidatingAdmissionPolicyRequest["evaluateExpression"],
  ): Promise<string> {
    if (typeof validation.messageExpression === "string") {
      try {
        const value = await evaluateExpression(validation.messageExpression, context);
        if (typeof value === "string" && value.trim() !== "" && !value.includes("\n")) return value;
      } catch {
        // Use the configured static message when messageExpression cannot produce a usable value.
      }
    }
    if (typeof validation.message === "string" && validation.message !== "") return validation.message;
    return "failed rule: " + String(validation.expression ?? "unknown expression");
  }

  private recordFailure(
    message: string,
    policy: string,
    binding: unknown,
    expressionIndex: number,
    actions: string[],
    denials: ApiError[],
    validationFailures: Array<Record<string, unknown>>,
    warnings: string[],
    reason?: unknown,
  ): void {
    const bindingName = typeof binding === "string" ? binding : "unknown";
    const source = "ValidatingAdmissionPolicy '" + policy + "' with binding '" + bindingName + "'";
    if (actions.includes("Deny")) {
      const apiReason = reason === "Unauthorized" || reason === "Forbidden" || reason === "Invalid" || reason === "RequestEntityTooLarge"
        ? reason
        : "Invalid";
      const denial = source + " denied request: " + message;
      denials.push(new ApiError(apiReason, denial, { causes: [{ message: denial }] }));
    }
    if (actions.includes("Warn")) warnings.push(("Validation failed for " + source + ": " + message).slice(0, 120));
    if (actions.includes("Audit")) {
      validationFailures.push({
        message,
        policy,
        binding: bindingName,
        expressionIndex,
        validationActions: actions,
      });
    }
  }
}
