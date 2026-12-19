import { invalid } from "../api/errors.js";
import type { ResourceDefinition } from "../api/resources.js";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";
import { parseAdmissionCondition } from "./admission-cel.js";

export function validateAdmissionWebhookConfiguration(resource: ResourceDefinition, object: KubernetesObject): void {
  if (
    resource.group !== "admissionregistration.k8s.io" ||
    !["mutatingwebhookconfigurations", "validatingwebhookconfigurations"].includes(resource.plural)
  ) return;
  const causes: StatusCause[] = [];
  const add = (field: string, message: string, reason: StatusCause["reason"] = "FieldValueNotSupported"): void => {
    causes.push({ reason, message, field });
  };
  const webhooks = Array.isArray(object.webhooks) ? object.webhooks.filter(isRecord) : [];
  for (const [index, webhook] of webhooks.entries()) {
    const prefix = "webhooks[" + index + "]";
    const clientConfig = isRecord(webhook.clientConfig) ? webhook.clientConfig : {};
    const hasUrl = typeof clientConfig.url === "string";
    const hasService = isRecord(clientConfig.service);
    if (hasUrl === hasService) add(prefix + ".clientConfig", "must specify exactly one of url or service");
    if (hasUrl) {
      try {
        const url = new URL(clientConfig.url as string);
        if (url.protocol !== "https:" || url.username !== "" || url.password !== "" || url.search !== "" || url.hash !== "") {
          add(prefix + ".clientConfig.url", "must use HTTPS without credentials, query parameters, or a fragment");
        }
      } catch {
        add(prefix + ".clientConfig.url", "must be a valid HTTPS URL", "FieldValueInvalid");
      }
    }
    if (hasService) {
      const service = clientConfig.service as Record<string, unknown>;
      if (typeof service.name !== "string" || service.name === "") add(prefix + ".clientConfig.service.name", "is required", "FieldValueRequired");
      if (typeof service.namespace !== "string" || service.namespace === "") add(prefix + ".clientConfig.service.namespace", "is required", "FieldValueRequired");
      if (service.port !== undefined && (!Number.isInteger(service.port) || Number(service.port) < 1 || Number(service.port) > 65_535)) {
        add(prefix + ".clientConfig.service.port", "must be between 1 and 65535");
      }
    }
    const reviewVersions = Array.isArray(webhook.admissionReviewVersions) ? webhook.admissionReviewVersions : [];
    if (!reviewVersions.some((version) => version === "v1" || version === "v1beta1")) {
      add(prefix + ".admissionReviewVersions", "must include v1 or v1beta1");
    }
    if (webhook.failurePolicy !== undefined && !["Ignore", "Fail"].includes(String(webhook.failurePolicy))) {
      add(prefix + ".failurePolicy", "must be Ignore or Fail");
    }
    if (webhook.matchPolicy !== undefined && !["Exact", "Equivalent"].includes(String(webhook.matchPolicy))) {
      add(prefix + ".matchPolicy", "must be Exact or Equivalent");
    }
    if (!["None", "NoneOnDryRun"].includes(String(webhook.sideEffects))) {
      add(prefix + ".sideEffects", "must be None or NoneOnDryRun");
    }
    if (webhook.timeoutSeconds !== undefined && (
      !Number.isInteger(webhook.timeoutSeconds) ||
      Number(webhook.timeoutSeconds) < 1 ||
      Number(webhook.timeoutSeconds) > 30
    )) {
      add(prefix + ".timeoutSeconds", "must be between 1 and 30");
    }
    if (
      resource.plural === "mutatingwebhookconfigurations" &&
      webhook.reinvocationPolicy !== undefined &&
      !["Never", "IfNeeded"].includes(String(webhook.reinvocationPolicy))
    ) {
      add(prefix + ".reinvocationPolicy", "must be Never or IfNeeded");
    }
    const conditions = Array.isArray(webhook.matchConditions) ? webhook.matchConditions : [];
    if (conditions.length > 64) add(prefix + ".matchConditions", "may contain at most 64 conditions");
    const conditionNames = new Set<string>();
    for (const [conditionIndex, condition] of conditions.entries()) {
      const field = prefix + ".matchConditions[" + conditionIndex + "]";
      if (!isRecord(condition) || typeof condition.name !== "string" || typeof condition.expression !== "string") {
        add(field, "requires a name and expression", "FieldValueRequired");
        continue;
      }
      if (conditionNames.has(condition.name)) add(field + ".name", "must be unique");
      conditionNames.add(condition.name);
      try {
        const parsed = parseAdmissionCondition(condition.expression);
        const checked = parsed.check();
        if (!checked.valid) throw checked.error ?? new Error("expression could not be checked");
        if (checked.type !== "bool" && checked.type !== "dyn") {
          add(field + ".expression", "must evaluate to a boolean", "FieldValueInvalid");
        }
      } catch (error) {
        add(field + ".expression", "compilation failed: " + (error instanceof Error ? error.message : "invalid CEL expression"), "FieldValueInvalid");
      }
    }
    for (const [selectorField, selectorValue] of [
      ["namespaceSelector", webhook.namespaceSelector],
      ["objectSelector", webhook.objectSelector],
    ] as const) {
      if (!isRecord(selectorValue) || !Array.isArray(selectorValue.matchExpressions)) continue;
      for (const [expressionIndex, expression] of selectorValue.matchExpressions.entries()) {
        const field = prefix + "." + selectorField + ".matchExpressions[" + expressionIndex + "]";
        if (!isRecord(expression)) continue;
        const operator = expression.operator;
        const values = Array.isArray(expression.values) ? expression.values : [];
        if (!["In", "NotIn", "Exists", "DoesNotExist"].includes(String(operator))) {
          add(field + ".operator", "must be In, NotIn, Exists, or DoesNotExist");
        } else if (["In", "NotIn"].includes(String(operator)) && values.length === 0) {
          add(field + ".values", "must contain at least one value", "FieldValueRequired");
        } else if (["Exists", "DoesNotExist"].includes(String(operator)) && values.length !== 0) {
          add(field + ".values", "must be empty");
        }
      }
    }
    const rules = Array.isArray(webhook.rules) ? webhook.rules : [];
    for (const [ruleIndex, rule] of rules.entries()) {
      if (!isRecord(rule)) continue;
      const field = prefix + ".rules[" + ruleIndex + "]";
      for (const [name, values] of [
        ["apiGroups", rule.apiGroups],
        ["apiVersions", rule.apiVersions],
        ["operations", rule.operations],
      ] as const) {
        if (!Array.isArray(values)) continue;
        if (values.includes("*") && values.length !== 1) add(field + "." + name, "wildcard must be the only value");
        if (name === "operations" && values.some((value) => !["*", "CREATE", "UPDATE", "DELETE", "CONNECT"].includes(String(value)))) {
          add(field + ".operations", "contains an unsupported operation");
        }
      }
      if (
        rule.scope !== undefined &&
        !["*", "Cluster", "Namespaced"].includes(String(rule.scope))
      ) add(field + ".scope", "must be *, Cluster, or Namespaced");
    }
  }
  if (causes.length > 0) {
    const name = object.metadata.name ?? "";
    const details = causes.map((cause) => `${cause.field}: ${cause.message}`).join(", ");
    throw invalid(resource.kind, object.metadata.name, causes, `The ${resource.kind} "${name}" is invalid: ${details}`);
  }
}
