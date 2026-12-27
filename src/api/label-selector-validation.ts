import { isRecord, type StatusCause } from "./types.js";
import { validQualifiedName } from "./validation-names.js";

function labelValue(value: unknown): boolean {
  return typeof value === "string" && (value === "" ||
    value.length <= 63 && /^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(value));
}

export function validateLabelSelector(value: unknown, field: string, causes: StatusCause[], allowInvalidValues = false): void {
  const add = (path: string, message: string, reason = "FieldValueInvalid"): void => {
    causes.push({ reason, field: path, message });
  };
  if (!isRecord(value)) {
    add(field, "must be a label selector");
    return;
  }
  for (const [key, entry] of Object.entries(isRecord(value.matchLabels) ? value.matchLabels : {})) {
    if (!validQualifiedName(key)) add(field + ".matchLabels", "must contain valid label keys");
    if (!allowInvalidValues && !labelValue(entry)) add(field + ".matchLabels", "must contain valid label values");
  }
  for (const [index, entry] of (Array.isArray(value.matchExpressions) ? value.matchExpressions : []).entries()) {
    const expression = isRecord(entry) ? entry : {};
    const path = field + ".matchExpressions[" + index + "]";
    const values = Array.isArray(expression.values) ? expression.values : [];
    if (!validQualifiedName(expression.key)) add(path + ".key", "must be a valid label key");
    if (expression.operator === "In" || expression.operator === "NotIn") {
      if (values.length === 0) add(path + ".values", "is required for In and NotIn", "FieldValueRequired");
    } else if (expression.operator === "Exists" || expression.operator === "DoesNotExist") {
      if (values.length > 0) add(path + ".values", "must be empty for Exists and DoesNotExist", "FieldValueForbidden");
    } else add(path + ".operator", "must be In, NotIn, Exists or DoesNotExist");
    if (!allowInvalidValues) values.forEach((item, valueIndex) => {
      if (!labelValue(item)) add(path + ".values[" + valueIndex + "]", "must be a valid label value");
    });
  }
}

// Only strings represent labels. An embedded store can supply inherited strings,
// while ordinary objects inherit functions such as "constructor".
export function getLabel(labels: Readonly<Record<string, unknown>> | undefined, key: string): string | undefined {
  const value = labels?.[key];
  return typeof value === "string" ? value : undefined;
}

export function labelSelectorMatches(selector: unknown, labels: Readonly<Record<string, unknown>>): boolean {
  if (!isRecord(selector)) return false;
  return Object.entries(isRecord(selector.matchLabels) ? selector.matchLabels : {}).every(([key, value]) =>
    typeof value === "string" && getLabel(labels, key) === value) &&
    (Array.isArray(selector.matchExpressions) ? selector.matchExpressions : []).every((expression: unknown) => {
      if (!isRecord(expression) || typeof expression.key !== "string") return false;
      const actual = getLabel(labels, expression.key);
      const values: unknown[] = Array.isArray(expression.values) ? expression.values : [];
      switch (expression.operator) {
        case "In": return actual !== undefined && values.includes(actual);
        case "NotIn": return actual === undefined || !values.includes(actual);
        case "Exists": return actual !== undefined;
        case "DoesNotExist": return actual === undefined;
        default: return false;
      }
    });
}
