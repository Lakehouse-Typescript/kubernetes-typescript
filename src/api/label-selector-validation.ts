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
