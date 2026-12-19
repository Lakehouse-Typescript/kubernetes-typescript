import { isRecord, type StatusCause } from "./types.js";

export function customResourceSelectableFields(
  value: unknown,
  schema: Record<string, unknown> | undefined,
  field: string,
  causes: StatusCause[],
): string[] {
  if (value == null) return [];
  if (!Array.isArray(value)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be an array", field });
    return [];
  }
  const fields = new Set<string>();
  for (const [index, entry] of value.entries()) {
    const path = isRecord(entry) ? entry.jsonPath : undefined;
    const pathField = field + "[" + index + "].jsonPath";
    if (typeof path !== "string" || path === "") {
      causes.push({ reason: "FieldValueRequired", message: "must specify a JSON path", field: pathField });
      continue;
    }
    const segments = path.slice(1).split(".");
    if (!path.startsWith(".") || segments.some((segment) => segment === "" || /[\s[\],*{}$@\\]/.test(segment))) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a simple JSON path using dot notation", field: pathField });
      continue;
    }
    if (segments[0] === "metadata") {
      causes.push({ reason: "FieldValueInvalid", message: "must not point to fields in metadata", field: pathField });
      continue;
    }
    let current: unknown = schema;
    for (const segment of segments) {
      if (!isRecord(current)) break;
      const properties = isRecord(current.properties) ? current.properties : undefined;
      current = properties !== undefined
        ? Object.hasOwn(properties, segment) ? properties[segment] : undefined
        : isRecord(current.additionalProperties) ? current.additionalProperties : undefined;
    }
    if (!isRecord(current) || !["string", "boolean", "integer"].includes(String(current.type))) {
      causes.push({
        reason: "FieldValueInvalid",
        message: "must point to a schema field of type string, boolean, or integer",
        field: pathField,
      });
      continue;
    }
    const name = path.slice(1);
    if (fields.has(name)) {
      causes.push({ reason: "FieldValueDuplicate", message: "must be unique", field: pathField });
    } else {
      fields.add(name);
    }
  }
  if (fields.size > 8) causes.push({ reason: "FieldValueTooMany", message: "may contain at most 8 fields", field });
  return [...fields];
}
