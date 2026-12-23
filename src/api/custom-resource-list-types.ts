import { invalid } from "./errors.js";
import { canonicalJson, record } from "./json.js";
import type { ResourceDefinition } from "./resources.js";
import type { KubernetesObject, StatusCause } from "./types.js";

type Schema = Record<string, unknown>;

const schemasWithUniqueLists = new WeakMap<Schema, boolean>();

function hasUniqueLists(schema: Schema): boolean {
  let result = schemasWithUniqueLists.get(schema);
  if (result === undefined) {
    const listType = schema["x-kubernetes-list-type"];
    result = listType === "set" || listType === "map" ||
      [schema.items, schema.additionalProperties, ...Object.values(record(schema.properties) ?? {})]
        .some((child) => { const next = record(child); return next !== undefined && hasUniqueLists(next); });
    schemasWithUniqueLists.set(schema, result);
  }
  return result;
}

function listKey(item: unknown, keys: string[]): Record<string, unknown> {
  const object = record(item) ?? {};
  return Object.fromEntries(keys.flatMap((key) => Object.hasOwn(object, key) ? [[key, object[key]]] : []));
}

function duplicateCauses(items: unknown[], schema: Schema, field: string): StatusCause[] {
  const listType = schema["x-kubernetes-list-type"];
  if (listType !== "set" && listType !== "map") return [];
  if (listType === "map") {
    const index = items.findIndex((item) => item !== null && record(item) === undefined);
    if (index >= 0) {
      return [{ reason: "FieldValueInvalid", message: "must be an object for an array of list-type map", field: `${field}[${index}]` }];
    }
  }
  const mapKeys = schema["x-kubernetes-list-map-keys"];
  const keys = Array.isArray(mapKeys) ? mapKeys.filter((key): key is string => typeof key === "string") : [];
  const seen = new Map<string, number>();
  return items.flatMap((item, index): StatusCause[] => {
    const identity = canonicalJson(listType === "map" ? listKey(item, keys) : item);
    const count = (seen.get(identity) ?? 0) + 1;
    seen.set(identity, count);
    // Like upstream, only the first repetition of a value is reported.
    return count === 2 ? [{ reason: "FieldValueDuplicate", message: "Duplicate value: " + identity, field: `${field}[${index}]` }] : [];
  });
}

function listTypeCauses(value: unknown, schema: Schema, field: string, causes: StatusCause[]): void {
  if (!hasUniqueLists(schema)) return;
  if (Array.isArray(value)) {
    causes.push(...duplicateCauses(value, schema, field));
    const items = record(schema.items);
    if (items !== undefined) value.forEach((item, index) => listTypeCauses(item, items, `${field}[${index}]`, causes));
    return;
  }
  const object = record(value);
  if (object === undefined) return;
  const properties = record(schema.properties) ?? {}, values = record(schema.additionalProperties);
  for (const [key, child] of Object.entries(object)) {
    const childSchema = Object.hasOwn(properties, key) ? record(properties[key]) : values;
    if (childSchema !== undefined) listTypeCauses(child, childSchema, field === "" ? key : field + "." + key, causes);
  }
}

/** Rejects repeated entries in the set and map lists of a custom resource. An update may keep entries that were already repeated. */
export function validateCustomResourceListTypes(resource: ResourceDefinition, value: KubernetesObject, previous?: KubernetesObject): void {
  if (resource.customResourceDefinition === undefined || resource.openApiSchema === undefined) return;
  const causes: StatusCause[] = [];
  listTypeCauses(value, resource.openApiSchema, "", causes);
  if (causes.length === 0) return;
  if (previous !== undefined) {
    const previousCauses: StatusCause[] = [];
    listTypeCauses(previous, resource.openApiSchema, "", previousCauses);
    if (previousCauses.length > 0) return;
  }
  throw invalid(resource.kind, value.metadata.name, causes);
}
