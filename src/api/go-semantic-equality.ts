import { isDeepStrictEqual } from "node:util";
import { parseQuantityRatio } from "../scheduler/quantities.js";
import { goPointerFields } from "./go-pointer-fields.js";
import { indexedOpenApiDefinitions, openApiDefinitionName } from "./openapi-schema-index.js";
import { isRecord } from "./types.js";

type Definitions = Record<string, unknown>;

const quantityDefinition = "io.k8s.apimachinery.pkg.api.resource.Quantity";
const timeDefinitions = new Set([
  "io.k8s.apimachinery.pkg.apis.meta.v1.Time", "io.k8s.apimachinery.pkg.apis.meta.v1.MicroTime",
]);

interface ResolvedSchema {
  schema: Record<string, unknown>;
  definition?: string;
}

function resolveSchema(schema: unknown, definitions: Definitions): ResolvedSchema | undefined {
  if (!isRecord(schema)) return undefined;
  const reference = schema.$ref;
  if (typeof reference !== "string" || !reference.startsWith("#/definitions/")) return { schema };
  const definition = openApiDefinitionName(reference);
  const resolved = definitions[definition];
  return isRecord(resolved) ? { schema: resolved, definition } : undefined;
}

function quantity(value: unknown): { negative: boolean; numerator: bigint; denominator: bigint } | undefined {
  const text = typeof value === "number" ? String(value) : typeof value === "string" ? value.trim() : "";
  const negative = text.startsWith("-");
  const parsed = parseQuantityRatio(negative ? text.slice(1) : text);
  return parsed === undefined ? undefined : { negative: negative && parsed.numerator !== 0n, ...parsed };
}

function sameQuantity(left: unknown, right: unknown): boolean {
  const first = quantity(left), second = quantity(right);
  return first !== undefined && second !== undefined && first.negative === second.negative &&
    first.numerator * second.denominator === second.numerator * first.denominator;
}

function isMap(schema: Record<string, unknown>): boolean {
  return isRecord(schema.additionalProperties) || schema.additionalProperties === true;
}

/** Reports whether Go would decode a missing field to this value. */
function matchesMissing(value: unknown, schema: unknown, pointer: boolean, definitions: Definitions): boolean {
  if (value == null) return true;
  const resolved = resolveSchema(schema, definitions);
  if (resolved === undefined) return false;
  if (Array.isArray(value)) return resolved.schema.type === "array" && value.length === 0;
  if (isRecord(value) && isMap(resolved.schema)) return Object.keys(value).length === 0;
  if (pointer) return false;
  if (resolved.definition === quantityDefinition) return sameQuantity(value, "0");
  if (!isRecord(value)) return value === "" || value === 0 || value === false;
  const pointers = resolved.definition === undefined ? undefined : goPointerFields(resolved.definition);
  if (pointers === undefined) return false;
  const properties = isRecord(resolved.schema.properties) ? resolved.schema.properties : {};
  return Object.entries(value).every(([key, item]) => matchesMissing(item, properties[key], pointers.has(key), definitions));
}

function equalValues(left: unknown, right: unknown, schema: unknown, pointer: boolean, definitions: Definitions): boolean {
  if (left === right) return true;
  if (left == null || right == null) return matchesMissing(left ?? right, schema, pointer, definitions);
  const resolved = resolveSchema(schema, definitions);
  if (resolved === undefined) return isDeepStrictEqual(left, right);
  if (resolved.definition === quantityDefinition) return sameQuantity(left, right);
  if (resolved.definition !== undefined && timeDefinitions.has(resolved.definition)) {
    return typeof left === "string" && typeof right === "string" && Date.parse(left) === Date.parse(right);
  }
  if (Array.isArray(left) && Array.isArray(right)) {
    return left.length === right.length &&
      left.every((item, index) => equalValues(item, right[index], resolved.schema.items, false, definitions));
  }
  if (!isRecord(left) || !isRecord(right)) return false;
  if (isMap(resolved.schema)) {
    const keys = Object.keys(left);
    return keys.length === Object.keys(right).length && keys.every((key) =>
      Object.hasOwn(right, key) && equalValues(left[key], right[key], resolved.schema.additionalProperties, false, definitions));
  }
  if (!isRecord(resolved.schema.properties)) return isDeepStrictEqual(left, right);
  const properties = resolved.schema.properties;
  const pointers = resolved.definition === undefined ? undefined : goPointerFields(resolved.definition);
  const equalField = (key: string): boolean =>
    equalValues(left[key], right[key], properties[key], pointers === undefined || pointers.has(key), definitions);
  return Object.keys(left).every(equalField) &&
    Object.keys(right).every((key) => Object.hasOwn(left, key) || equalField(key));
}

/**
 * Compares two values of an OpenAPI schema the way upstream compares decoded objects with Semantic.DeepEqual:
 * quantities by amount, times by instant, empty lists and maps like missing ones, and, where Go holds a field by value,
 * a missing field like its zero value.
 */
export function goSemanticEqual(left: unknown, right: unknown, schema: unknown, definitions: Definitions): boolean {
  return isDeepStrictEqual(left, right) || equalValues(left, right, schema, true, definitions);
}

/** Compares two fields of a built-in type, named by its OpenAPI definition. */
export function sameBuiltinField(definition: string, field: string, left: unknown, right: unknown): boolean {
  if (isDeepStrictEqual(left, right)) return true;
  const definitions = indexedOpenApiDefinitions("1.37");
  const schema = definitions[definition];
  const properties = isRecord(schema) && isRecord(schema.properties) ? schema.properties : {};
  return equalValues(left, right, properties[field], goPointerFields(definition)?.has(field) ?? true, definitions);
}

/** Compares two values of a built-in type, named by its OpenAPI definition. */
export function sameBuiltinValue(definition: string, left: unknown, right: unknown): boolean {
  return isDeepStrictEqual(left, right) ||
    equalValues(left, right, { $ref: "#/definitions/" + definition }, false, indexedOpenApiDefinitions("1.37"));
}
