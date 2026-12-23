import { isDeepStrictEqual } from "node:util";
import { compileRE2 } from "../util/re2.js";
import { pruneCustomResource } from "./custom-resource-defaults.js";
import { ApiError } from "./errors.js";
import { record } from "./json.js";
import { validateResourceSchema, type ResourceDefinition } from "./resources.js";
import type { KubernetesObject, StatusCause } from "./types.js";

type Schema = Record<string, unknown>;
type Level = "root" | "item" | "field";

/** Upstream relaxes these groups of rules, one by one, for definitions that already break them. */
type Rule = "structural" | "prunedDefaults" | "atomicSetItems" | "listKeys";
type Report = (field: string, message: string, reason?: string, rule?: Rule) => void;

const invalid = "FieldValueInvalid";
const required = "FieldValueRequired";
const forbidden = "FieldValueForbidden";
const notSupported = "FieldValueNotSupported";

const metaFields = new Set(["metadata", "kind", "apiVersion"]);
const unsupportedKeywords = ["id", "additionalItems", "patternProperties", "definitions", "dependencies"];
const integerOrString = [{ type: "integer" }, { type: "string" }];
// With the status subresource, the status is validated by properties.status alone, so the root may hold nothing else.
const rootKeywordsWithStatus = new Set(["description", "type", "format", "title", "maximum", "exclusiveMaximum", "minimum",
  "exclusiveMinimum", "maxLength", "minLength", "pattern", "maxItems", "minItems", "uniqueItems", "multipleOf", "required", "items",
  "properties", "externalDocs", "example", "x-kubernetes-preserve-unknown-fields", "x-kubernetes-validations"]);
const forbiddenInValueValidation: Array<[string, string]> = [
  ["type", "must be empty to be structural"],
  ["additionalProperties", "must be undefined to be structural"],
  ["default", "must be undefined to be structural"],
  ["title", "must be empty to be structural"],
  ["description", "must be empty to be structural"],
  ["nullable", "must be false to be structural"],
  ["x-kubernetes-preserve-unknown-fields", "must be false to be structural"],
  ["x-kubernetes-embedded-resource", "must be false to be structural"],
  ["x-kubernetes-int-or-string", "must be false to be structural"],
  ["x-kubernetes-list-map-keys", "must be empty to be structural"],
  ["x-kubernetes-list-type", "must be undefined to be structural"],
  ["x-kubernetes-map-type", "must be undefined to be structural"],
  ["x-kubernetes-validations", "must be empty to be structural"],
];

function isSet(value: unknown): boolean {
  return value !== undefined && value !== null && value !== false && value !== "" && !(Array.isArray(value) && value.length === 0);
}

function schemas(value: unknown): Schema[] {
  return Array.isArray(value) ? value.map((entry) => record(entry) ?? {}) : [];
}

function properties(schema: Schema): Array<[string, Schema]> {
  return Object.entries(record(schema.properties) ?? {}).map(([name, child]) => [name, record(child) ?? {}]);
}

function checkPattern(schema: Schema, field: string, report: Report): void {
  if (typeof schema.pattern !== "string" || schema.pattern === "") return;
  try {
    compileRE2(schema.pattern);
  } catch {
    report(field + ".pattern", "must be a valid regular expression");
  }
}

/** The structural schema that value validation refers to, or undefined when that schema is already known to be missing. */
interface Structure {
  schema: Schema;
  field: string;
}

function structureAt(structure: Structure | undefined, child: unknown, suffix: string, usedAt: string, report: Report): Structure | undefined {
  if (structure === undefined) return undefined;
  const schema = record(child), field = structure.field + suffix;
  if (schema !== undefined) return { schema, field };
  report(field, "Required value: because it is defined in " + usedAt, required);
  return undefined;
}

/** Checks a schema below anyOf, allOf, oneOf or not. It may only restrict fields that the structural part describes. */
function checkValueValidation(schema: Schema, structure: Structure | undefined, field: string, report: Report, integerPattern = false): void {
  for (const [keyword, message] of forbiddenInValueValidation) {
    const value = schema[keyword];
    if (keyword === "default" ? value !== undefined && value !== null : isSet(value)) report(field + "." + keyword, message, forbidden);
  }
  checkPattern(schema, field, report);
  checkJunctors(schema, structure, field, report, integerPattern);
  const items = record(schema.items);
  if (items !== undefined) {
    const path = field + ".items";
    checkValueValidation(items, structureAt(structure, structure?.schema.items, ".items", path, report), path, report);
  }
  const described = record(structure?.schema.properties) ?? {};
  for (const [name, child] of properties(schema)) {
    const suffix = ".properties." + name, path = field + suffix;
    if (name === "metadata") report(path, "must not be specified in a nested context", forbidden);
    const property = Object.hasOwn(described, name) ? described[name] : undefined;
    checkValueValidation(child, structureAt(structure, property, suffix, path, report), path, report);
  }
}

function checkJunctors(schema: Schema, structure: Structure | undefined, field: string, report: Report, skipAnyOf = false): void {
  if (!skipAnyOf && !isDeepStrictEqual(schema.anyOf, integerOrString)) {
    schemas(schema.anyOf).forEach((child, index) => checkValueValidation(child, structure, `${field}.anyOf[${index}]`, report));
  }
  schemas(schema.allOf).forEach((child, index) => {
    const integerPattern = index === 0 && isDeepStrictEqual(child.anyOf, integerOrString);
    checkValueValidation(child, structure, `${field}.allOf[${index}]`, report, integerPattern);
  });
  schemas(schema.oneOf).forEach((child, index) => checkValueValidation(child, structure, `${field}.oneOf[${index}]`, report));
  const not = record(schema.not);
  if (not !== undefined) checkValueValidation(not, structure, field + ".not", report);
}

function checkMetadata(metadata: Schema, root: boolean, field: string, report: Report): void {
  if (metadata.type !== "object") report(field + ".type", "must be object");
  if (!root) return;
  const { type: _type, default: _default, properties: _properties, ...others } = metadata;
  const restrictsOnlyNames = properties(metadata).every(([name]) => name === "name" || name === "generateName");
  if (!restrictsOnlyNames || Object.values(others).some(isSet)) {
    report(field, "must not specify anything other than name and generateName, but metadata is implicitly specified", forbidden);
  }
}

function checkList(schema: Schema, field: string, report: Report): void {
  const listType = schema["x-kubernetes-list-type"], mapType = schema["x-kubernetes-map-type"];
  const typeReason = isSet(schema.type) ? invalid : required;
  if (mapType !== undefined) {
    if (schema.type !== "object") report(field + ".type", "must be object if x-kubernetes-map-type is specified", typeReason);
    if (mapType !== "atomic" && mapType !== "granular") {
      report(field + ".x-kubernetes-map-type", "must be atomic or granular", notSupported);
    }
  }
  const keys = Array.isArray(schema["x-kubernetes-list-map-keys"]) ? schema["x-kubernetes-list-map-keys"] : [];
  if (keys.length > 0 && listType !== "map") {
    report(field + ".x-kubernetes-list-type", "must be map if x-kubernetes-list-map-keys is non-empty", listType === undefined ? required : invalid);
  }
  if (listType === undefined) return;
  if (schema.type !== "array") report(field + ".type", "must be array if x-kubernetes-list-type is specified", typeReason);
  if (listType !== "atomic" && listType !== "set" && listType !== "map") {
    report(field + ".x-kubernetes-list-type", "must be atomic, set, or map", notSupported);
    return;
  }
  const items = record(schema.items);
  if (items === undefined || listType === "atomic") return;
  if (items.nullable === true) {
    report(field + ".items.nullable", "cannot be nullable when x-kubernetes-list-type is " + listType, forbidden, "listKeys");
  }
  if (listType === "set") {
    const itemListType = items["x-kubernetes-list-type"];
    if (items.type === "array" && itemListType !== undefined && itemListType !== "atomic") {
      report(field + ".items.x-kubernetes-list-type", "must be atomic as item of a list with x-kubernetes-list-type=set", invalid, "atomicSetItems");
    } else if (items.type === "object" && items["x-kubernetes-map-type"] !== "atomic") {
      report(field + ".items.x-kubernetes-map-type", "must be atomic as item of a list with x-kubernetes-list-type=set", invalid, "atomicSetItems");
    }
    return;
  }
  const keysField = field + ".x-kubernetes-list-map-keys";
  if (keys.length === 0) report(keysField, "must not be empty if x-kubernetes-list-type is map", required);
  if (items.type !== "object") {
    report(field + ".items.type", "must be object if parent array's x-kubernetes-list-type is map");
    return;
  }
  if (new Set(keys).size !== keys.length) report(keysField, "must not contain duplicate entries");
  const itemProperties = record(items.properties) ?? {};
  const requiredKeys = Array.isArray(items.required) ? items.required : [];
  for (const key of keys) {
    const property = typeof key === "string" && Object.hasOwn(itemProperties, key) ? record(itemProperties[key]) : undefined;
    if (property === undefined) {
      report(keysField, "entries must all be names of item properties");
      continue;
    }
    const path = `${field}.items.properties.${String(key)}`;
    if (property.type === "array" || property.type === "object") {
      report(path + ".type", "must be a scalar type if parent array's x-kubernetes-list-type is map");
    }
    if (!requiredKeys.includes(key) && (property.default === undefined || property.default === null)) {
      report(path + ".default", "this property is in x-kubernetes-list-map-keys, so it must have a default or be a required property",
        required, "listKeys");
    }
    if (property.nullable === true) {
      report(path + ".nullable", "this property is in x-kubernetes-list-map-keys, so it cannot be nullable", forbidden, "listKeys");
    }
  }
}

interface KeywordContext {
  /** Inside the type or object metadata of the resource or of an embedded one. */
  metadata?: boolean;
  /** Why a default is not allowed here. */
  noDefaults?: string;
}

/** Checks the keywords that upstream limits everywhere, including below anyOf, allOf, oneOf and not. */
function checkKeywords(schema: Schema, field: string, report: Report, context: KeywordContext = {}, root = false): void {
  for (const keyword of unsupportedKeywords) {
    if (isSet(schema[keyword])) report(field + "." + keyword, keyword + " is not supported", forbidden);
  }
  if (context.noDefaults !== undefined && schema.default !== undefined && schema.default !== null) {
    report(field + ".default", "must not be set " + context.noDefaults, forbidden);
  }
  const embedded = schema["x-kubernetes-embedded-resource"] === true;
  if (context.metadata === true && embedded) {
    report(field + ".x-kubernetes-embedded-resource", "must not be used inside of resource meta", forbidden);
  }
  if (schema.uniqueItems === true) {
    report(field + ".uniqueItems", "cannot be set to true since the runtime complexity becomes quadratic", forbidden);
  }
  if (schema["x-kubernetes-preserve-unknown-fields"] === false) {
    report(field + ".x-kubernetes-preserve-unknown-fields", "must be true or undefined");
  }
  const additional = schema.additionalProperties, values = record(additional);
  if (properties(schema).length > 0 && (additional === false || values !== undefined)) {
    report(field + ".additionalProperties", "additionalProperties and properties are mutual exclusive", forbidden);
  }
  checkList(schema, field, report);
  if (values !== undefined) {
    // Pruning cannot tell which values of a metadata map a default belongs to.
    const noDefaults = context.metadata === true ? "inside additionalProperties applying to object metadata" : context.noDefaults;
    checkKeywords(values, field + ".additionalProperties", report, { ...context, noDefaults });
  }
  for (const [name, child] of properties(schema)) {
    const metadata = (root || embedded) && metaFields.has(name);
    checkKeywords(child, field + ".properties." + name, report, {
      metadata: metadata || context.metadata,
      noDefaults: root && metadata ? "in top-level " + name : context.noDefaults,
    });
  }
  for (const keyword of ["items", "not"]) {
    const child = record(schema[keyword]);
    if (child !== undefined) checkKeywords(child, field + "." + keyword, report, context);
  }
  for (const keyword of ["allOf", "anyOf", "oneOf"]) {
    schemas(schema[keyword]).forEach((child, index) => checkKeywords(child, `${field}.${keyword}[${index}]`, report, context));
  }
}

function checkStructure(schema: Schema, field: string, level: Level, report: Report): void {
  const embedded = schema["x-kubernetes-embedded-resource"] === true;
  const preservesUnknown = schema["x-kubernetes-preserve-unknown-fields"] === true;
  const items = record(schema.items), additional = schema.additionalProperties;
  if (schema.type === "array" && items === undefined) report(field + ".items", "must be specified", required);
  if (additional !== undefined && additional !== null) {
    if (level === "root") report(field + ".additionalProperties", "must not be used at the root", forbidden);
    if (embedded) {
      report(field + ".additionalProperties", "must not be used if x-kubernetes-embedded-resource is set", forbidden);
    }
  }
  if (schema["x-kubernetes-int-or-string"] === true) {
    if (preservesUnknown) {
      report(field + ".x-kubernetes-preserve-unknown-fields", "must be false if x-kubernetes-int-or-string is true");
    }
    if (embedded) report(field + ".x-kubernetes-embedded-resource", "must be false if x-kubernetes-int-or-string is true");
  }
  const declared = record(schema.properties) ?? {};
  if (embedded) {
    if (schema.type !== "object") {
      report(field + ".type", "must be object if x-kubernetes-embedded-resource is true", isSet(schema.type) ? invalid : required);
    }
    if (!preservesUnknown && Object.keys(declared).length === 0) {
      report(field + ".properties",
        "must not be empty if x-kubernetes-embedded-resource is true without x-kubernetes-preserve-unknown-fields", required);
    }
  }
  if (embedded || level === "root") {
    for (const name of ["kind", "apiVersion"]) {
      const property = record(declared[name]);
      if (property !== undefined && property.type !== "string") report(`${field}.properties.${name}.type`, "must be string");
    }
    const metadata = record(declared.metadata);
    if (metadata !== undefined) checkMetadata(metadata, level === "root", field + ".properties.metadata", report);
  }
  checkPattern(schema, field, report);
  checkJunctors(schema, { schema, field }, field, report);
  if (items !== undefined) checkStructure(items, field + ".items", "item", report);
  const values = record(additional);
  if (values !== undefined) checkStructure(values, field + ".additionalProperties", "field", report);
  for (const [name, child] of properties(schema)) checkStructure(child, field + ".properties." + name, "field", report);
}

function checkDefault(schema: Schema, field: string, report: Report, metadata: boolean): void {
  const value = schema.default;
  if (value === undefined || value === null) return;
  // Wrap the value, because pruning keeps apiVersion, kind and metadata at the outermost level.
  const wrapper: Schema = { type: "object", properties: { value: schema } };
  if (!metadata && !isDeepStrictEqual(record(pruneCustomResource({ value }, wrapper))?.value, value)) {
    report(field + ".default", "must not have unknown fields", invalid, "prunedDefaults");
  }
  try {
    const resource = { openApiSchema: schema } as unknown as ResourceDefinition;
    validateResourceSchema(structuredClone(value), resource, "", undefined, { fieldValidation: "Ignore" });
  } catch (error) {
    if (!(error instanceof ApiError)) throw error;
    for (const cause of error.details.causes ?? []) {
      const path = cause.field ?? "";
      report(field + ".default" + (path === "" || path.startsWith("[") ? "" : ".") + path, cause.message ?? "", cause.reason);
    }
  }
}

function checkDefaults(schema: Schema, field: string, report: Report, metadata = false, root = false): void {
  checkDefault(schema, field, report, metadata);
  const items = record(schema.items);
  if (items !== undefined) checkDefaults(items, field + ".items", report, metadata);
  const embedded = root || schema["x-kubernetes-embedded-resource"] === true;
  for (const [name, child] of properties(schema)) {
    checkDefaults(child, field + ".properties." + name, report, metadata || embedded && metaFields.has(name));
  }
}

function versionSchemas(definition: KubernetesObject): Array<{ schema: Schema; field: string; status: boolean }> {
  return schemas(definition.spec?.versions).flatMap((version, index) => {
    const schema = record(record(version.schema)?.openAPIV3Schema);
    const status = record(version.subresources)?.status;
    return schema === undefined ? [] : [{
      schema, field: `spec.versions[${index}].schema.openAPIV3Schema`, status: status !== undefined && status !== null,
    }];
  });
}

function definitionSchemaCauses(definition: KubernetesObject): Array<StatusCause & { rule: Rule }> {
  const causes: Array<StatusCause & { rule: Rule }> = [];
  const report: Report = (field, message, reason = invalid, rule = "structural") => {
    causes.push({ field, message, reason, rule });
  };
  for (const { schema, field, status } of versionSchemas(definition)) {
    if (status && Object.keys(schema).some((keyword) => isSet(schema[keyword]) && !rootKeywordsWithStatus.has(keyword))) {
      report(field, `only ${[...rootKeywordsWithStatus].join(", ")} are allowed at the root of the schema if the status subresource is enabled`);
    }
    if (schema.nullable === true) report(field + ".nullable", "cannot be true at the root", forbidden);
    const before = causes.length;
    checkStructure(schema, field, "root", report);
    // Defaults are only meaningful when the schema around them is valid.
    if (causes.length === before) checkDefaults(schema, field, report, false, true);
    checkKeywords(schema, field, report, {}, true);
  }
  return causes;
}

/**
 * Checks the schemas of a CustomResourceDefinition when a client writes it. A definition that already broke
 * a group of rules may keep doing so, which lets clients update definitions that an older release accepted.
 */
export function customResourceDefinitionSchemaCauses(definition: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  const causes = definitionSchemaCauses(definition);
  if (causes.length === 0) return [];
  const tolerated = new Set(previous === undefined ? [] : definitionSchemaCauses(previous).map((cause) => cause.rule));
  return causes.filter((cause) => !tolerated.has(cause.rule)).map(({ rule: _rule, ...cause }) => cause);
}
