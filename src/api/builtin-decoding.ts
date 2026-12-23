import type { EmulationVersion } from "../config/effective-version.js";
import { copyPlainObject } from "../util/clone.js";
import { quantityString, resourceListQuantityString } from "./quantity-string.js";
import { isRecord } from "./types.js";

// Copies a value the way Go decodes JSON into a typed field. A null list or map item decodes to the zero value.
type Decoder = (value: unknown, depth: number) => unknown;
type Definitions = Record<string, unknown>;

const definitionPrefix = "#/definitions/";
const quantityDefinition = "io.k8s.apimachinery.pkg.api.resource.Quantity";
// Go types with their own JSON decoding. They keep nested nulls.
const freeFormDefinitions = new Set([
  "io.k8s.apimachinery.pkg.apis.meta.v1.FieldsV1", "io.k8s.apimachinery.pkg.runtime.RawExtension",
]);
const maximumDepth = 128;
const decoders = new Map<EmulationVersion, Map<string, Decoder>>();

const decodeFreeForm: Decoder = (value) => copyPlainObject(value);

function plainRecord(value: unknown): value is Record<string, unknown> {
  if (!isRecord(value)) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

function setProperty(target: Record<string, unknown>, key: string, value: unknown): void {
  if (key === "__proto__") Object.defineProperty(target, key, { value, writable: true, configurable: true, enumerable: true });
  else target[key] = value;
}

function decodeQuantity(format: (value: string | number) => string): Decoder {
  return (value) => {
    if (value === null) return "0";
    return typeof value === "string" || typeof value === "number" ? format(value) : copyPlainObject(value);
  };
}

function decodeMap(decodeItem: Decoder): Decoder {
  return (value, depth) => {
    if (value === null) return {};
    if (!plainRecord(value) || depth > maximumDepth) return copyPlainObject(value);
    const result: Record<string, unknown> = {};
    for (const key of Object.keys(value)) {
      const item = value[key];
      if (item !== undefined) setProperty(result, key, decodeItem(item, depth + 1));
    }
    return result;
  };
}

function decodeList(decodeItem: Decoder): Decoder {
  return (value, depth) => {
    if (value === null) return [];
    if (!Array.isArray(value) || depth > maximumDepth) return copyPlainObject(value);
    return value.map((item: unknown) => decodeItem(item, depth + 1));
  };
}

function decodeStruct(properties: Record<string, unknown>, owner: string, version: EmulationVersion, definitions: Definitions): Decoder {
  const fields = new Map<string, Decoder>();
  return (value, depth) => {
    if (value === null) return {};
    if (!plainRecord(value) || depth > maximumDepth) return copyPlainObject(value);
    const result: Record<string, unknown> = {};
    for (const key of Object.keys(value)) {
      const item = value[key];
      let decode = fields.get(key);
      if (decode === undefined) {
        // Schema validation reports unknown fields, so they must stay as they were sent.
        if (!Object.hasOwn(properties, key)) {
          setProperty(result, key, copyPlainObject(item));
          continue;
        }
        decode = schemaDecoder(properties[key], owner, version, definitions);
        fields.set(key, decode);
      }
      if (item !== undefined && item !== null) setProperty(result, key, decode(item, depth + 1));
    }
    return result;
  };
}

function schemaDecoder(schema: unknown, owner: string, version: EmulationVersion, definitions: Definitions): Decoder {
  if (!isRecord(schema)) return decodeFreeForm;
  if (typeof schema.$ref === "string" && schema.$ref.startsWith(definitionPrefix)) {
    return definitionDecoder(schema.$ref.slice(definitionPrefix.length), version, definitions);
  }
  if (isRecord(schema.properties)) return decodeStruct(schema.properties, owner, version, definitions);
  if (isRecord(schema.additionalProperties)) {
    // Every quantity map in the core group is a ResourceList.
    return decodeMap(owner.startsWith("io.k8s.api.core.") && schema.additionalProperties.$ref === definitionPrefix + quantityDefinition
      ? decodeQuantity(resourceListQuantityString) : schemaDecoder(schema.additionalProperties, owner, version, definitions));
  }
  if (schema.type === "array") return decodeList(schemaDecoder(schema.items, owner, version, definitions));
  if (schema.type === undefined || schema.type === "object") return decodeFreeForm;
  const zero = schema.type === "boolean" ? false : schema.type === "string" ? "" : 0;
  return (value) => value === null ? zero : typeof value === "object" ? copyPlainObject(value) : value;
}

function definitionDecoder(name: string, version: EmulationVersion, definitions: Definitions): Decoder {
  if (name === quantityDefinition) return decodeQuantity(quantityString);
  if (freeFormDefinitions.has(name)) return decodeFreeForm;
  let known = decoders.get(version);
  if (known === undefined) decoders.set(version, known = new Map<string, Decoder>());
  let decode = known.get(name);
  if (decode === undefined) known.set(name, decode = schemaDecoder(definitions[name], name, version, definitions));
  return decode;
}

/**
 * Copies a built-in object the way upstream decodes it: null fields are unset, null map values become
 * zero values, and quantities take their canonical form. Values of the wrong type are left for validation.
 */
export function decodeBuiltinObject(
  value: Record<string, unknown>, schemaName: string, version: EmulationVersion, definitions: Definitions,
): Record<string, unknown> {
  return definitionDecoder(schemaName, version, definitions)(value, 0) as Record<string, unknown>;
}
