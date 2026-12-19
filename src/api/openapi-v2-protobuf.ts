import { fileURLToPath } from "node:url";
import protobuf from "protobufjs";
import { record } from "./json.js";

type Value = Record<string, unknown>;

const schemaPath = fileURLToPath(new URL("../../upstream/gnostic/openapi-v2.proto", import.meta.url));
let root: protobuf.Root | undefined;

const maps: Record<string, { field: string; value: string }> = {
  Definitions: { field: "additionalProperties", value: "Schema" },
  Properties: { field: "additionalProperties", value: "Schema" },
  ParameterDefinitions: { field: "additionalProperties", value: "Parameter" },
  ResponseDefinitions: { field: "additionalProperties", value: "Response" },
  Headers: { field: "additionalProperties", value: "Header" },
  Examples: { field: "additionalProperties", value: "Any" },
  Default: { field: "additionalProperties", value: "Any" },
  Oauth2Scopes: { field: "additionalProperties", value: "string" },
  SecurityDefinitions: { field: "additionalProperties", value: "SecurityDefinitionsItem" },
  SecurityRequirement: { field: "additionalProperties", value: "StringArray" },
};

function namedEntries(source: Value, valueType: string): Value[] {
  return Object.entries(source).map(([name, value]) => ({ name, value: convert(valueType, value) }));
}

function convert(type: string, value: unknown): unknown {
  if (type === "string") return value;
  if (type === "Any") return { yaml: JSON.stringify(value) };
  if (type === "TypeItem") return { value: Array.isArray(value) ? value : [value] };
  if (type === "StringArray") return { value };
  if (type === "ItemsItem") return { schema: (Array.isArray(value) ? value : [value]).map((entry) => convert("Schema", entry)) };
  if (type === "AdditionalPropertiesItem") {
    return typeof value === "boolean" ? { boolean: value } : { schema: convert("Schema", value) };
  }
  const source = record(value) ?? {};
  if (type === "ParametersItem") {
    return typeof source.$ref === "string" ? { jsonReference: convert("JsonReference", source) } : { parameter: convert("Parameter", source) };
  }
  if (type === "Parameter") {
    return source.in === "body" ? { bodyParameter: convert("BodyParameter", source) } : { nonBodyParameter: convert("NonBodyParameter", source) };
  }
  if (type === "NonBodyParameter") {
    const variants: Record<string, [string, string]> = {
      header: ["headerParameterSubSchema", "HeaderParameterSubSchema"],
      formData: ["formDataParameterSubSchema", "FormDataParameterSubSchema"],
      query: ["queryParameterSubSchema", "QueryParameterSubSchema"],
      path: ["pathParameterSubSchema", "PathParameterSubSchema"],
    };
    const variant = variants[String(source.in)];
    return variant === undefined ? {} : { [variant[0]]: convert(variant[1], source) };
  }
  if (type === "ResponseValue") {
    return typeof source.$ref === "string" ? { jsonReference: convert("JsonReference", source) } : { response: convert("Response", source) };
  }
  if (type === "SchemaItem") {
    return source.type === "file" ? { fileSchema: convert("FileSchema", source) } : { schema: convert("Schema", source) };
  }
  if (type === "SecurityDefinitionsItem") {
    const variants: Record<string, [string, string]> = {
      basic: ["basicAuthenticationSecurity", "BasicAuthenticationSecurity"],
      apiKey: ["apiKeySecurity", "ApiKeySecurity"],
      implicit: ["oauth2ImplicitSecurity", "Oauth2ImplicitSecurity"],
      password: ["oauth2PasswordSecurity", "Oauth2PasswordSecurity"],
      application: ["oauth2ApplicationSecurity", "Oauth2ApplicationSecurity"],
      accessCode: ["oauth2AccessCodeSecurity", "Oauth2AccessCodeSecurity"],
    };
    const variant = variants[String(source.type === "oauth2" ? source.flow : source.type)];
    return variant === undefined ? {} : { [variant[0]]: convert(variant[1], source) };
  }
  const map = maps[type];
  if (map !== undefined) return { [map.field]: namedEntries(source, map.value) };
  if (type === "Paths" || type === "Responses") {
    const entries = Object.entries(source).filter(([key]) => !key.startsWith("x-"));
    const extensions = Object.fromEntries(Object.entries(source).filter(([key]) => key.startsWith("x-")));
    const field = type === "Paths" ? "path" : "responseCode";
    const valueType = type === "Paths" ? "PathItem" : "ResponseValue";
    return { [field]: entries.map(([name, entry]) => ({ name, value: convert(valueType, entry) })),
      vendorExtension: namedEntries(extensions, "Any") };
  }
  root ??= protobuf.loadSync(schemaPath);
  const message = root.lookupType(`openapi.v2.${type}`);
  const result: Value = {};
  for (const field of message.fieldsArray) {
    if (field.name === "vendorExtension") {
      result[field.name] = namedEntries(Object.fromEntries(Object.entries(source).filter(([key]) => key.startsWith("x-"))), "Any");
      continue;
    }
    const key = field.name === "_ref" ? "$ref" : field.name;
    const entry = source[key];
    if (entry === undefined || entry === null) continue;
    const convertField = (item: unknown): unknown => field.type === "string" || field.type === "bool" ||
      field.type === "double" || field.type === "int64" ? item : convert(field.type, item);
    result[field.name] = field.repeated && Array.isArray(entry) ? entry.map(convertField) : convertField(entry);
  }
  return result;
}

export function encodeOpenApiV2(document: unknown): Buffer {
  root ??= protobuf.loadSync(schemaPath);
  const type = root.lookupType("openapi.v2.Document");
  return Buffer.from(type.encode(convert("Document", document) as Value).finish());
}
