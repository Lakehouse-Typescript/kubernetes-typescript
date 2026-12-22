import { isRecord } from "./types.js";
import { record } from "./json.js";
import { isDeepStrictEqual } from "node:util";

type RecordValue = Record<string, unknown>;

const gvkExtension = "x-kubernetes-group-version-kind";
const componentSections = ["definitions", "parameters", "responses", "securityDefinitions"] as const;
const operationMethods = ["get", "put", "post", "delete", "options", "head", "patch", "trace"] as const;
type ComponentSection = typeof componentSections[number];
type ComponentRenames = Record<ComponentSection, Map<string, string>>;


function pointerToken(value: string): string {
  return value.replaceAll("~", "~0").replaceAll("/", "~1");
}

function pointerName(value: string): string {
  return value.replaceAll("~1", "/").replaceAll("~0", "~");
}

function referencedDefinitions(value: unknown): Set<string> {
  const result = new Set<string>();
  const seen = new WeakSet<object>();
  const pending: unknown[] = [value];
  while (pending.length > 0) {
    const current = pending.pop();
    if (typeof current !== "object" || current === null || seen.has(current)) continue;
    seen.add(current);
    if (Array.isArray(current)) {
      for (const entry of current) pending.push(entry);
      continue;
    }
    const object = current as RecordValue;
    const reference = object.$ref;
    if (typeof reference === "string" && reference.startsWith("#/definitions/")) {
      const name = reference.slice("#/definitions/".length).split("/")[0];
      if (name !== undefined) result.add(pointerName(name));
    }
    for (const entry of Object.values(object)) pending.push(entry);
  }
  return result;
}

export function filterOpenApiV2ForApiService(
  value: unknown,
  group: string,
  version: string,
): RecordValue | undefined {
  const source = record(value);
  const sourcePaths = record(source?.paths);
  if (source === undefined || sourcePaths === undefined) return undefined;
  const prefix = group === "" ? "/api/" + version + "/" : "/apis/" + group + "/" + version + "/";
  const entries = Object.entries(sourcePaths);
  if (!entries.some(([path]) => path.startsWith(prefix))) return undefined;
  const paths = Object.fromEntries(entries.filter(([path]) => path.startsWith(prefix) || path.startsWith("x-")));
  const filtered: RecordValue = { ...source, paths };
  const definitions = record(source.definitions);
  if (definitions !== undefined) {
    const initiallyReferenced = referencedDefinitions(source);
    const remainingReferences = referencedDefinitions(filtered);
    filtered.definitions = Object.fromEntries(Object.entries(definitions).filter(([name]) =>
      !initiallyReferenced.has(name) || remainingReferences.has(name)));
  }
  return structuredClone(filtered);
}

function definitionsEquivalent(left: unknown, right: unknown): boolean {
  const leftRecord = record(left);
  const rightRecord = record(right);
  if (leftRecord === undefined || rightRecord === undefined) return isDeepStrictEqual(left, right);
  const leftWithoutGvk = { ...leftRecord };
  const rightWithoutGvk = { ...rightRecord };
  delete leftWithoutGvk[gvkExtension];
  delete rightWithoutGvk[gvkExtension];
  return isDeepStrictEqual(leftWithoutGvk, rightWithoutGvk);
}

function renameConflicts(
  destination: RecordValue,
  source: RecordValue,
  equivalent: (left: unknown, right: unknown) => boolean,
): Map<string, string> {
  const renames = new Map<string, string>();
  const usedNames = new Set(Object.keys(destination));
  for (const name of Object.keys(source).sort()) {
    if (!Object.hasOwn(destination, name) || equivalent(destination[name], source[name])) continue;
    let suffix = 2;
    while (true) {
      const candidate = name + "_v" + suffix;
      if (Object.hasOwn(destination, candidate)) {
        if (equivalent(destination[candidate], source[name])) {
          renames.set(name, candidate);
          break;
        }
        suffix += 1;
        continue;
      }
      if (usedNames.has(candidate) || Object.hasOwn(source, candidate)) {
        suffix += 1;
        continue;
      }
      renames.set(name, candidate);
      usedNames.add(candidate);
      break;
    }
  }
  return renames;
}

function rewriteReference(
  reference: string,
  renames: ComponentRenames,
): string {
  for (const section of componentSections) {
    const prefix = "#/" + section + "/";
    if (!reference.startsWith(prefix)) continue;
    const tail = reference.slice(prefix.length);
    const separator = tail.indexOf("/");
    const token = separator < 0 ? tail : tail.slice(0, separator);
    const renamed = renames[section].get(pointerName(token));
    return renamed === undefined ? reference : prefix + pointerToken(renamed) + (separator < 0 ? "" : tail.slice(separator));
  }
  return reference;
}

function rewriteReferences(
  value: unknown,
  renames: ComponentRenames,
): unknown {
  if (Array.isArray(value)) {
    return value.map((entry) => rewriteReferences(entry, renames));
  }
  const source = record(value);
  if (source === undefined) return value;
  const result: RecordValue = {};
  for (const [key, entry] of Object.entries(source)) {
    result[key] = key === "$ref" && typeof entry === "string"
      ? rewriteReference(entry, renames)
      : rewriteReferences(entry, renames);
  }
  return result;
}

function prepareIncomingOperations(paths: RecordValue, source: RecordValue, destination: RecordValue): void {
  for (const pathItem of Object.values(paths)) {
    const path = record(pathItem);
    if (path === undefined) continue;
    for (const method of operationMethods) {
      const operation = record(path[method]);
      if (operation === undefined) continue;
      for (const field of ["consumes", "produces", "schemes", "security"]) {
        if (Object.hasOwn(operation, field)) continue;
        if (Object.hasOwn(source, field)) operation[field] = structuredClone(source[field]);
        else if (Object.hasOwn(destination, field)) operation[field] = [];
      }
    }
  }
}

function rewriteOperationSecurity(paths: RecordValue, renames: Map<string, string>): void {
  if (renames.size === 0) return;
  for (const pathItem of Object.values(paths)) {
    const path = record(pathItem);
    if (path === undefined) continue;
    for (const method of operationMethods) {
      const operation = record(path[method]);
      if (operation === undefined || !Array.isArray(operation.security)) continue;
      operation.security = operation.security.map((requirement) => {
        const value = record(requirement);
        return value === undefined ? requirement : renameKeys(value, renames);
      });
    }
  }
}

function renameKeys(source: RecordValue, renames: Map<string, string>): RecordValue {
  const result: RecordValue = {};
  for (const [name, value] of Object.entries(source)) result[renames.get(name) ?? name] = value;
  return result;
}

function mergeGroupVersionKinds(destination: unknown, source: unknown): unknown {
  const destinationRecord = record(destination);
  const sourceRecord = record(source);
  if (destinationRecord === undefined || sourceRecord === undefined) return destination;
  const left = destinationRecord[gvkExtension];
  const right = sourceRecord[gvkExtension];
  if (right === undefined) return destination;
  if (!Array.isArray(left) || !Array.isArray(right)) {
    if (left === undefined) destinationRecord[gvkExtension] = structuredClone(right);
    return destination;
  }
  const values = new Map<string, unknown>();
  for (const value of [...left, ...right]) {
    const valueRecord = record(value);
    const key = valueRecord !== undefined && typeof valueRecord.group === "string" &&
      typeof valueRecord.version === "string" && typeof valueRecord.kind === "string"
      ? valueRecord.group + "/" + valueRecord.version + "." + valueRecord.kind
      : JSON.stringify(value);
    if (!values.has(key)) values.set(key, value);
  }
  destinationRecord[gvkExtension] = [...values.entries()]
    .sort(([leftKey], [rightKey]) => leftKey.localeCompare(rightKey))
    .map(([, value]) => value);
  return destination;
}

function mergeDocument(destination: RecordValue, incoming: RecordValue): void {
  const destinationPaths = record(destination.paths) ?? {};
  const sourcePaths = record(incoming.paths) ?? {};
  const pathsToMerge = Object.fromEntries(Object.entries(sourcePaths)
    .filter(([path]) => !Object.hasOwn(destinationPaths, path)));
  if (Object.keys(pathsToMerge).length === 0) return;

  const incomingPaths = structuredClone(pathsToMerge);
  const source: RecordValue = { ...incoming, paths: incomingPaths };
  prepareIncomingOperations(incomingPaths, source, destination);
  const destinations = Object.fromEntries(componentSections.map((section) => [section, record(destination[section]) ?? {}])) as
    Record<ComponentSection, RecordValue>;
  const renames = Object.fromEntries(componentSections.map((section) => [section, renameConflicts(
    destinations[section], record(source[section]) ?? {}, section === "definitions" ? definitionsEquivalent : isDeepStrictEqual,
  )])) as ComponentRenames;
  const maxConflictPasses = componentSections.reduce((sum, section) => sum + Object.keys(record(source[section]) ?? {}).length, 1);
  const needsRewriting = componentSections.some((section) => renames[section].size > 0);
  for (let pass = 0; needsRewriting && pass < maxConflictPasses; pass += 1) {
    const rewrittenForConflicts = record(rewriteReferences(source, renames)) ?? source;
    let changed = false;
    for (const section of componentSections) {
      const target = renames[section];
      const current = renameKeys(record(rewrittenForConflicts[section]) ?? {}, target);
      const additional = renameConflicts(destinations[section], current, section === "definitions" ? definitionsEquivalent : isDeepStrictEqual);
      const originalNames = new Map([...target].map(([original, renamed]) => [renamed, original]));
      for (const [currentName, renamed] of additional) {
        const originalName = originalNames.get(currentName) ?? currentName;
        if (target.get(originalName) === renamed) continue;
        target.set(originalName, renamed);
        changed = true;
      }
    }
    if (!changed) break;
  }
  const rewritten = record(rewriteReferences(source, renames)) ?? source;
  for (const section of componentSections) {
    const entries = renameKeys(record(rewritten[section]) ?? {}, renames[section]);
    const target = destinations[section];
    for (const [name, value] of Object.entries(entries)) {
      if (!Object.hasOwn(target, name)) target[name] = value;
      else if (section === "definitions" && definitionsEquivalent(target[name], value)) {
        target[name] = mergeGroupVersionKinds(target[name], value);
      }
    }
    if (Object.keys(target).length > 0 || Object.hasOwn(destination, section)) destination[section] = target;
  }
  const rewrittenPaths = record(rewritten.paths) ?? {};
  rewriteOperationSecurity(rewrittenPaths, renames.securityDefinitions);
  Object.assign(destinationPaths, rewrittenPaths);
  destination.paths = destinationPaths;
}

export function mergeOpenApiV2Documents(baseValue: unknown, incomingDocuments: RecordValue[]): RecordValue {
  const base = record(baseValue);
  const merged = base === undefined ? {} : structuredClone(base);
  merged.paths = record(merged.paths) ?? {};
  merged.definitions = record(merged.definitions) ?? {};
  merged.parameters = record(merged.parameters) ?? {};
  for (const document of incomingDocuments) mergeDocument(merged, document);
  return merged;
}

function rewriteOpenApiV2References(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(rewriteOpenApiV2References);
  const source = record(value);
  if (source === undefined) return value;
  const prefixes = [
    ["#/definitions/", "#/components/schemas/"],
    ["#/parameters/", "#/components/parameters/"],
    ["#/responses/", "#/components/responses/"],
    ["#/securityDefinitions/", "#/components/securitySchemes/"],
  ] as const;
  const result: RecordValue = {};
  for (const [key, entry] of Object.entries(source)) {
    if (key === "$ref" && typeof entry === "string") {
      const matchingPrefix = prefixes.find(([prefix]) => entry.startsWith(prefix));
      result[key] = matchingPrefix === undefined
        ? entry
        : matchingPrefix[1] + entry.slice(matchingPrefix[0].length);
    } else {
      result[key] = rewriteOpenApiV2References(entry);
    }
  }
  return result;
}

function convertOpenApiV2Schema(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(convertOpenApiV2Schema);
  const source = record(value);
  if (source === undefined) return value;
  const converted = structuredClone(source);
  if (typeof source.$ref === "string") {
    converted.$ref = record(rewriteOpenApiV2References({ $ref: source.$ref }))?.$ref;
  }
  if (source.type === "file") {
    converted.type = "string";
    converted.format = "binary";
  }
  if (source.format === "int-or-string" || source["x-kubernetes-int-or-string"] === true) {
    delete converted.type;
    if (!Array.isArray(source.oneOf) && !Array.isArray(source.anyOf)) {
      converted.oneOf = [{ type: "integer" }, { type: "string" }];
    }
  }
  if (typeof source["x-nullable"] === "boolean") {
    converted.nullable = source["x-nullable"];
    delete converted["x-nullable"];
  }
  if (typeof source.discriminator === "string") converted.discriminator = { propertyName: source.discriminator };
  for (const field of ["items", "additionalProperties", "not", "allOf", "anyOf", "oneOf"]) {
    if (Object.hasOwn(source, field)) converted[field] = convertOpenApiV2Schema(source[field]);
  }
  for (const field of ["properties", "definitions", "patternProperties"]) {
    const entries = record(source[field]);
    if (entries !== undefined) {
      converted[field] = Object.fromEntries(Object.entries(entries).map(([name, schema]) => [name, convertOpenApiV2Schema(schema)]));
    }
  }
  return converted;
}

const openApiV2ParameterSchemaFields = [
  "type", "format", "items", "default", "enum", "maximum", "exclusiveMaximum", "minimum", "exclusiveMinimum",
  "maxLength", "minLength", "pattern", "maxItems", "minItems", "uniqueItems", "multipleOf",
] as const;

function resolveOpenApiV2Parameter(value: unknown, parameters: RecordValue): RecordValue | undefined {
  let parameter = record(value);
  const seen = new Set<string>();
  while (parameter !== undefined && typeof parameter.$ref === "string") {
    const reference = parameter.$ref;
    if (!reference.startsWith("#/parameters/") || seen.has(reference)) return undefined;
    seen.add(reference);
    const name = pointerName(reference.slice("#/parameters/".length));
    if (!Object.hasOwn(parameters, name)) return undefined;
    parameter = record(parameters[name]);
  }
  return parameter;
}

function isOpenApiV2PayloadParameter(parameter: RecordValue | undefined): boolean {
  return parameter?.in === "body" || parameter?.in === "formData";
}

function convertOpenApiV2ParameterSchema(source: RecordValue): RecordValue {
  const schema: RecordValue = {};
  for (const field of openApiV2ParameterSchemaFields) {
    if (Object.hasOwn(source, field)) {
      schema[field] = field === "items" ? convertOpenApiV2Schema(source[field]) : structuredClone(source[field]);
    }
  }
  return record(convertOpenApiV2Schema(schema)) ?? schema;
}

function convertOpenApiV2Parameter(value: unknown): RecordValue | undefined {
  const source = record(value);
  if (source === undefined) return undefined;
  const converted = record(rewriteOpenApiV2References(source)) ?? {};
  if (typeof source.$ref === "string") return converted;
  const schema = record(source.schema) === undefined
    ? convertOpenApiV2ParameterSchema(source)
    : record(convertOpenApiV2Schema(source.schema)) ?? {};
  for (const field of openApiV2ParameterSchemaFields) delete converted[field];
  delete converted.collectionFormat;
  if (Object.keys(schema).length > 0) converted.schema = schema;
  if (source.type === "array") {
    const collectionFormat = typeof source.collectionFormat === "string" ? source.collectionFormat : "csv";
    const query = source.in === "query";
    if (collectionFormat === "multi" && query) {
      converted.style = "form";
      converted.explode = true;
    } else if (collectionFormat === "ssv" && query) {
      converted.style = "spaceDelimited";
      converted.explode = false;
    } else if (collectionFormat === "pipes" && query) {
      converted.style = "pipeDelimited";
      converted.explode = false;
    } else if (collectionFormat === "csv") {
      converted.style = query ? "form" : "simple";
      converted.explode = false;
    } else {
      converted["x-swagger-collection-format"] = collectionFormat;
    }
  }
  return converted;
}

function convertOpenApiV2RequestBody(parameters: RecordValue[], consumes: string[]): RecordValue | undefined {
  const body = parameters.find((parameter) => parameter.in === "body");
  if (body !== undefined) {
    const schema = record(body.schema);
    if (schema === undefined) return undefined;
    const mediaTypes = consumes.length > 0 ? consumes : ["*/*"];
    const requestBody: RecordValue = {
      content: Object.fromEntries(mediaTypes.map((mediaType) => [mediaType, {
        schema: convertOpenApiV2Schema(schema),
      }])),
    };
    for (const [key, value] of Object.entries(body)) {
      if (key === "description" || key === "required" || key.startsWith("x-")) requestBody[key] = structuredClone(value);
    }
    return requestBody;
  }

  const form = parameters.filter((parameter) => parameter.in === "formData" && typeof parameter.name === "string");
  if (form.length === 0) return undefined;
  const properties: RecordValue = {};
  const required: string[] = [];
  const encoding: RecordValue = {};
  for (const parameter of form) {
    const name = parameter.name;
    if (typeof name !== "string") continue;
    const schema = convertOpenApiV2ParameterSchema(parameter);
    for (const [key, value] of Object.entries(parameter)) {
      if (key === "description" || key.startsWith("x-")) schema[key] = structuredClone(value);
    }
    properties[name] = schema;
    if (parameter.required === true) required.push(name);
    if (parameter.type === "array") {
      const format = typeof parameter.collectionFormat === "string" ? parameter.collectionFormat : "csv";
      const style = format === "ssv" ? "spaceDelimited" : format === "pipes" ? "pipeDelimited" : "form";
      if (["csv", "multi", "ssv", "pipes"].includes(format)) encoding[name] = { style, explode: format === "multi" };
      else schema["x-swagger-collection-format"] = format;
    }
  }
  const schema: RecordValue = { type: "object", properties };
  if (required.length > 0) schema.required = required;
  const mediaTypes = consumes.length > 0 ? consumes : [form.some((parameter) => parameter.type === "file")
    ? "multipart/form-data" : "application/x-www-form-urlencoded"];
  const content = Object.fromEntries(mediaTypes.map((mediaType) => {
    const media: RecordValue = { schema: structuredClone(schema) };
    if (mediaType === "application/x-www-form-urlencoded" && Object.keys(encoding).length > 0) {
      media.encoding = structuredClone(encoding);
    }
    return [mediaType, media];
  }));
  return required.length > 0 ? { required: true, content } : { content };
}

function convertOpenApiV2Response(value: unknown, produces: string[]): RecordValue | undefined {
  const source = record(value);
  if (source === undefined) return undefined;
  const converted = record(rewriteOpenApiV2References(source)) ?? {};
  if (typeof source.$ref === "string") return converted;
  delete converted.schema;
  delete converted.examples;
  const content: RecordValue = {};
  if (isRecord(source.schema)) {
    const mediaTypes = produces.length > 0 ? produces : ["application/json"];
    for (const mediaType of mediaTypes) content[mediaType] = { schema: convertOpenApiV2Schema(source.schema) };
  }
  if (isRecord(source.examples)) {
    for (const [mediaType, example] of Object.entries(source.examples)) {
      content[mediaType] = { ...record(content[mediaType]), example: structuredClone(example) };
    }
  }
  if (Object.keys(content).length > 0) converted.content = content;
  if (isRecord(source.headers)) {
    converted.headers = Object.fromEntries(Object.entries(source.headers).flatMap(([name, rawHeader]) => {
      const header = record(rawHeader);
      if (header === undefined) return [];
      const schema = convertOpenApiV2ParameterSchema(header);
      const result: RecordValue = {};
      for (const [key, entry] of Object.entries(header)) {
        if (key !== "type" && key !== "format" && key !== "items" && key !== "collectionFormat" &&
          !openApiV2ParameterSchemaFields.includes(key as typeof openApiV2ParameterSchemaFields[number])) {
          result[key] = rewriteOpenApiV2References(entry);
        }
      }
      if (Object.keys(schema).length > 0) result.schema = schema;
      return [[name, result]];
    }));
  }
  return converted;
}

function resolveOpenApiV2Response(value: unknown, responses: RecordValue): RecordValue | undefined {
  let response = record(value);
  const seen = new Set<string>();
  while (response !== undefined && typeof response.$ref === "string") {
    const reference = response.$ref;
    if (!reference.startsWith("#/responses/") || seen.has(reference)) return undefined;
    seen.add(reference);
    const name = pointerName(reference.slice("#/responses/".length));
    if (!Object.hasOwn(responses, name)) return undefined;
    response = record(responses[name]);
  }
  return response;
}

function convertOpenApiV2Operation(
  value: unknown,
  defaultConsumes: string[],
  defaultProduces: string[],
  pathParameters: unknown[],
  parameterDefinitions: RecordValue,
  responseDefinitions: RecordValue,
): RecordValue | undefined {
  const source = record(value);
  if (source === undefined) return undefined;
  const converted = record(rewriteOpenApiV2References(source)) ?? {};
  delete converted.parameters;
  delete converted.responses;
  delete converted.consumes;
  delete converted.produces;

  const parameters = Array.isArray(source.parameters) ? source.parameters : [];
  const convertedParameters = parameters.flatMap((parameter) => {
    if (isOpenApiV2PayloadParameter(resolveOpenApiV2Parameter(parameter, parameterDefinitions))) return [];
    const result = convertOpenApiV2Parameter(parameter);
    return result === undefined ? [] : [result];
  });
  if (convertedParameters.length > 0) converted.parameters = convertedParameters;
  const payloadParameters = new Map<string, RecordValue>();
  for (const parameter of [...pathParameters, ...parameters]) {
    const resolved = resolveOpenApiV2Parameter(parameter, parameterDefinitions);
    if (resolved === undefined || !isOpenApiV2PayloadParameter(resolved)) continue;
    const key = typeof resolved.name === "string" ? String(resolved.in) + "/" + resolved.name : String(payloadParameters.size);
    payloadParameters.set(key, resolved);
  }
  const consumes = Array.isArray(source.consumes)
    ? source.consumes.filter((item): item is string => typeof item === "string")
    : defaultConsumes;
  const requestBody = convertOpenApiV2RequestBody([...payloadParameters.values()], consumes);
  if (requestBody !== undefined) converted.requestBody = requestBody;

  const responses = record(source.responses);
  if (responses !== undefined) {
    const produces = Array.isArray(source.produces)
      ? source.produces.filter((item): item is string => typeof item === "string")
      : defaultProduces;
    converted.responses = Object.fromEntries(Object.entries(responses).flatMap(([status, response]) => {
      const resolved = Array.isArray(source.produces) && typeof record(response)?.$ref === "string"
        ? resolveOpenApiV2Response(response, responseDefinitions) ?? response : response;
      const result = convertOpenApiV2Response(resolved, produces);
      return result === undefined ? [] : [[status, result]];
    }));
  }
  return converted;
}

function convertOpenApiV2PathItem(
  value: unknown,
  consumes: string[],
  produces: string[],
  parameterDefinitions: RecordValue,
  responseDefinitions: RecordValue,
): RecordValue | undefined {
  const source = record(value);
  if (source === undefined) return undefined;
  const converted = record(rewriteOpenApiV2References(source)) ?? {};
  const pathParameters = Array.isArray(source.parameters) ? source.parameters : [];
  const convertedParameters = pathParameters.flatMap((parameter) => {
    if (isOpenApiV2PayloadParameter(resolveOpenApiV2Parameter(parameter, parameterDefinitions))) return [];
    const result = convertOpenApiV2Parameter(parameter);
    return result === undefined ? [] : [result];
  });
  if (Array.isArray(source.parameters)) converted.parameters = convertedParameters;
  for (const method of ["get", "put", "post", "delete", "options", "head", "patch", "trace"]) {
    if (Object.hasOwn(source, method)) {
      const operation = convertOpenApiV2Operation(source[method], consumes, produces, pathParameters, parameterDefinitions, responseDefinitions);
      if (operation !== undefined) converted[method] = operation;
    }
  }
  return converted;
}

function convertOpenApiV2SecurityScheme(value: unknown): RecordValue | undefined {
  const source = record(value);
  if (source === undefined) return undefined;
  const converted = record(rewriteOpenApiV2References(source)) ?? {};
  if (source.type === "basic") {
    converted.type = "http";
    converted.scheme = "basic";
    delete converted.name;
    delete converted.in;
  } else if (source.type === "oauth2") {
    const flowNames: Record<string, string> = {
      implicit: "implicit",
      password: "password",
      application: "clientCredentials",
      accessCode: "authorizationCode",
    };
    const flowName = typeof source.flow === "string" ? flowNames[source.flow] : undefined;
    const flow: RecordValue = {};
    if (typeof source.authorizationUrl === "string") flow.authorizationUrl = source.authorizationUrl;
    if (typeof source.tokenUrl === "string") flow.tokenUrl = source.tokenUrl;
    flow.scopes = isRecord(source.scopes) ? structuredClone(source.scopes) : {};
    for (const key of ["type", "flow", "authorizationUrl", "tokenUrl", "scopes"]) delete converted[key];
    converted.type = "oauth2";
    if (flowName !== undefined) converted.flows = { [flowName]: flow };
  }
  return converted;
}

export function convertOpenApiV2ToV3(value: unknown): RecordValue | undefined {
  const source = record(value);
  if (source === undefined || source.swagger !== "2.0") return undefined;
  const globalConsumes = Array.isArray(source.consumes)
    ? source.consumes.filter((item): item is string => typeof item === "string")
    : [];
  const globalProduces = Array.isArray(source.produces)
    ? source.produces.filter((item): item is string => typeof item === "string")
    : [];
  const parameterDefinitions = record(source.parameters) ?? {};
  const responseDefinitions = record(source.responses) ?? {};
  const paths = record(source.paths) ?? {};
  const convertedPaths = Object.fromEntries(Object.entries(paths).flatMap(([path, pathItem]) => {
    if (path.startsWith("x-")) return [[path, structuredClone(pathItem)]];
    const result = convertOpenApiV2PathItem(pathItem, globalConsumes, globalProduces, parameterDefinitions, responseDefinitions);
    return result === undefined ? [] : [[path, result]];
  }));
  const components: RecordValue = {};
  const definitions = record(source.definitions);
  if (definitions !== undefined) {
    components.schemas = Object.fromEntries(Object.entries(definitions).map(([name, schema]) => [name, convertOpenApiV2Schema(schema)]));
  }
  const parameters = record(source.parameters);
  if (parameters !== undefined) {
    components.parameters = Object.fromEntries(Object.entries(parameters).flatMap(([name, parameter]) => {
      if (isOpenApiV2PayloadParameter(resolveOpenApiV2Parameter(parameter, parameterDefinitions))) return [];
      const result = convertOpenApiV2Parameter(parameter);
      return result === undefined ? [] : [[name, result]];
    }));
  }
  const responses = record(source.responses);
  if (responses !== undefined) {
    components.responses = Object.fromEntries(Object.entries(responses).flatMap(([name, response]) => {
      const result = convertOpenApiV2Response(response, globalProduces);
      return result === undefined ? [] : [[name, result]];
    }));
  }
  const securityDefinitions = record(source.securityDefinitions);
  if (securityDefinitions !== undefined) {
    components.securitySchemes = Object.fromEntries(Object.entries(securityDefinitions).flatMap(([name, scheme]) => {
      const result = convertOpenApiV2SecurityScheme(scheme);
      return result === undefined ? [] : [[name, result]];
    }));
  }
  const converted: RecordValue = {
    openapi: "3.0.0",
    info: isRecord(source.info) ? structuredClone(source.info) : { title: "Kubernetes API", version: "v1" },
    paths: convertedPaths,
    components,
  };
  if (isRecord(source.externalDocs)) converted.externalDocs = structuredClone(source.externalDocs);
  if (Array.isArray(source.tags)) converted.tags = structuredClone(source.tags);
  if (Array.isArray(source.security)) converted.security = structuredClone(source.security);
  for (const [key, entry] of Object.entries(source)) {
    if (key.startsWith("x-") && !Object.hasOwn(converted, key)) converted[key] = structuredClone(entry);
  }
  return converted;
}
