import { record } from "./json.js";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { indexedOpenApiV3Schemas } from "./openapi-schema-index.js";
import type { ResourceDefinition, ResourceRegistry } from "./resources.js";
import type { EmulationVersion } from "../config/effective-version.js";

type OpenApiObject = Record<string, unknown>;

export interface OpenApiV3Payload {
  body: string;
  hash: string;
}

// Cache weights use the number of UTF-16 characters in the serialized source.
const specificationCacheLimit = 4 * 1024 * 1024;
const documentCacheLimit = 4 * 1024 * 1024;
const cacheEntryLimit = 128;

class LruCache<T> {
  private readonly entries = new Map<string, { value: T; size: number }>();
  private size = 0;

  constructor(private readonly limit: number) {}

  get(key: string): T | undefined {
    const entry = this.entries.get(key);
    if (entry === undefined) return undefined;
    this.entries.delete(key);
    this.entries.set(key, entry);
    return entry.value;
  }

  set(key: string, value: T, size: number): void {
    const previous = this.entries.get(key);
    if (previous !== undefined) {
      this.size -= previous.size;
      this.entries.delete(key);
    }
    if (size > this.limit) return;
    while (this.size + size > this.limit || this.entries.size >= cacheEntryLimit) {
      const oldest = this.entries.keys().next().value as string | undefined;
      if (oldest === undefined) break;
      this.size -= this.entries.get(oldest)!.size;
      this.entries.delete(oldest);
    }
    this.entries.set(key, { value, size });
    this.size += size;
  }

  clear(): void {
    this.entries.clear();
    this.size = 0;
  }
}

const staticSpecifications = new LruCache<OpenApiObject | null>(specificationCacheLimit);
const staticDiscoveryPaths = new Set([
  "api",
  "apis",
  "version",
  ".well-known/openid-configuration",
  "openid/v1/jwks",
]);

export function openApiV3SchemaAtPath(resource: ResourceDefinition, path: string[]): OpenApiObject | undefined {
  const schemas = indexedOpenApiV3Schemas(resource.schemaVersion ?? "1.37", staticSpecificationPath(resource.group, resource.version));
  let schema: unknown = resource.openApiSchema ?? (resource.schemaName === undefined ? undefined : schemas?.[resource.schemaName]);
  const resolve = (value: unknown): OpenApiObject | undefined => {
    const object = record(value);
    if (object === undefined) return undefined;
    if (Array.isArray(object.allOf)) {
      const { allOf, ...overrides } = object;
      return Object.assign({}, ...allOf.map((part) => resolve(part) ?? {}), overrides) as OpenApiObject;
    }
    const reference = object.$ref;
    if (typeof reference !== "string" || !reference.startsWith("#/components/schemas/")) return object;
    const name = reference.slice("#/components/schemas/".length).replaceAll("~1", "/").replaceAll("~0", "~");
    const target = record(schemas?.[name]);
    if (target === undefined) return object;
    const { $ref: _reference, ...overrides } = object;
    return { ...target, ...overrides };
  };
  for (const segment of path) {
    const current = resolve(schema);
    if (current === undefined) return undefined;
    if ((segment === "@item" || segment.startsWith("k:") || segment.startsWith("v:") || segment.startsWith("i:")) && record(current.items) !== undefined) {
      schema = current.items;
    } else {
      const properties = record(current.properties);
      schema = properties?.[segment] ?? current.additionalProperties;
    }
  }
  return resolve(schema);
}


function staticSpecificationPath(group: string, version: string): string {
  return (group === "" ? "api/" : "apis/" + group + "/") + version;
}

function loadStaticSpecification(path: string, version: EmulationVersion = "1.37"): OpenApiObject | undefined {
  const key = `${version}/${path}`;
  const cached = staticSpecifications.get(key);
  if (cached !== undefined) return cached ?? undefined;
  const filename = path.replaceAll("/", "__") + "_openapi.json";
  try {
    const source = readFileSync(new URL(`../../upstream/v${version}/openapi-v3/${filename}`, import.meta.url), "utf8");
    const parsed = JSON.parse(source) as unknown;
    const specification = record(parsed);
    if (specification === undefined) throw new Error("upstream OpenAPI v3 document is not an object: " + filename);
    staticSpecifications.set(key, specification, source.length);
    return specification;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      staticSpecifications.set(key, null, key.length + 1);
      return undefined;
    }
    throw error;
  }
}

function coreSchemas(version: EmulationVersion): OpenApiObject {
  return indexedOpenApiV3Schemas(version, "api/v1") ?? {};
}

function rewriteReferences(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(rewriteReferences);
  const source = record(value);
  if (source === undefined) return value;
  const result: OpenApiObject = {};
  for (const [key, entry] of Object.entries(source)) {
    if (key === "$ref" && typeof entry === "string" && entry.startsWith("#/definitions/")) {
      result[key] = "#/components/schemas/" + entry.slice("#/definitions/".length);
    } else {
      result[key] = rewriteReferences(entry);
    }
  }
  return result;
}

function referencedSchemas(value: unknown, references = new Set<string>()): Set<string> {
  if (Array.isArray(value)) {
    for (const entry of value) referencedSchemas(entry, references);
    return references;
  }
  const source = record(value);
  if (source === undefined) return references;
  const reference = source.$ref;
  if (typeof reference === "string" && reference.startsWith("#/components/schemas/")) {
    references.add(reference.slice("#/components/schemas/".length).replaceAll("~1", "/").replaceAll("~0", "~"));
  }
  for (const entry of Object.values(source)) referencedSchemas(entry, references);
  return references;
}

function copySchemaDependencies(
  target: OpenApiObject,
  roots: string[],
  version: EmulationVersion = "1.37",
): void {
  const available = coreSchemas(version);
  const pending = [...roots];
  const copied = new Set<string>();
  while (pending.length > 0) {
    const name = pending.pop();
    if (name === undefined || copied.has(name)) continue;
    copied.add(name);
    const schema = record(target[name]) ?? record(available[name]);
    if (record(target[name]) === undefined && schema !== undefined) target[name] = structuredClone(schema);
    if (schema !== undefined) pending.push(...referencedSchemas(schema));
  }
}

function schemaReference(name: string): OpenApiObject {
  return { $ref: "#/components/schemas/" + name };
}

function operationId(verb: string, resource: ResourceDefinition): string {
  const group = (resource.group === "" ? "Core" : resource.group).replace(/[^A-Za-z0-9]+/g, " ").split(" ").filter(Boolean)
    .map((part) => part[0]?.toUpperCase() + part.slice(1)).join("");
  const version = resource.version[0]?.toUpperCase() + resource.version.slice(1);
  return verb + group + version + (resource.namespaced ? "Namespaced" : "") + resource.kind;
}

function resourcePath(resource: ResourceDefinition): { collection: string; item: string } {
  const prefix = "/apis/" + resource.group + "/" + resource.version + "/";
  const collection = prefix + (resource.namespaced ? "namespaces/{namespace}/" : "") + resource.plural;
  return { collection, item: collection + "/{name}" };
}

function jsonResponse(description: string, schema?: OpenApiObject): OpenApiObject {
  return {
    description,
    ...(schema === undefined ? {} : { content: { "application/json": { schema } } }),
  };
}

function requestBody(schema: OpenApiObject): OpenApiObject {
  return { required: true, content: { "application/json": { schema } } };
}

function patchRequestBody(objectRef: OpenApiObject, apply = true): OpenApiObject {
  return {
    required: true,
    content: {
      "application/merge-patch+json": { schema: { type: "object" } },
      "application/json-patch+json": { schema: { type: "array", items: { type: "object" } } },
      ...(apply ? { "application/apply-patch+yaml": { schema: objectRef } } : {}),
    },
  };
}

function patchParameters(resource: ResourceDefinition): OpenApiObject[] {
  return [
    ...pathParameters(resource, true),
    { name: "fieldManager", in: "query", schema: { type: "string" } },
    { name: "force", in: "query", schema: { type: "boolean" } },
    { name: "dryRun", in: "query", schema: { type: "string" } },
    { name: "fieldValidation", in: "query", schema: { type: "string", enum: ["Ignore", "Warn", "Strict"] } },
  ];
}

function pathParameters(resource: ResourceDefinition, includeName = false): OpenApiObject[] {
  return [
    ...(resource.namespaced
      ? [{ name: "namespace", in: "path", required: true, schema: { type: "string" } }]
      : []),
    ...(includeName ? [{ name: "name", in: "path", required: true, schema: { type: "string" } }] : []),
  ];
}

function listParameters(resource: ResourceDefinition): OpenApiObject[] {
  return [
    ...pathParameters(resource),
    { name: "labelSelector", in: "query", schema: { type: "string" } },
    { name: "fieldSelector", in: "query", schema: { type: "string" } },
    { name: "watch", in: "query", schema: { type: "boolean" } },
    { name: "resourceVersion", in: "query", schema: { type: "string" } },
    { name: "resourceVersionMatch", in: "query", schema: { type: "string", enum: ["Exact", "NotOlderThan"] } },
    { name: "timeoutSeconds", in: "query", schema: { type: "integer", format: "int64" } },
    { name: "limit", in: "query", schema: { type: "integer", format: "int64" } },
    { name: "continue", in: "query", schema: { type: "string" } },
  ];
}

function operation(
  resource: ResourceDefinition,
  verb: string,
  responses: OpenApiObject,
  parameters: OpenApiObject[] = [],
  body?: OpenApiObject,
): OpenApiObject {
  return {
    tags: [resource.plural],
    operationId: operationId(verb, resource),
    "x-kubernetes-group-version-kind": { group: resource.group, version: resource.version, kind: resource.kind },
    security: [{ BearerToken: [] }],
    ...(parameters.length === 0 ? {} : { parameters }),
    ...(body === undefined ? {} : { requestBody: body }),
    responses,
  };
}

function addCustomResourceOperations(
  paths: OpenApiObject,
  resource: ResourceDefinition,
  objectRef: OpenApiObject,
  listRef: OpenApiObject,
  statusRef: OpenApiObject,
  scaleRef: OpenApiObject,
): void {
  const { collection, item } = resourcePath(resource);
  const collectionOperations = record(paths[collection]) ?? {};
  const itemOperations = record(paths[item]) ?? {};
  const objectResponse = { "200": jsonResponse("OK", objectRef) };
  const createdResponse = { "201": jsonResponse("Created", objectRef) };
  const listResponse = { "200": jsonResponse("OK", listRef) };
  const statusResponse = { "200": jsonResponse("OK", statusRef) };

  if (resource.verbs.includes("list")) {
    collectionOperations.get = operation(resource, "list", listResponse, listParameters(resource));
    if (resource.namespaced) {
      const allNamespacesPath = "/apis/" + resource.group + "/" + resource.version + "/" + resource.plural;
      const allNamespacesOperations = record(paths[allNamespacesPath]) ?? {};
      const allNamespacesListOperation = operation(
        resource,
        "list",
        listResponse,
        listParameters(resource).filter((parameter) => parameter.in !== "path"),
      );
      allNamespacesListOperation.operationId = operationId("listAllNamespaces", resource);
      allNamespacesOperations.get = allNamespacesListOperation;
      paths[allNamespacesPath] = allNamespacesOperations;
    }
  }
  if (resource.verbs.includes("create")) {
    collectionOperations.post = operation(resource, "create", createdResponse, pathParameters(resource), requestBody(objectRef));
  }
  if (resource.verbs.includes("deletecollection")) {
    collectionOperations.delete = operation(resource, "deleteCollection", statusResponse, listParameters(resource));
  }
  if (resource.verbs.includes("get")) {
    itemOperations.get = operation(resource, "read", objectResponse, pathParameters(resource, true));
  }
  if (resource.verbs.includes("update")) {
    itemOperations.put = operation(resource, "replace", objectResponse, pathParameters(resource, true), requestBody(objectRef));
  }
  if (resource.verbs.includes("patch")) {
    itemOperations.patch = operation(resource, "patch", objectResponse, patchParameters(resource), patchRequestBody(objectRef));
  }
  if (resource.verbs.includes("delete")) {
    itemOperations.delete = operation(resource, "delete", { "200": jsonResponse("OK", statusRef) }, pathParameters(resource, true));
  }
  paths[collection] = collectionOperations;
  paths[item] = itemOperations;

  if (resource.subresources?.includes("status")) {
    const statusPath = item + "/status";
    const statusOperations = record(paths[statusPath]) ?? {};
    statusOperations.get = operation(resource, "readStatus", objectResponse, pathParameters(resource, true));
    statusOperations.put = operation(resource, "replaceStatus", objectResponse, pathParameters(resource, true), requestBody(objectRef));
    statusOperations.patch = operation(resource, "patchStatus", objectResponse, patchParameters(resource), patchRequestBody(objectRef));
    paths[statusPath] = statusOperations;
  }

  if (resource.subresources?.includes("resize")) {
    const resizePath = item + "/resize";
    const resizeOperations = record(paths[resizePath]) ?? {};
    resizeOperations.get = operation(resource, "readResize", objectResponse, pathParameters(resource, true));
    resizeOperations.put = operation(resource, "replaceResize", objectResponse, pathParameters(resource, true), requestBody(objectRef));
    resizeOperations.patch = operation(resource, "patchResize", objectResponse, patchParameters(resource), patchRequestBody(objectRef));
    paths[resizePath] = resizeOperations;
  }

  if (resource.subresources?.includes("scale")) {
    const scalePath = item + "/scale";
    const scaleOperations = record(paths[scalePath]) ?? {};
    const scaleResponse = { "200": jsonResponse("OK", scaleRef) };
    scaleOperations.get = operation(resource, "readScale", scaleResponse, pathParameters(resource, true));
    scaleOperations.put = operation(resource, "replaceScale", scaleResponse, pathParameters(resource, true), requestBody(scaleRef));
    scaleOperations.patch = operation(resource, "patchScale", scaleResponse, patchParameters(resource), patchRequestBody(scaleRef, false));
    paths[scalePath] = scaleOperations;
  }
}

function emptySpecification(): OpenApiObject {
  return {
    openapi: "3.0.0",
    info: { title: "Kubernetes", version: "unversioned" },
    paths: {},
    components: {
      schemas: {},
      securitySchemes: {
        BearerToken: { description: "Bearer Token authentication", in: "header", name: "authorization", type: "apiKey" },
      },
    },
  };
}

function buildApiGroupSpecification(group: string): OpenApiObject {
  const specification = emptySpecification();
  const components = record(specification.components) ?? {};
  const schemas = record(components.schemas) ?? {};
  const paths = record(specification.paths) ?? {};
  const groupSchema = "io.k8s.apimachinery.pkg.apis.meta.v1.APIGroup";
  copySchemaDependencies(schemas, [groupSchema]);
  components.schemas = schemas;
  specification.components = components;
  paths["/apis/" + group + "/"] = {
    get: {
      tags: ["APIGroup"],
      operationId: "getAPIGroup" + group.replace(/[^A-Za-z0-9]+/g, ""),
      security: [{ BearerToken: [] }],
      responses: { "200": jsonResponse("OK", schemaReference(groupSchema)) },
    },
  };
  specification.paths = paths;
  return specification;
}

function buildOpenApiV3DiscoveryDocument(path: string): OpenApiObject | undefined {
  const segments = path.split("/");
  if (segments.length === 2 && segments[0] === "apis" && segments[1] !== "") {
    const staticGroupDocument = loadStaticSpecification(path);
    if (staticGroupDocument !== undefined) return structuredClone(staticGroupDocument);
    return buildApiGroupSpecification(segments[1] ?? "");
  }
  if (!staticDiscoveryPaths.has(path)) return undefined;
  const staticDocument = loadStaticSpecification(path);
  return staticDocument === undefined ? undefined : structuredClone(staticDocument);
}

export function buildOpenApiV3Document(
  group: string,
  version: string,
  customResources: ResourceDefinition[],
  schemaVersion: EmulationVersion = "1.37",
): OpenApiObject | undefined {
  const builtIn = loadStaticSpecification(staticSpecificationPath(group, version), schemaVersion);
  if (customResources.length === 0) return builtIn === undefined ? undefined : structuredClone(builtIn);

  const specification = structuredClone(builtIn ?? emptySpecification());
  const components = record(specification.components) ?? {};
  const schemas = record(components.schemas) ?? {};
  const paths = record(specification.paths) ?? {};
  components.schemas = schemas;
  specification.components = components;
  specification.paths = paths;

  const schemaNames: string[] = [];
  for (const resource of customResources) {
    const schemaName = resource.schemaName;
    if (schemaName === undefined || resource.openApiSchema === undefined) continue;
    const objectSchema = record(rewriteReferences(structuredClone(resource.openApiSchema)));
    if (objectSchema === undefined) continue;
    const properties = record(objectSchema.properties);
    const metadata = record(properties?.metadata);
    if (properties !== undefined && typeof metadata?.$ref === "string") {
      const { $ref, ...description } = metadata;
      properties.metadata = { ...description, allOf: [{ $ref }], default: {} };
    }
    objectSchema["x-kubernetes-group-version-kind"] = [{ group: resource.group, version: resource.version, kind: resource.kind }];
    schemas[schemaName] = objectSchema;
    const listSchemaName = schemaName + "List";
    schemas[listSchemaName] = {
      description: resource.kind + "List is a resource containing a list of " + resource.kind + " objects.",
      properties: {
        apiVersion: { type: "string" },
        items: { items: schemaReference(schemaName), type: "array" },
        kind: { type: "string" },
        metadata: { allOf: [schemaReference("io.k8s.apimachinery.pkg.apis.meta.v1.ListMeta")], default: {} },
      },
      required: ["items"],
      type: "object",
      "x-kubernetes-group-version-kind": [{ group: resource.group, version: resource.version, kind: resource.listKind ?? resource.kind + "List" }],
    };
    schemaNames.push(...referencedSchemas(objectSchema), "io.k8s.apimachinery.pkg.apis.meta.v1.ListMeta");
    const statusSchema = "io.k8s.apimachinery.pkg.apis.meta.v1.Status";
    schemaNames.push(statusSchema);
    const scaleSchema = "io.k8s.api.autoscaling.v1.Scale";
    if (resource.subresources?.includes("scale")) schemaNames.push(scaleSchema);
    addCustomResourceOperations(
      paths,
      resource,
      schemaReference(schemaName),
      schemaReference(listSchemaName),
      schemaReference(statusSchema),
      schemaReference(scaleSchema),
    );
  }
  copySchemaDependencies(schemas, schemaNames, schemaVersion);
  return specification;
}

function payload(body: string): OpenApiV3Payload {
  return { body, hash: createHash("sha512").update(body).digest("hex").toUpperCase() };
}

export function createOpenApiV3Payload(value: unknown): OpenApiV3Payload {
  return payload(JSON.stringify(value));
}

function groupVersionFromPath(path: string): { group: string; version: string } | undefined {
  const segments = path.split("/");
  if (segments.length === 2 && segments[0] === "api" && segments[1] !== "") {
    return { group: "", version: segments[1] ?? "" };
  }
  if (segments.length === 3 && segments[0] === "apis" && segments[1] !== "" && segments[2] !== "") {
    return { group: segments[1] ?? "", version: segments[2] ?? "" };
  }
  return undefined;
}

export class OpenApiV3Service {
  private registryRevision = -1;
  private readonly documentCache = new LruCache<OpenApiV3Payload>(documentCacheLimit);
  private readonly documentHashes = new Map<string, string>();
  private discoveryCache: { pathsKey: string; payload: OpenApiV3Payload } | undefined;

  constructor(private readonly registry: ResourceRegistry) {}

  private refresh(): void {
    if (this.registryRevision === this.registry.openApiV3Revision) return;
    this.registryRevision = this.registry.openApiV3Revision;
    this.documentCache.clear();
    this.documentHashes.clear();
    this.discoveryCache = undefined;
  }

  document(path: string): OpenApiV3Payload | undefined {
    this.refresh();
    const cached = this.documentCache.get(path);
    if (cached !== undefined) return cached;
    const result = this.createDocument(path);
    if (result !== undefined) {
      this.documentCache.set(path, result, result.body.length);
      this.documentHashes.set(path, result.hash);
    }
    return result;
  }

  // Discovery needs only hashes, so it can release each document after hashing it.
  private documentHash(path: string): string | undefined {
    const cached = this.documentHashes.get(path);
    if (cached !== undefined) return cached;
    const result = this.createDocument(path);
    if (result !== undefined) this.documentHashes.set(path, result.hash);
    return result?.hash;
  }

  private createDocument(path: string): OpenApiV3Payload | undefined {
    const groupVersion = groupVersionFromPath(path);
    const discoverySegments = path.split("/");
    if (
      groupVersion === undefined &&
      discoverySegments.length === 2 &&
      discoverySegments[0] === "apis" &&
      !this.registry.groupNames().includes(discoverySegments[1] ?? "")
    ) return undefined;
    const specification = groupVersion === undefined
      ? buildOpenApiV3DiscoveryDocument(path)
      : this.registry.openApiV3(groupVersion.group, groupVersion.version);
    if (specification === undefined) return undefined;
    return payload(JSON.stringify(specification));
  }

  discovery(
    extraPaths: string[] = [],
    remotePaths: Record<string, { serverRelativeURL: string }> = {},
  ): OpenApiV3Payload {
    this.refresh();
    const localPathsKey = [...new Set([
      ...this.registry.openApiV3BasePaths(),
      ...this.registry.openApiV3GroupVersions(),
      ...extraPaths,
    ])].sort().join("\n");
    const remotePathsKey = Object.entries(remotePaths)
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([path, entry]) => path + "\u0000" + entry.serverRelativeURL)
      .join("\n");
    const pathsKey = localPathsKey + "\u0000" + remotePathsKey;
    if (this.discoveryCache?.pathsKey === pathsKey) return this.discoveryCache.payload;
    const paths: Record<string, { serverRelativeURL: string }> = {};
    for (const path of localPathsKey.split("\n").filter(Boolean)) {
      const hash = this.documentHash(path);
      if (hash === undefined) continue;
      paths[path] = { serverRelativeURL: "/openapi/v3/" + path + "?hash=" + hash };
    }
    for (const [path, entry] of Object.entries(remotePaths)) {
      if (paths[path] === undefined) paths[path] = entry;
    }
    const result = payload(JSON.stringify({ paths }));
    this.discoveryCache = { pathsKey, payload: result };
    return result;
  }
}
