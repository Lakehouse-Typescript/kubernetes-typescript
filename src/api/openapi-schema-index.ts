import { closeSync, openSync, readFileSync, readSync, statSync } from "node:fs";
import type { EmulationVersion } from "../config/effective-version.js";

interface SchemaIndex {
  sourceBytes: number;
  definitions: Record<string, [number, number]>;
}

interface IndexedSchemas {
  index: SchemaIndex;
  source: URL;
  cache: SchemaCache;
  definitions?: Record<string, unknown>;
}

interface SchemaCache {
  entries: Map<() => void, number>;
  size: number;
}

interface V3Directory {
  locations: Record<string, [number, number]>;
  source: URL;
  cache: SchemaCache;
}

const indexes = new Map<string, IndexedSchemas>();
const v3Directories = new Map<EmulationVersion, V3Directory>();
const cacheByteLimit = 2 * 1024 * 1024;
const cacheEntryLimit = 256;

function readJsonSlice<T>(source: URL, offset: number, length: number): T {
  const buffer = Buffer.allocUnsafe(length);
  const descriptor = openSync(source, "r");
  try {
    let bytes = 0;
    while (bytes < length) {
      const read = readSync(descriptor, buffer, bytes, length - bytes, offset + bytes);
      if (read === 0) throw new Error("Incomplete OpenAPI schema index or source");
      bytes += read;
    }
  } finally { closeSync(descriptor); }
  return JSON.parse(buffer.toString("utf8")) as T;
}

function v3Directory(version: EmulationVersion): V3Directory {
  const cached = v3Directories.get(version);
  if (cached !== undefined) return cached;
  const locations = JSON.parse(readFileSync(new URL(`../../upstream/v${version}/openapi-v3-schema-index.json`, import.meta.url), "utf8")) as V3Directory["locations"];
  const directory = { locations, source: new URL(`../../upstream/v${version}/openapi-v3-schema-offsets.jsonl`, import.meta.url),
    cache: { entries: new Map<() => void, number>(), size: 0 } };
  v3Directories.set(version, directory);
  return directory;
}

function indexedSchemas(version: EmulationVersion, path?: string): IndexedSchemas | undefined {
  const key = version + "/" + (path === undefined ? "swagger" : "v3/" + path);
  const cached = indexes.get(key);
  if (cached !== undefined) return cached;
  let index: SchemaIndex, sourcePath: string, cache: SchemaCache;
  if (path === undefined) {
    index = JSON.parse(readFileSync(new URL(`../../upstream/v${version}/schema-offsets.json`, import.meta.url), "utf8")) as SchemaIndex;
    sourcePath = "swagger.json";
    cache = { entries: new Map(), size: 0 };
  } else {
    const directory = v3Directory(version);
    const location = Object.hasOwn(directory.locations, path) ? directory.locations[path] : undefined;
    if (location === undefined) return undefined;
    index = readJsonSlice<SchemaIndex>(directory.source, location[0], location[1]);
    sourcePath = "openapi-v3/" + path.replaceAll("/", "__") + "_openapi.json";
    cache = directory.cache;
  }
  const source = new URL(`../../upstream/v${version}/${sourcePath}`, import.meta.url);
  if (statSync(source).size !== index.sourceBytes) throw new Error("OpenAPI schema index needs regeneration");
  const result = { index, source, cache };
  indexes.set(key, result);
  return result;
}

export function openApiDefinitionName(reference: string): string {
  const name = reference.slice("#/definitions/".length);
  return name.includes("~") || name.includes("%")
    ? decodeURIComponent(name.replaceAll("~1", "/").replaceAll("~0", "~")) : name;
}

export function hasIndexedOpenApiDefinition(name: string, version: EmulationVersion): boolean {
  return Object.hasOwn(indexedSchemas(version)!.index.definitions, name);
}

export function indexedOpenApiDefinitions(version: EmulationVersion): Record<string, unknown> {
  return schemaDefinitions(indexedSchemas(version)!);
}

export function indexedOpenApiV3Schemas(version: EmulationVersion, path: string): Record<string, unknown> | undefined {
  const schemas = indexedSchemas(version, path);
  return schemas === undefined ? undefined : schemaDefinitions(schemas);
}

function schemaDefinitions(schemas: IndexedSchemas): Record<string, unknown> {
  if (schemas.definitions !== undefined) return schemas.definitions;
  const definitions = Object.create(null) as Record<string, unknown>;
  const cache = schemas.cache;

  // Loaded properties become ordinary values for fast validation. Eviction restores
  // the getter so schemas can be read again on demand after eviction.
  const install = (name: string): void => {
    Object.defineProperty(definitions, name, { enumerable: true, configurable: true, get() {
      const [offset, length] = schemas.index.definitions[name]!;
      const value = readJsonSlice<unknown>(schemas.source, offset, length);
      if (length > cacheByteLimit) return value;
      while (cache.size + length > cacheByteLimit || cache.entries.size >= cacheEntryLimit) {
        const oldest = cache.entries.keys().next().value as (() => void) | undefined;
        if (oldest === undefined) break;
        cache.size -= cache.entries.get(oldest)!;
        cache.entries.delete(oldest);
        oldest();
      }
      Object.defineProperty(definitions, name, { enumerable: true, configurable: true, writable: true, value });
      cache.entries.set(() => install(name), length);
      cache.size += length;
      return value;
    } });
  };
  for (const name of Object.keys(schemas.index.definitions)) install(name);
  schemas.definitions = definitions;
  return definitions;
}

export function clearIndexedOpenApiDefinitions(version: EmulationVersion): void {
  indexes.delete(version + "/swagger");
}
