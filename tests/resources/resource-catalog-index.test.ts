import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync, readdirSync } from "node:fs";
import test from "node:test";
import { indexedOpenApiDefinitions, indexedOpenApiV3Schemas } from "../../src/api/openapi-schema-index.js";
import { deriveUpstreamResourceCatalog, hasBuiltinOpenApiSchema, type ResourceDefinition } from "../../src/api/resources.js";

test("resource and schema indexes match the bundled specifications", () => {
  const upstream = new URL("../../upstream/", import.meta.url);
  const read = (path: string): unknown => JSON.parse(readFileSync(new URL(path, upstream), "utf8")) as unknown;
  assert.deepEqual(read("v1.37/resource-catalog.json"), JSON.parse(JSON.stringify(deriveUpstreamResourceCatalog())));
  const resource: ResourceDefinition = {
    apiVersion: "v1", group: "", version: "v1", plural: "pods", singularName: "pod", kind: "Pod", namespaced: true, verbs: [],
  };
  for (const version of ["1.36", "1.37"] as const) {
    const specification = read(`v${version}/swagger.json`) as { definitions: Record<string, unknown> };
    const names = Object.keys(specification.definitions).sort();
    const index = read(`v${version}/schema-offsets.json`) as { definitions: Record<string, [number, number]> };
    assert.deepEqual(Object.keys(index.definitions).sort(), names);
    const definitions = indexedOpenApiDefinitions(version);
    const firstName = names[0]!;
    const first = definitions[firstName];
    for (const schemaName of names) {
      assert.equal(hasBuiltinOpenApiSchema({ ...resource, schemaName }, version), true);
      assert.deepEqual(definitions[schemaName], specification.definitions[schemaName], schemaName);
    }
    assert.equal(hasBuiltinOpenApiSchema({ ...resource, schemaName: "missing" }, version), false);
    assert.deepEqual(definitions[firstName], first);
    assert.notEqual(definitions[firstName], first);
  }
});

test("OpenAPI v3 schema indexes match every bundled document", () => {
  for (const version of ["1.36", "1.37"] as const) {
    const directory = new URL(`../../upstream/v${version}/openapi-v3/`, import.meta.url);
    const core = indexedOpenApiV3Schemas(version, "api/v1");
    assert.ok(core);
    const firstName = Object.keys(core)[0]!, first = core[firstName];
    for (const filename of readdirSync(directory).filter((name) => name.endsWith("_openapi.json"))) {
      const document = JSON.parse(readFileSync(new URL(filename, directory), "utf8")) as {
        components?: { schemas?: Record<string, unknown> };
      };
      const path = filename.slice(0, -"_openapi.json".length).replaceAll("__", "/");
      const schemas = indexedOpenApiV3Schemas(version, path);
      const expected = document.components?.schemas;
      if (expected === undefined) { assert.equal(schemas, undefined, path); continue; }
      assert.ok(schemas, path);
      assert.deepEqual(Object.keys(schemas).sort(), Object.keys(expected).sort(), path);
      for (const name of Object.keys(expected)) assert.deepEqual(schemas[name], expected[name], version + " " + path + " " + name);
    }
    assert.notEqual(core[firstName], first);
  }
});

test("schema lookups and CRD documents load only referenced OpenAPI v3 schemas", () => {
  const moduleUrl = new URL("../../src/api/resources.js", import.meta.url).href;
  const openApiUrl = new URL("../../src/api/openapi-v3.js", import.meta.url).href;
  const script = `
    import fs from "node:fs";
    import { syncBuiltinESMExports } from "node:module";
    const read = fs.readFileSync, open = fs.openSync;
    let full = 0, parts = 0;
    const source = path => ["/openapi-v3/api__v1_openapi.json", "/openapi-v3/apis__apps__v1_openapi.json"]
      .some(suffix => String(path).endsWith(suffix));
    fs.readFileSync = function(path, ...args) { if (source(path)) full++; return read.call(this, path, ...args); };
    fs.openSync = function(path, ...args) { if (source(path)) parts++; return open.call(this, path, ...args); };
    syncBuiltinESMExports();
    const { ResourceRegistry } = await import(${JSON.stringify(moduleUrl)});
    const { openApiV3SchemaAtPath } = await import(${JSON.stringify(openApiUrl)});
    const registry = new ResourceRegistry(), pod = registry.getByPlural("pods");
    const schema = openApiV3SchemaAtPath(pod, ["spec", "containers", "@item", "resources"]);
    const firstParts = parts;
    openApiV3SchemaAtPath(pod, ["spec", "containers", "@item", "resources"]);
    const repeatedParts = parts;
    const deployment = registry.getByPlural("deployments", "apps", "v1");
    const appSchema = openApiV3SchemaAtPath(deployment, ["spec", "template", "spec", "containers", "@item", "resources"]);
    const appParts = parts;
    registry.registerCustomResourceDefinition({ apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: "widgets.example.com" }, spec: { group: "example.com", scope: "Namespaced",
        names: { plural: "widgets", kind: "Widget" }, versions: [{ name: "v1", served: true, storage: true,
          schema: { openAPIV3Schema: { type: "object" } } }] } });
    const document = registry.openApiV3("example.com", "v1");
    const beforeCore = full;
    registry.openApiV3("", "v1");
    console.log(JSON.stringify({ schema: !!schema, appSchema: !!appSchema, firstParts, repeatedParts, appParts, parts, beforeCore, full,
      metadata: !!document.components.schemas["io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta"] }));
  `;
  const result = JSON.parse(execFileSync(process.execPath, ["--import", "tsx", "--input-type=module", "-e", script], {
    encoding: "utf8",
  })) as { schema: boolean; appSchema: boolean; firstParts: number; repeatedParts: number; appParts: number; parts: number;
    beforeCore: number; full: number; metadata: boolean };
  assert.equal(result.schema, true);
  assert.equal(result.appSchema, true);
  assert.ok(result.firstParts > 0);
  assert.equal(result.repeatedParts, result.firstParts);
  assert.ok(result.appParts > result.repeatedParts);
  assert.ok(result.parts > result.appParts);
  assert.equal(result.beforeCore, 0);
  assert.equal(result.full, 1);
  assert.equal(result.metadata, true);
});

test("registry initialization and schema lookup defer the full specification", () => {
  const moduleUrl = new URL("../../src/api/resources.js", import.meta.url).href;
  const script = `
    import fs from "node:fs";
    import { syncBuiltinESMExports } from "node:module";
    const reads = [], opens = [];
    const original = fs.readFileSync, open = fs.openSync;
    fs.readFileSync = function (file, ...args) {
      const path = String(file);
      if (path.endsWith("/swagger.json")) reads.push(path);
      return original.call(this, file, ...args);
    };
    fs.openSync = function (file, ...args) {
      const path = String(file);
      if (path.endsWith("/swagger.json")) opens.push(path);
      return open.call(this, file, ...args);
    };
    syncBuiltinESMExports();
    const { ResourceRegistry, hasBuiltinOpenApiSchema, openApiSchemaAtPath } = await import(${JSON.stringify(moduleUrl)});
    const pod = new ResourceRegistry().getByPlural("pods");
    const initialized = reads.length;
    const present = hasBuiltinOpenApiSchema(pod, "1.36");
    const indexed = reads.length;
    const schema = openApiSchemaAtPath({ ...pod, schemaVersion: "1.36" }, ["spec"]);
    const firstOpens = opens.length;
    openApiSchemaAtPath({ ...pod, schemaVersion: "1.36" }, ["spec"]);
    const repeatedOpens = opens.length, fullReads = reads.length;
    new ResourceRegistry().openApiV2("1.36");
    openApiSchemaAtPath({ ...pod, schemaVersion: "1.36" }, ["spec"]);
    console.log(JSON.stringify({ initialized, indexed, present, schema: !!schema, firstOpens, repeatedOpens, fullReads, reads, opens }));
  `;
  const result = JSON.parse(execFileSync(process.execPath, ["--import", "tsx", "--input-type=module", "-e", script], { encoding: "utf8" })) as {
    initialized: number; indexed: number; present: boolean; schema: boolean; firstOpens: number;
    repeatedOpens: number; fullReads: number; reads: string[]; opens: string[];
  };
  assert.equal(result.initialized, 0);
  assert.equal(result.indexed, 0);
  assert.equal(result.present, true);
  assert.equal(result.schema, true);
  assert.ok(result.firstOpens > 0);
  assert.equal(result.repeatedOpens, result.firstOpens);
  assert.equal(result.fullReads, 0);
  assert.equal(result.opens.length, result.firstOpens);
  assert.equal(result.reads.length, 1);
  assert.match(result.reads[0] ?? "", /v1\.36\/swagger\.json$/);
});
