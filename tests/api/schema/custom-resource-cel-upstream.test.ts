import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import type { ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { validateCustomResourceCEL, validateCustomResourceCELSchema } from "../../../src/server/custom-resource-cel.js";

type Schema = Record<string, unknown>;

/** A case from upstream's own CEL tests for CustomResourceDefinitions. */
interface Case {
  name: string;
  schema: Schema;
  value?: unknown;
  old?: unknown;
  /** Whether the schema describes the whole resource instead of one of its fields. */
  root?: boolean;
  valid?: string[];
  invalid?: string[];
  failures?: number;
  compiles?: boolean;
}

const cases = JSON.parse(readFileSync(new URL("../../fixtures/custom-resource-cel-v1.37.json", import.meta.url), "utf8")) as Case[];

function causes(run: () => void): string[] {
  try {
    run();
    return [];
  } catch (error) {
    assert.ok(error instanceof ApiError, String(error));
    return (error.details?.causes ?? []).map((cause) => `${cause.field}: ${cause.message}`);
  }
}

function definitionCauses(schema: Schema): string[] {
  return causes(() => validateCustomResourceCELSchema({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "tests.example.com" },
    spec: { versions: [{ name: "v1", schema: { openAPIV3Schema: schema } }] },
  }));
}

function objectCauses(schema: Schema, value: unknown, old?: unknown): string[] {
  const resource = { kind: "Test", customResourceDefinition: "tests.example.com", openApiSchema: schema } as unknown as ResourceDefinition;
  const object = (fields: unknown): KubernetesObject => ({ metadata: { name: "test" }, ...(fields as object) }) as KubernetesObject;
  return causes(() => validateCustomResourceCEL(resource, object(value), old === undefined ? undefined : object(old)));
}

const nested = (schema: Schema): Schema => ({ type: "object", properties: { root: schema } });

test("custom resource rules have the results of upstream's own tests", () => {
  let checked = 0;
  for (const { name, schema, value, old, root, valid = [], invalid = [] } of cases) {
    const run = (rule: string): string[] => {
      const field = { ...schema, "x-kubernetes-validations": [{ rule }] };
      const whole = root === true ? field : nested(field), wrap = (part: unknown): unknown => root === true ? part : { root: part };
      checked += 1;
      return [...definitionCauses(whole), ...objectCauses(whole, wrap(value), old === undefined ? undefined : wrap(old))];
    };
    for (const rule of valid) assert.deepEqual(run(rule), [], `${name}: ${rule}`);
    for (const rule of invalid) assert.notDeepEqual(run(rule), [], `${name}: ${rule}`);
  }
  assert.ok(checked > 750, String(checked));
});

test("rules at every level of a schema run as in upstream's own tests", () => {
  const levels = cases.filter(({ failures }) => failures !== undefined);
  assert.ok(levels.length > 20);
  for (const { name, schema, value, old, failures } of levels) assert.equal(objectCauses(schema, value, old).length, failures, name);
});

test("definitions accept and reject the same rules as upstream's own tests", () => {
  const definitions = cases.filter(({ compiles }) => compiles !== undefined);
  assert.ok(definitions.length > 40);
  for (const { name, schema, compiles } of definitions) {
    const found = definitionCauses(nested(schema));
    assert.equal(found.length === 0, compiles, `${name}: ${JSON.stringify(schema["x-kubernetes-validations"])} ${found.join()}`);
  }
});
