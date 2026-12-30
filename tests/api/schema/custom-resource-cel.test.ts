import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import type { ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { parseCustomResourceCondition } from "../../../src/server/admission-cel.js";
import { validateCustomResourceCEL, validateCustomResourceCELSchema } from "../../../src/server/custom-resource-cel.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

function definition(): Record<string, unknown> {
  return {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "ranges.example.com" },
    spec: {
      group: "example.com", scope: "Namespaced", names: { plural: "ranges", singular: "range", kind: "Range" },
      versions: [{ name: "v1", served: true, storage: true, subresources: { status: {} }, schema: { openAPIV3Schema: {
        type: "object", properties: {
          spec: { type: "object", required: ["min", "max", "entries"], properties: {
            min: { type: "integer", "x-kubernetes-validations": [{ rule: "!oldSelf.hasValue() || self >= oldSelf.value()", optionalOldSelf: true }] },
            max: { type: "integer" },
            entries: { type: "array", "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": ["name"],
              items: { type: "object", required: ["name", "value"], properties: {
                name: { type: "string" }, value: { type: "integer", "x-kubernetes-validations": [{ rule: "self >= oldSelf", message: "value must increase" }] },
              } } },
          }, "x-kubernetes-validations": [{ rule: "self.min <= self.max", fieldPath: ".min", messageExpression: '"minimum " + string(self.min)' }] },
          status: { type: "object", properties: { ready: { type: "boolean" } } },
        },
      } } }],
    },
  };
}

function range(min: number, max: number, entries: Array<{ name: string; value: number }>): Record<string, unknown> {
  return { apiVersion: "example.com/v1", kind: "Range", metadata: { name: "sample", namespace: "default" }, spec: { min, max, entries } };
}

test("custom resource CEL cache evicts older compiled rules", () => {
  for (let index = 0; index <= 512; index++) {
    assert.equal(typeof parseCustomResourceCondition(`self >= ${index}`, "int", false), "function");
  }
});

test("custom resource CEL schema validation reports malformed rule fields", () => {
  const crd = definition() as { spec: { versions: Array<{ schema: { openAPIV3Schema: {
    properties: { spec: Record<string, unknown> };
  } } }> } };
  crd.spec.versions[0]!.schema.openAPIV3Schema.properties.spec["x-kubernetes-validations"] = [
    null,
    { rule: 2 },
    { rule: "self.min > 0", message: "" },
    { rule: "self.min > 0\n" },
    { rule: "self.min > 0", reason: "Unsupported" },
    { rule: "self.min > 0", fieldPath: ".missing" },
    { rule: "self.min > 0", optionalOldSelf: "true" },
    { rule: "self.min", messageExpression: "1" },
    { rule: "self.min >", messageExpression: 12 },
  ];
  assert.throws(() => validateCustomResourceCELSchema(crd as unknown as KubernetesObject), (error) => {
    if (!(error instanceof ApiError)) return false;
    const fields = error.details.causes?.map((cause) => cause.field) ?? [];
    return fields.includes("spec.versions[0].schema.openAPIV3Schema.properties.spec.x-kubernetes-validations[0]") &&
      fields.includes("spec.versions[0].schema.openAPIV3Schema.properties.spec.x-kubernetes-validations[2].message") &&
      fields.includes("spec.versions[0].schema.openAPIV3Schema.properties.spec.x-kubernetes-validations[5].fieldPath") &&
      fields.includes("spec.versions[0].schema.openAPIV3Schema.properties.spec.x-kubernetes-validations[7].messageExpression");
  });
});

test("custom resource CEL evaluates root metadata and additional-property rules", () => {
  const schema = { type: "object", properties: {
    spec: { type: "object", properties: { labels: { type: "object", additionalProperties: { type: "string",
      "x-kubernetes-validations": [{ rule: 'self != ""' }] } } } },
  }, allOf: [{ type: "object", "x-kubernetes-validations": [{ rule: 'self.metadata.name != ""' }] }] };
  const resource = { kind: "Widget", customResourceDefinition: "widgets.example.com", openApiSchema: schema } as unknown as ResourceDefinition;
  const value: KubernetesObject = { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "sample" },
    spec: { labels: { color: "blue" } } };
  assert.doesNotThrow(() => validateCustomResourceCEL(resource, value));
  assert.throws(() => validateCustomResourceCEL(resource, { ...value, spec: { labels: { empty: "" } } }), (error) =>
    error instanceof ApiError && error.details.causes?.some((cause) => cause.field === 'spec.labels["empty"]') === true);
});

test("custom resource CEL validates schemas, writes, transitions and status", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const address = (server as unknown as { server: { address(): { port: number } | string | null } }).server.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = `http://127.0.0.1:${address.port}`;
  const send = async (method: string, path: string, body: unknown): Promise<{ status: number; body: Record<string, unknown> }> => {
    const response = await fetch(base + path, { method, headers: { authorization: "Bearer admin-token", "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  const ranges = "/apis/example.com/v1/namespaces/default/ranges";
  try {
    const created = await send("POST", crds, definition());
    assert.equal(created.status, 201, JSON.stringify(created.body));
    const missingName = await send("POST", ranges, { ...range(1, 2, []), spec: { min: 1, max: 2, entries: [{ value: 1 }] } });
    assert.equal(missingName.status, 422);
    assert.match(String(missingName.body.message), /spec\.entries\[0\]\.name: Required value/);
    const rejected = await send("POST", ranges, range(5, 2, []));
    assert.equal(rejected.status, 422, JSON.stringify(rejected.body));
    assert.match(JSON.stringify(rejected.body), /spec\.min/);
    assert.match(JSON.stringify(rejected.body), /minimum 5/);
    const initial = await send("POST", ranges, range(1, 10, [{ name: "a", value: 3 }, { name: "b", value: 5 }]));
    assert.equal(initial.status, 201, JSON.stringify(initial.body));
    const update = (value: Record<string, unknown>): Record<string, unknown> => ({ ...value, metadata: initial.body.metadata });
    const decreased = await send("PUT", ranges + "/sample", update(range(0, 10, [{ name: "a", value: 3 }])));
    assert.equal(decreased.status, 422, JSON.stringify(decreased.body));
    const reordered = await send("PUT", ranges + "/sample", update(range(2, 10, [{ name: "b", value: 4 }, { name: "a", value: 3 }])));
    assert.equal(reordered.status, 422, JSON.stringify(reordered.body));
    assert.match(JSON.stringify(reordered.body), /entries\[0\]\.value/);
    const valid = await send("PUT", ranges + "/sample", update(range(2, 10, [{ name: "b", value: 6 }, { name: "a", value: 3 }, { name: "c", value: 0 }])));
    assert.equal(valid.status, 200, JSON.stringify(valid.body));
    const status = await send("PUT", ranges + "/sample/status", { ...valid.body, status: { ready: true } });
    assert.equal(status.status, 200, JSON.stringify(status.body));
    const statusMetadata = await send("PATCH", ranges + "/sample/status", {
      metadata: { annotations: { ignored: "true" } }, status: { ready: false },
    });
    assert.equal(statusMetadata.status, 200, JSON.stringify(statusMetadata.body));
    assert.equal((statusMetadata.body.metadata as { annotations?: Record<string, string> }).annotations?.ignored, undefined);
    const updated = definition() as { spec: { versions: Array<{ schema: { openAPIV3Schema: { properties: { spec: { "x-kubernetes-validations": unknown[] } } } } }> } };
    updated.spec.versions[0]!.schema.openAPIV3Schema.properties.spec["x-kubernetes-validations"].push({ rule: "self.min >= 8" });
    const tightened = await send("PATCH", crds + "/ranges.example.com", { spec: updated.spec });
    assert.equal(tightened.status, 200, JSON.stringify(tightened.body));
    const unchanged = await send("PATCH", ranges + "/sample", { metadata: { labels: { updated: "yes" } } });
    assert.equal(unchanged.status, 200, JSON.stringify(unchanged.body));
    const changed = await send("PATCH", ranges + "/sample", { spec: { max: 11 } });
    assert.equal(changed.status, 422, JSON.stringify(changed.body));
  } finally { await server.close(); }
});

test("custom resource CEL schemas reject invalid expressions and uncorrelatable transitions", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const address = (server as unknown as { server: { address(): { port: number } | string | null } }).server.address();
  assert.ok(address !== null && typeof address !== "string");
  try {
    const invalid = definition() as { spec: { versions: Array<{ schema: { openAPIV3Schema: { properties: { spec: { properties: { entries: Record<string, unknown> } } } } } }> } };
    const entries = invalid.spec.versions[0]!.schema.openAPIV3Schema.properties.spec.properties.entries;
    entries["x-kubernetes-list-type"] = "atomic";
    delete entries["x-kubernetes-list-map-keys"];
    const response = await fetch(`http://127.0.0.1:${address.port}/apis/apiextensions.k8s.io/v1/customresourcedefinitions`, {
      method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" }, body: JSON.stringify(invalid),
    });
    const body = await response.text();
    assert.equal(response.status, 422, body);
    assert.match(body, /uncorrelatable/);
    const typed = definition() as { spec: { versions: Array<{ schema: { openAPIV3Schema: { properties: { spec: { "x-kubernetes-validations": Array<{ rule: string }> } } } } }> } };
    typed.spec.versions[0]!.schema.openAPIV3Schema.properties.spec["x-kubernetes-validations"][0]!.rule = "self.missing > 0";
    const invalidField = await fetch(`http://127.0.0.1:${address.port}/apis/apiextensions.k8s.io/v1/customresourcedefinitions`, {
      method: "POST", headers: { authorization: "Bearer admin-token", "content-type": "application/json" }, body: JSON.stringify(typed),
    });
    assert.equal(invalidField.status, 422, await invalidField.text());
  } finally { await server.close(); }
});
