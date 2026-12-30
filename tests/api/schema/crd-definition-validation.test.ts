import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry, validateCustomResourceStoredVersions } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";

function definition(): KubernetesObject {
  return {
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
    spec: {
      group: "example.com", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: {
        type: "object", properties: {
          spec: { type: "object", properties: { replicas: { type: "integer" }, region: { type: "string" } } },
          status: { type: "object", properties: { replicas: { type: "integer" }, selector: { type: "string" } } },
        },
      } } }],
    },
  };
}

function fields(value: KubernetesObject, registry = new ResourceRegistry()): string[] {
  try { registry.validateCustomResourceDefinition(value); } catch (error) {
    assert.ok(error instanceof ApiError);
    assert.equal(error.code, 422);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("expected an invalid definition");
}

test("CRDs register scale, selectable fields, columns and conversion configuration", () => {
  const registry = new ResourceRegistry();
  const value = definition();
  const version = (value.spec!.versions as Array<Record<string, unknown>>)[0]!;
  version.subresources = { status: {}, scale: {
    specReplicasPath: ".spec.replicas", statusReplicasPath: ".status.replicas", labelSelectorPath: ".status.selector",
  } };
  version.selectableFields = [{ jsonPath: ".spec.region" }];
  version.additionalPrinterColumns = [{ name: "Region", type: "string", jsonPath: ".spec.region" }];
  version.deprecated = true;
  version.deprecationWarning = "Use v2";
  value.spec!.conversion = { strategy: "Webhook", webhook: { conversionReviewVersions: ["v1"],
    clientConfig: { service: { name: "converter", namespace: "system", path: "/convert", port: 8443 }, caBundle: "Y2E=" } } };
  const [resource] = registry.registerCustomResourceDefinition(value);
  assert.ok(resource);
  assert.deepEqual(resource.customScale, {
    specReplicasPath: ".spec.replicas", statusReplicasPath: ".status.replicas", labelSelectorPath: ".status.selector",
  });
  assert.deepEqual(resource.customSelectableFields, ["spec.region"]);
  assert.equal(resource.deprecationWarning, "Use v2");
  assert.equal(resource.conversion?.webhook?.clientConfig.service?.port, 8443);
  assert.ok(registry.getByPlural("widgets", "example.com", "v1"));
  assert.equal(registry.removeCustomResourceDefinition("widgets.example.com").length, 1);
  assert.equal(registry.getByPlural("widgets", "example.com", "v1"), undefined);

  value.spec!.conversion = { strategy: "Webhook", webhook: { conversionReviewVersions: ["v1beta1"],
    clientConfig: { url: "https://example.test/convert" } } };
  assert.equal(registry.registerCustomResourceDefinition(value)[0]?.conversion?.webhook?.clientConfig.url, "https://example.test/convert");
});

test("CRD validation reports invalid names, versions and schema fields together", () => {
  const value = definition();
  value.metadata.name = "wrong.example.com";
  value.spec!.scope = "Global";
  value.spec!.preserveUnknownFields = true;
  value.spec!.names = { plural: "widgets", kind: "Widget", shortNames: ["BAD", 1], categories: [1] };
  value.spec!.versions = [
    { name: "v1", served: true, storage: true, deprecationWarning: "unused", schema: { openAPIV3Schema: {
      type: "object", $ref: "#/definitions/Test", properties: { bad: { type: "unknown" }, list: { type: "array", items: 1 } },
      additionalProperties: 3, oneOf: [1], required: [1],
    } }, subresources: { scale: { specReplicasPath: ".spec.items[0]", statusReplicasPath: ".spec.replicas" } },
    selectableFields: [{ jsonPath: ".metadata.name" }], additionalPrinterColumns: [{ name: "", type: "object", jsonPath: "spec" }] },
    { name: "v1", served: true, storage: true },
  ];
  const reported = fields(value);
  for (const field of ["metadata.name", "spec.scope", "spec.preserveUnknownFields", "spec.names.shortNames", "spec.names.categories",
    "spec.versions[0].deprecationWarning", "spec.versions[0].schema.openAPIV3Schema.$ref",
    "spec.versions[0].schema.openAPIV3Schema.properties.bad.type", "spec.versions[0].schema.openAPIV3Schema.properties.list.items",
    "spec.versions[0].schema.openAPIV3Schema.additionalProperties", "spec.versions[0].schema.openAPIV3Schema.oneOf[0]",
    "spec.versions[0].schema.openAPIV3Schema.required", "spec.versions[0].subresources.scale.specReplicasPath",
    "spec.versions[0].subresources.scale.statusReplicasPath", "spec.versions[0].selectableFields[0].jsonPath",
    "spec.versions[0].additionalPrinterColumns[0].name", "spec.versions[0].additionalPrinterColumns[0].type",
    "spec.versions[0].additionalPrinterColumns[0].jsonPath", "spec.versions[1].name", "spec.versions"])
    assert.ok(reported.includes(field), field);
});

test("CRD conversion validates webhook addresses and review versions", () => {
  const value = definition();
  value.spec!.conversion = { strategy: "Webhook", webhook: { conversionReviewVersions: ["v2"],
    clientConfig: { service: { name: "INVALID", namespace: "INVALID", port: 0, path: "convert" },
      url: "http://example.test/convert" } } };
  const reported = fields(value);
  for (const field of ["spec.conversion.webhook.clientConfig", "spec.conversion.webhook.clientConfig.url",
    "spec.conversion.webhook.clientConfig.service.name", "spec.conversion.webhook.clientConfig.service.namespace",
    "spec.conversion.webhook.clientConfig.service.port", "spec.conversion.webhook.clientConfig.service.path",
    "spec.conversion.webhook.conversionReviewVersions"]) assert.ok(reported.includes(field), field);
  value.spec!.conversion = { strategy: "Webhook", webhook: { conversionReviewVersions: ["v1"], clientConfig: { url: "not a URL" } } };
  assert.ok(fields(value).includes("spec.conversion.webhook.clientConfig.url"));
  value.spec!.conversion = { strategy: "None", webhook: {} };
  assert.ok(fields(value).includes("spec.conversion.webhook"));
  value.spec!.conversion = { strategy: "Other" };
  assert.ok(fields(value).includes("spec.conversion.strategy"));
});

test("registered CRDs retain identity and validate stored versions", () => {
  const registry = new ResourceRegistry();
  const value = definition();
  registry.registerCustomResourceDefinition(value);
  const changed = structuredClone(value);
  changed.spec!.scope = "Cluster";
  assert.ok(fields(changed, registry).includes("spec"));
  value.status = { storedVersions: ["v1"] };
  validateCustomResourceStoredVersions(value);
  value.status = { storedVersions: ["v2"] };
  assert.throws(() => validateCustomResourceStoredVersions(value), /status.storedVersions/);
  value.status = { storedVersions: [] };
  assert.throws(() => registry.validateCustomResourceDefinition(value), /status.storedVersions/);
});

test("CRD validation covers optional schema, scale, version and conversion branches", () => {
  const version = (value: KubernetesObject) => (value.spec!.versions as Array<Record<string, unknown>>)[0]!;
  const invalidCases: Array<[string, (value: KubernetesObject) => void]> = [
    ["spec.versions[0].additionalPrinterColumns[0]", (value) => { version(value).additionalPrinterColumns = [null]; }],
    ["spec.versions[0].schema.openAPIV3Schema", (value) => { version(value).schema = {}; }],
    ["spec.versions[0].schema.openAPIV3Schema.type", (value) => { version(value).schema = { openAPIV3Schema: { type: "string" } }; }],
    ["spec.versions[0].subresources", (value) => { version(value).subresources = "invalid"; }],
    ["spec.versions[0].subresources.scale", (value) => { version(value).subresources = { scale: "invalid" }; }],
    ["spec.versions", (value) => { version(value).storage = false; }],
    ["spec.versions[0].name", (value) => { version(value).name = "1beta"; }],
    ["spec.conversion.webhook.clientConfig", (value) => {
      value.spec!.conversion = { strategy: "Webhook", webhook: { conversionReviewVersions: ["v1"], clientConfig: {
        url: "https://example.test/convert", service: { name: "converter", namespace: "system" },
      } } };
    }],
    ["spec.conversion.webhook.clientConfig.url", (value) => {
      value.spec!.conversion = { strategy: "Webhook", webhook: { conversionReviewVersions: ["v1"], clientConfig: {
        url: "https://user:secret@example.test/convert?mode=full#section",
      } } };
    }],
    ["spec.conversion.webhook.conversionReviewVersions", (value) => {
      value.spec!.conversion = { strategy: "Webhook", webhook: { conversionReviewVersions: "v1", clientConfig: {
        url: "https://example.test/convert",
      } } };
    }],
  ];
  for (const [field, mutate] of invalidCases) {
    const value = definition();
    mutate(value);
    assert.ok(fields(value).includes(field), field);
  }

  const optionalServiceFields = definition();
  optionalServiceFields.spec!.conversion = { strategy: "Webhook", webhook: { conversionReviewVersions: ["v1"],
    clientConfig: { service: { name: "converter", namespace: "system" } } } };
  assert.doesNotThrow(() => new ResourceRegistry().validateCustomResourceDefinition(optionalServiceFields));

  const explicitNames = definition();
  explicitNames.spec!.names = { plural: "widgets", singular: "widget", kind: "Widget", listKind: "WidgetList" };
  const [resource] = new ResourceRegistry().validateCustomResourceDefinition(explicitNames);
  assert.equal(resource?.singularName, "widget");
  assert.equal(resource?.listKind, "WidgetList");
});

test("CRD validation reports missing metadata, names and version fields", () => {
  const invalidCases: Array<[string, (value: KubernetesObject) => void]> = [
    ["metadata.name", (value) => { delete value.metadata.name; }],
    ["spec", (value) => { delete value.spec; }],
    ["spec.names.plural", (value) => { value.spec!.names = undefined; }],
    ["spec.names.kind", (value) => { value.spec!.names = { plural: "widgets", kind: "123" }; }],
    ["spec.names.singular", (value) => { value.spec!.names = { plural: "widgets", singular: "Upper", kind: "Widget" }; }],
    ["spec.group", (value) => { value.spec!.group = 17; }],
    ["spec.versions", (value) => { value.spec!.versions = "invalid"; }],
    ["spec.versions[0].name", (value) => { (value.spec!.versions as Array<Record<string, unknown>>)[0]!.name = 17; }],
    ["spec.versions", (value) => { value.spec!.versions = [...(value.spec!.versions as unknown[]), null]; }],
    ["spec.conversion.webhook.clientConfig", (value) => { value.spec!.conversion = { strategy: "Webhook" }; }],
    ["spec.names.shortNames", (value) => { value.spec!.names = { plural: "widgets", kind: "Widget", shortNames: ["BAD"] }; }],
    ["spec.versions[0].additionalPrinterColumns[0].format", (value) => {
      (value.spec!.versions as Array<Record<string, unknown>>)[0]!.additionalPrinterColumns = [
        { name: "Count", type: "integer", format: "currency", jsonPath: ".spec.replicas" },
      ];
    }],
  ];
  for (const [field, mutate] of invalidCases) {
    const value = definition();
    mutate(value);
    assert.ok(fields(value).includes(field), field);
  }

  const categories = definition();
  categories.spec!.names = { plural: "widgets", kind: "Widget", categories: ["resources"] };
  assert.deepEqual(new ResourceRegistry().validateCustomResourceDefinition(categories)[0]?.categories, ["resources"]);

  const optionalScale = definition();
  const scaleVersion = (optionalScale.spec!.versions as Array<Record<string, unknown>>)[0]!;
  scaleVersion.subresources = { scale: { specReplicasPath: ".spec.replicas", statusReplicasPath: ".status.replicas" } };
  scaleVersion.additionalPrinterColumns = [{ name: "Replicas", type: "integer", format: "int32", jsonPath: ".spec.replicas" }];
  const [scaleResource] = new ResourceRegistry().validateCustomResourceDefinition(optionalScale);
  assert.equal(scaleResource?.customScale?.labelSelectorPath, undefined);

  const optionalSchemaProperties = definition();
  const schemaVersion = (optionalSchemaProperties.spec!.versions as Array<Record<string, unknown>>)[0]!;
  schemaVersion.schema = { openAPIV3Schema: { type: "object" } };
  assert.ok(new ResourceRegistry().validateCustomResourceDefinition(optionalSchemaProperties)[0]?.openApiSchema);

  const additionalVersions = definition();
  const firstVersion = (additionalVersions.spec!.versions as Array<Record<string, unknown>>)[0]!;
  additionalVersions.spec!.versions = [
    firstVersion,
    { ...structuredClone(firstVersion), name: "v2", served: false, storage: false, deprecated: true },
  ];
  const versionResources = new ResourceRegistry().validateCustomResourceDefinition(additionalVersions);
  assert.equal(versionResources[1]?.served, false);
  assert.equal(versionResources[1]?.deprecationWarning, "example.com/v2 Widget is deprecated");
});
