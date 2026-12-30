import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import type { ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { validateAdmissionWebhookConfiguration } from "../../src/server/admission-webhook-validation.js";

const validatingResource = {
  group: "admissionregistration.k8s.io", plural: "validatingwebhookconfigurations", kind: "ValidatingWebhookConfiguration",
} as ResourceDefinition;
const mutatingResource = {
  ...validatingResource, plural: "mutatingwebhookconfigurations", kind: "MutatingWebhookConfiguration",
} as ResourceDefinition;

function configuration(webhooks: unknown, name = "example.com"): KubernetesObject {
  return { apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingWebhookConfiguration", metadata: { name }, webhooks };
}

function causes(resource: ResourceDefinition, object: KubernetesObject): string[] {
  try {
    validateAdmissionWebhookConfiguration(resource, object);
  } catch (error) {
    assert.ok(error instanceof ApiError);
    return (error.details.causes ?? []).map((cause) => cause.field ?? "");
  }
  assert.fail("expected webhook configuration validation to fail");
}

test("webhook configuration validation accepts supported URLs, Services, selectors, and rules", () => {
  assert.doesNotThrow(() => validateAdmissionWebhookConfiguration(validatingResource, configuration([
    {
      clientConfig: { url: "https://example.test/review" },
      admissionReviewVersions: ["v1"], failurePolicy: "Ignore", matchPolicy: "Exact", sideEffects: "None", timeoutSeconds: 30,
      matchConditions: [{ name: "enabled", expression: "true" }],
      namespaceSelector: { matchExpressions: [{ key: "team", operator: "In", values: ["blue"] }] },
      objectSelector: { matchExpressions: [{ key: "state", operator: "Exists", values: [] }] },
      rules: [{ apiGroups: ["*"], apiVersions: ["*"], operations: ["CREATE", "UPDATE", "DELETE", "CONNECT"], scope: "Namespaced" }],
    },
    {
      clientConfig: { service: { name: "review", namespace: "system", port: 443 } },
      admissionReviewVersions: ["v1beta1"], sideEffects: "NoneOnDryRun", timeoutSeconds: 1,
      namespaceSelector: { matchExpressions: [{ key: "optional", operator: "DoesNotExist", values: [] }] },
      rules: [{ apiGroups: ["apps"], apiVersions: ["v1"], operations: ["*"] }],
    },
  ])));

  assert.doesNotThrow(() => validateAdmissionWebhookConfiguration(
    { ...validatingResource, group: "example.com" }, configuration("invalid but ignored"),
  ));
  assert.doesNotThrow(() => validateAdmissionWebhookConfiguration(
    validatingResource, configuration("invalid but ignored"),
  ));
});

test("webhook configuration validation reports malformed settings and skips non-object entries", () => {
  const fields = causes(validatingResource, configuration([
    null,
    {
      clientConfig: {}, admissionReviewVersions: ["v2"], failurePolicy: "Retry", matchPolicy: "Loose",
      sideEffects: "Some", timeoutSeconds: 31, reinvocationPolicy: "Sometimes",
      matchConditions: [
        { name: "duplicate", expression: "true" },
        { name: "duplicate", expression: "1" },
        {},
        { name: "broken", expression: "???" },
        { name: "invalid-type-check", expression: "1 + true" },
      ],
      namespaceSelector: { matchExpressions: [
        null,
        { key: "team", operator: "In", values: [] },
        { key: "team", operator: "Exists", values: ["blue"] },
        { key: "team", operator: "Unknown", values: [] },
      ] },
      objectSelector: { matchExpressions: [
        { key: "state", operator: "NotIn", values: [] },
        { key: "state", operator: "DoesNotExist", values: ["ready"] },
      ] },
      rules: [
        null,
        { apiGroups: ["*", "apps"], apiVersions: ["*", "v1"], operations: ["CREATE", "PATCH"], scope: "Unknown" },
      ],
    },
    { clientConfig: { url: "http://example.test/review" } },
    { clientConfig: { url: "https://user:pass@example.test/review" } },
    { clientConfig: { url: "https://example.test/review?mode=fast" } },
    { clientConfig: { url: "https://example.test/review#fragment" } },
    { clientConfig: { url: "not a URL" } },
    { clientConfig: { service: { name: "", namespace: "", port: 0 } } },
    { clientConfig: { service: { name: "review", namespace: "system", port: 65_536 } } },
    { clientConfig: { service: { name: "review", namespace: "system", port: 1.5 } } },
    { clientConfig: { service: { name: "review", namespace: "system", port: "443" } } },
    { clientConfig: { url: "https://example.test/review" }, matchConditions: new Array(65).fill({}) },
  ]));

  for (const field of [
    "webhooks[0].clientConfig", "webhooks[0].admissionReviewVersions", "webhooks[0].failurePolicy",
    "webhooks[0].matchPolicy", "webhooks[0].sideEffects", "webhooks[0].timeoutSeconds",
    "webhooks[0].matchConditions[1].name",
    "webhooks[0].matchConditions[1].expression", "webhooks[0].matchConditions[2]",
    "webhooks[0].matchConditions[3].expression", "webhooks[0].matchConditions[4].expression",
    "webhooks[0].namespaceSelector.matchExpressions[1].values",
    "webhooks[0].namespaceSelector.matchExpressions[2].values", "webhooks[0].namespaceSelector.matchExpressions[3].operator",
    "webhooks[0].objectSelector.matchExpressions[0].values", "webhooks[0].objectSelector.matchExpressions[1].values",
    "webhooks[0].rules[1].apiGroups", "webhooks[0].rules[1].apiVersions", "webhooks[0].rules[1].operations",
    "webhooks[0].rules[1].scope", "webhooks[1].clientConfig.url", "webhooks[2].clientConfig.url",
    "webhooks[3].clientConfig.url", "webhooks[4].clientConfig.url", "webhooks[5].clientConfig.url",
    "webhooks[6].clientConfig.service.name", "webhooks[6].clientConfig.service.namespace",
    "webhooks[6].clientConfig.service.port", "webhooks[7].clientConfig.service.port",
    "webhooks[8].clientConfig.service.port", "webhooks[9].clientConfig.service.port",
    "webhooks[10].matchConditions",
  ]) assert.ok(fields.includes(field), `expected validation cause ${field}`);
});

test("mutating webhook-only settings are checked only for mutating configurations", () => {
  const webhook = {
    clientConfig: { url: "https://example.test/review" }, admissionReviewVersions: ["v1"], sideEffects: "None",
    reinvocationPolicy: "Sometimes",
  };
  assert.doesNotThrow(() => validateAdmissionWebhookConfiguration(validatingResource, configuration([webhook])));
  assert.ok(causes(mutatingResource, configuration([webhook])).includes("webhooks[0].reinvocationPolicy"));
  assert.doesNotThrow(() => validateAdmissionWebhookConfiguration(mutatingResource, configuration([{
    ...webhook, reinvocationPolicy: "IfNeeded",
  }])));
});

test("webhook validation handles missing metadata and non-array optional fields", () => {
  const object: KubernetesObject = {
    apiVersion: "admissionregistration.k8s.io/v1", kind: "ValidatingWebhookConfiguration",
    metadata: {},
    webhooks: [{
      clientConfig: "invalid",
      admissionReviewVersions: ["v1"],
      sideEffects: "None",
      namespaceSelector: { matchExpressions: [{ key: "team", operator: "Exists", values: "ignored" }] },
      rules: [{ apiGroups: "*", apiVersions: null, operations: "CREATE" }],
    }],
  };
  assert.throws(
    () => validateAdmissionWebhookConfiguration(validatingResource, object),
    (error: unknown) => error instanceof ApiError && error.message.includes('ValidatingWebhookConfiguration ""'),
  );
});
