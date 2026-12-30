import assert from "node:assert/strict";
import test from "node:test";
import { ingressCauses, ingressClassCauses, ingressStatusCauses } from "../../src/api/ingress-validation.js";
import type { KubernetesObject, StatusCause } from "../../src/api/types.js";

function object(kind: string, spec?: Record<string, unknown>): KubernetesObject {
  return {
    apiVersion: "networking.k8s.io/v1",
    kind,
    metadata: { name: "example" },
    ...(spec === undefined ? {} : { spec }),
  };
}

function fields(causes: StatusCause[]): string[] {
  return causes.map((cause) => cause.field ?? "");
}

test("IngressClass validation handles absent, malformed, and immutable fields", () => {
  assert.ok(fields(ingressClassCauses(object("IngressClass"))).includes("spec.controller"));
  assert.ok(fields(ingressClassCauses(object("IngressClass", { controller: { value: "bad" } }))).includes("spec.controller"));

  const longController = "example.com/" + "x".repeat(245);
  const longFields = fields(ingressClassCauses(object("IngressClass", { controller: longController })));
  assert.ok(longFields.includes("spec.controller"));

  const parameters = object("IngressClass", {
    controller: "example.com/controller",
    parameters: { apiGroup: "bad group", kind: "", name: "bad/name", scope: "Other", namespace: "bad_name" },
  });
  const parameterFields = fields(ingressClassCauses(parameters));
  for (const field of ["spec.parameters.apiGroup", "spec.parameters.kind", "spec.parameters.name", "spec.parameters.scope"]) {
    assert.ok(parameterFields.includes(field), field);
  }

  const namespaceScope = object("IngressClass", {
    controller: "example.com/controller",
    parameters: { kind: "Config", name: "settings", scope: "Namespace", namespace: "bad_name" },
  });
  assert.ok(fields(ingressClassCauses(namespaceScope)).includes("spec.parameters.namespace"));
  const namespaceMissing = object("IngressClass", {
    controller: "example.com/controller",
    parameters: { kind: "Config", name: "settings", scope: "Namespace" },
  });
  assert.ok(fields(ingressClassCauses(namespaceMissing)).includes("spec.parameters.namespace"));
  const scopeMissing = object("IngressClass", {
    controller: "example.com/controller",
    parameters: { kind: "Config", name: "settings" },
  });
  assert.ok(fields(ingressClassCauses(scopeMissing)).includes("spec.parameters.scope"));

  const clusterNamespace = object("IngressClass", {
    controller: "example.com/controller",
    parameters: { kind: "Config", name: "settings", scope: "Cluster", namespace: "test" },
  });
  assert.ok(fields(ingressClassCauses(clusterNamespace)).includes("spec.parameters.namespace"));
  assert.deepEqual(ingressClassCauses(object("IngressClass", { controller: "example.com/controller" }),
    object("IngressClass", { controller: "example.com/controller" })), []);
  const nullController = ingressClassCauses(object("IngressClass"), object("IngressClass"));
  assert.ok(!nullController.some((cause) => cause.reason === "FieldValueForbidden"));
});

test("Ingress validation covers malformed backends, path types, and path forms", () => {
  const ingress = object("Ingress", {
    defaultBackend: { service: { name: "web", port: {} }, resource: { kind: "Widget", name: "one" } },
    rules: [
      null,
      { host: 7, http: "invalid" },
      { http: { paths: [] } },
      { http: { paths: [null, { path: "relative/path", pathType: "ImplementationSpecific", backend: {} }] } },
      { host: "300.0.0.1-", http: { paths: [{ path: "/ends/..", pathType: "Exact", backend: {
        resource: { apiGroup: "bad group", kind: "Widget", name: "bad/name" },
      } }] } },
      { http: { paths: [{ path: "/both", pathType: "Prefix", backend: {
        service: { name: "bad_name", port: { name: "bad_name", number: 70000 } },
        resource: { kind: "Widget", name: "one" },
      } }] } },
      { http: { paths: [{ path: "/port", pathType: "Prefix", backend: {
        service: { name: "bad_name", port: { number: "80" } },
      } }] } },
      { http: { paths: [{ path: "/port", pathType: "Prefix", backend: {
        service: { name: "web", port: { name: "123" } },
      } }] } },
      { http: { paths: [{ path: "/missing-port", pathType: "Prefix", backend: {
        service: { name: "web", port: {} },
      } }] } },
      { http: { paths: "invalid" } },
      { http: { paths: [{ path: "/", pathType: "Prefix", backend: null }] } },
      { http: { paths: [{ path: "/", pathType: "Prefix", backend: { service: { port: {} } } }] } },
      { http: { paths: [{ path: "/", pathType: "Prefix", backend: { service: { name: "web", port: null } } }] } },
    ],
  });
  const result = fields(ingressCauses(ingress));
  for (const field of [
    "spec.defaultBackend",
    "spec.rules[2].http.paths",
    "spec.rules[3].http.paths[0].pathType",
    "spec.rules[3].http.paths[1].path",
    "spec.rules[4].host",
    "spec.rules[4].http.paths[0].path",
    "spec.rules[4].http.paths[0].backend.resource.apiGroup",
    "spec.rules[4].http.paths[0].backend.resource.name",
    "spec.rules[5].http.paths[0].backend",
    "spec.rules[6].http.paths[0].backend.service.name",
    "spec.rules[6].http.paths[0].backend.service.port.number",
    "spec.rules[7].http.paths[0].backend.service.port.name",
    "spec.rules[8].http.paths[0].backend",
    "spec.rules[9].http.paths",
    "spec.rules[10].http.paths[0].backend",
    "spec.rules[11].http.paths[0].backend.service.name",
    "spec.rules[12].http.paths[0].backend",
  ]) assert.ok(result.includes(field), field);

  const noRules = fields(ingressCauses(object("Ingress")));
  assert.ok(noRules.includes("spec"));
});

test("Ingress updates preserve previously accepted TLS and wildcard values", () => {
  const previous = object("Ingress", {
    rules: [{ host: "*.legacy example", http: { paths: [] } }],
    tls: [{ secretName: "BAD_SECRET" }],
  });
  const next = object("Ingress", {
    rules: [{ host: "*.legacy example", http: { paths: [] } }],
    tls: [null, { secretName: "BAD_SECRET" }],
    ingressClassName: "bad_name",
  });
  const result = fields(ingressCauses(next, previous));
  assert.ok(!result.includes("spec.tls[0].secretName"));
  assert.ok(!result.some((field) => field.startsWith("spec.rules[0].http")));
  assert.ok(result.includes("spec.ingressClassName"));

  const malformedPrevious = object("Ingress", { rules: [null], tls: [null] });
  const notPreviouslyAccepted = object("Ingress", {
    rules: [{ host: "*.legacy example", http: { paths: [] } }],
    tls: [{ secretName: "BAD_SECRET" }],
  });
  const newInvalidFields = fields(ingressCauses(notPreviouslyAccepted, malformedPrevious));
  assert.ok(newInvalidFields.includes("spec.rules[0].http.paths"));
  assert.ok(newInvalidFields.includes("spec.tls[0].secretName"));

  const annotationMismatch = object("Ingress", { ingressClassName: "public" });
  annotationMismatch.metadata.annotations = { "kubernetes.io/ingress.class": "private" };
  assert.ok(fields(ingressCauses(annotationMismatch)).includes("annotations.kubernetes.io/ingress.class"));
  assert.deepEqual(ingressCauses(object("Ingress", { defaultBackend: {} }),
    object("Ingress", { defaultBackend: {} })), [
    { reason: "FieldValueInvalid", message: "resource or service backend is required", field: "spec.defaultBackend" },
  ]);
});

test("Ingress status ignores malformed entries and validates new addresses", () => {
  const malformed = object("Ingress");
  malformed.status = { loadBalancer: "invalid" };
  assert.deepEqual(ingressStatusCauses(malformed), []);

  const status = object("Ingress");
  status.status = { loadBalancer: { ingress: [null, { ip: "300.0.0.1", hostname: "bad_host" }, {
    ip: "192.0.2.9", hostname: "192.0.2.9",
  }] } };
  const causes = fields(ingressStatusCauses(status));
  for (const field of [
    "status.loadBalancer.ingress[1].ip",
    "status.loadBalancer.ingress[1].hostname",
    "status.loadBalancer.ingress[2].hostname",
  ]) assert.ok(causes.includes(field), field);

  const prior = object("Ingress");
  prior.status = { loadBalancer: { ingress: [{ ip: "300.0.0.1" }] } };
  assert.deepEqual(ingressStatusCauses(status, prior).filter((cause) => cause.field === "status.loadBalancer.ingress[1].ip"), []);
});
