import assert from "node:assert/strict";
import test from "node:test";
import { defaultIngressClass, ingressCauses, ingressClassCauses, ingressStatusCauses } from "../../src/api/ingress-validation.js";
import { defaultNetworkPolicy, networkPolicyCauses, networkPolicyWarnings } from "../../src/api/network-policy-validation.js";
import type { KubernetesObject, StatusCause } from "../../src/api/types.js";

function object(kind: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "networking.k8s.io/v1", kind, metadata: { name: "example", namespace: "test" }, spec };
}

function fields(causes: StatusCause[]): string[] { return causes.map((cause) => cause.field ?? ""); }

test("NetworkPolicy defaults directions and ports and validates peers", () => {
  const policy = object("NetworkPolicy", { ingress: [{ ports: [{ port: 80, endPort: 90 }, { port: "https" }], from: [
    { podSelector: { matchLabels: { app: "web" } }, namespaceSelector: {} },
    { ipBlock: { cidr: "10.0.0.0/8", except: ["10.1.0.0/16"] } },
  ] }], egress: [{ to: [{ namespaceSelector: {} }], ports: [{ protocol: "UDP", port: 53 }] }] });
  defaultNetworkPolicy(policy);
  assert.deepEqual(policy.spec?.policyTypes, ["Ingress", "Egress"]);
  assert.deepEqual(policy.spec?.podSelector, {});
  assert.deepEqual((policy.spec?.ingress as Array<{ ports: unknown[] }>)[0]?.ports,
    [{ port: 80, endPort: 90, protocol: "TCP" }, { port: "https", protocol: "TCP" }]);
  assert.deepEqual(networkPolicyCauses(policy), []);
  assert.deepEqual(networkPolicyWarnings(policy), []);
  const legacy = object("NetworkPolicy", { ingress: [{ from: [{ ipBlock: { cidr: "010.000.000.000/8" } }] }] });
  assert.ok(networkPolicyCauses(legacy).length > 0);
  assert.deepEqual(networkPolicyCauses(legacy, undefined, false), []);
  assert.match(networkPolicyWarnings(legacy)[0] ?? "", /10\.0\.0\.0\/8/);
  assert.deepEqual(networkPolicyCauses(legacy, legacy), []);
});

test("NetworkPolicy reports invalid ranges, ports, selectors and directions", () => {
  const policy = object("NetworkPolicy", { policyTypes: ["Other"], ingress: [{ ports: [
    { protocol: "HTTP", port: 0, endPort: -1 }, { port: "123", endPort: 10 }, { endPort: 20 },
  ], from: [{}, { podSelector: {}, ipBlock: { cidr: "10.0.0.0/8", except: ["10.0.0.0/8", "192.0.2.0/24", 1] } },
    { ipBlock: {} }, { ipBlock: "bad" }] }] });
  const invalid = fields(networkPolicyCauses(policy));
  for (const field of ["spec.policyTypes[0]", "spec.ingress[0].ports[0].protocol", "spec.ingress[0].ports[0].port",
    "spec.ingress[0].ports[0].endPort", "spec.ingress[0].ports[1].port", "spec.ingress[0].ports[1].endPort",
    "spec.ingress[0].ports[2].endPort", "spec.ingress[0].from[0]", "spec.ingress[0].from[1]",
    "spec.ingress[0].from[1].ipBlock.except[0]", "spec.ingress[0].from[1].ipBlock.except[1]",
    "spec.ingress[0].from[1].ipBlock.except[2]", "spec.ingress[0].from[2].ipBlock.cidr", "spec.ingress[0].from[3].ipBlock"]) {
    assert.ok(invalid.includes(field), field);
  }
  assert.ok(fields(networkPolicyCauses(object("NetworkPolicy", { policyTypes: ["Ingress", "Egress", "Ingress"] }))).includes("spec.policyTypes"));
});

test("Ingress validates classes, routes, backends and load balancer status", () => {
  const ingress = object("Ingress", { ingressClassName: "public", defaultBackend: { service: { name: "web", port: { number: 80 } } },
    rules: [{ host: "*.example.com", http: { paths: [{ path: "/", pathType: "Prefix", backend: { service: { name: "web", port: { name: "http" } } } },
      { path: "/resource", pathType: "Exact", backend: { resource: { apiGroup: "example.com", kind: "Widget", name: "web" } } }] } }],
    tls: [{ hosts: ["web.example.com"], secretName: "web-tls" }] });
  assert.deepEqual(ingressCauses(ingress), []);
  const invalid = object("Ingress", { ingressClassName: "INVALID", defaultBackend: { service: { name: "INVALID", port: { name: "http", number: 80 } } },
    rules: [{ host: "192.0.2.1", http: { paths: [{ path: "relative/../x", pathType: "Prefix", backend: {} },
      { pathType: "Unknown", backend: { resource: { kind: "", name: "bad/name" } } }, { path: "/" }] } }],
    tls: [{ hosts: ["bad_host"], secretName: "BAD" }] });
  invalid.metadata.annotations = { "kubernetes.io/ingress.class": "other" };
  const invalidFields = fields(ingressCauses(invalid));
  for (const field of ["spec.defaultBackend.service.name", "spec.defaultBackend", "spec.rules[0].host", "spec.rules[0].http.paths[0].path",
    "spec.rules[0].http.paths[0].backend", "spec.rules[0].http.paths[1].pathType", "spec.rules[0].http.paths[1].backend.resource.kind",
    "spec.rules[0].http.paths[2].pathType", "spec.tls[0].hosts[0]", "spec.tls[0].secretName", "spec.ingressClassName",
    "annotations.kubernetes.io/ingress.class"]) assert.ok(invalidFields.includes(field), field);
  const ingressClass = object("IngressClass", { controller: "example.com/controller", parameters: { apiGroup: "example.com", kind: "Config", name: "web" } });
  defaultIngressClass(ingressClass);
  assert.deepEqual(ingressClassCauses(ingressClass), []);
  const changed = object("IngressClass", { controller: "invalid", parameters: { scope: "Namespace", kind: "", name: "bad/name" } });
  assert.ok(fields(ingressClassCauses(changed, ingressClass)).includes("spec.controller"));
  assert.ok(fields(ingressClassCauses(changed)).includes("spec.parameters.namespace"));
  const status = { ...ingress, status: { loadBalancer: { ingress: [{ ip: "invalid", hostname: "192.0.2.1" }] } } };
  assert.deepEqual(fields(ingressStatusCauses(status)), ["status.loadBalancer.ingress[0].ip", "status.loadBalancer.ingress[0].hostname"]);
  assert.deepEqual(fields(ingressStatusCauses(status, status)), ["status.loadBalancer.ingress[0].hostname"]);
});
