import assert from "node:assert/strict";
import test from "node:test";
import {
  defaultService, prepareServiceStatusConditions, prepareServiceTransition, serviceCauses,
  serviceExternallyAccessible, serviceStatusCauses, serviceStatusWarnings, serviceWarnings,
} from "../../src/api/service-validation.js";
import type { KubernetesObject } from "../../src/api/types.js";

function service(spec: Record<string, unknown>, status?: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" }, spec,
    ...(status === undefined ? {} : { status }) };
}

test("Service defaults follow the selected traffic policies and affinity", () => {
  const object = service({ type: "LoadBalancer", externalTrafficPolicy: "Local", sessionAffinity: "ClientIP", ports: [
    { name: "http", port: 80 }, { name: "https", port: 443, targetPort: "https", protocol: "TCP" },
  ] }, { loadBalancer: { ingress: [{ ip: "192.0.2.1" }, { hostname: "lb.example.com" }] } });
  defaultService(object);
  assert.equal(object.spec?.internalTrafficPolicy, "Cluster");
  assert.equal(object.spec?.externalTrafficPolicy, "Local");
  assert.equal(object.spec?.allocateLoadBalancerNodePorts, true);
  assert.deepEqual(object.spec?.sessionAffinityConfig, { clientIP: { timeoutSeconds: 10800 } });
  assert.deepEqual((object.spec?.ports as unknown[])[0], { name: "http", port: 80, targetPort: 80, protocol: "TCP" });
  assert.equal(((object.status?.loadBalancer as { ingress: Array<{ ipMode?: string }> }).ingress)[0]?.ipMode, "VIP");
  assert.deepEqual(serviceCauses(object), []);
  for (const [spec, expected] of [
    [{}, false], [{ type: "ClusterIP", externalIPs: ["192.0.2.1"] }, true], [{ type: "NodePort" }, true],
    [{ type: "ExternalName", externalIPs: ["192.0.2.1"] }, false],
  ] as const) assert.equal(serviceExternallyAccessible(spec), expected);
});

test("Service transitions clear allocations and preserve explicit changes", () => {
  const previous = service({ type: "LoadBalancer", externalTrafficPolicy: "Local", healthCheckNodePort: 30100,
    clusterIP: "10.0.0.1", clusterIPs: ["10.0.0.1"], ipFamilies: ["IPv4"], ipFamilyPolicy: "SingleStack",
    allocateLoadBalancerNodePorts: true, loadBalancerClass: "example.com/lb", ports: [{ port: 80, nodePort: 30080 }] });
  const retained = structuredClone(previous);
  retained.spec!.healthCheckNodePort = 0;
  prepareServiceTransition(retained, previous);
  assert.equal(retained.spec?.healthCheckNodePort, 30100);
  const external = structuredClone(previous);
  external.spec!.type = "ExternalName";
  external.spec!.externalName = "web.example.com";
  external.status = { loadBalancer: { ingress: [{ ip: "192.0.2.1" }] } };
  prepareServiceTransition(external, previous);
  for (const key of ["clusterIP", "clusterIPs", "ipFamilies", "ipFamilyPolicy", "healthCheckNodePort",
    "allocateLoadBalancerNodePorts", "loadBalancerClass", "externalTrafficPolicy"]) assert.equal(external.spec?.[key], undefined, key);
  assert.deepEqual(external.spec?.ports, [{ port: 80 }]);
  assert.deepEqual(external.status?.loadBalancer, {});
  const changed = structuredClone(previous);
  changed.spec!.type = "ClusterIP";
  changed.spec!.ports = [{ port: 80, nodePort: 30081 }];
  prepareServiceTransition(changed, previous);
  assert.deepEqual(changed.spec?.ports, [{ port: 80, nodePort: 30081 }]);
});

test("Service validation reports independent port, address and policy errors", () => {
  const object = service({ type: "ClusterIP", sessionAffinity: "ClientIP", sessionAffinityConfig: { clientIP: { timeoutSeconds: 0 } },
    ports: [{ name: "http", port: 80, targetPort: 80, protocol: "TCP", nodePort: 30080 },
      { name: "http", port: 80, targetPort: "123", protocol: "TCP", nodePort: 30080 }],
    selector: { "invalid key": "!" }, externalIPs: ["127.0.0.1", "169.254.1.1", "224.0.0.1", "bad"],
    loadBalancerSourceRanges: ["bad"], internalTrafficPolicy: "Unknown", trafficDistribution: "Unknown" });
  const fields = serviceCauses(object).map((cause) => cause.field);
  for (const field of ["spec.ports[0].nodePort", "spec.ports[1].name", "spec.ports[1].targetPort", "spec.ports[1]",
    "spec.ports[1].nodePort", "spec.selector[invalid key]", "spec.sessionAffinityConfig.clientIP.timeoutSeconds",
    "spec.externalIPs[0]", "spec.externalIPs[1]", "spec.externalIPs[2]", "spec.externalIPs[3]",
    "spec.loadBalancerSourceRanges", "spec.loadBalancerSourceRanges[0]", "spec.internalTrafficPolicy", "spec.trafficDistribution"]) {
    assert.ok(fields.includes(field), field);
  }
  const invalid = service({ type: "ExternalName", externalName: "Bad Name", clusterIPs: ["10.0.0.1"],
    ipFamilies: ["IPv4"], ipFamilyPolicy: "SingleStack", sessionAffinity: "None", ports: [] });
  assert.deepEqual(serviceCauses(invalid).map((cause) => cause.field),
    ["spec.clusterIPs", "spec.ipFamilies", "spec.ipFamilyPolicy", "spec.externalName"]);
});

test("Service status and warnings reflect address and ingress changes", () => {
  const object = service({ type: "LoadBalancer", sessionAffinity: "None", ports: [{ port: 80, targetPort: 80, protocol: "TCP" }],
    clusterIPs: ["2001:0db8::1"], externalIPs: ["192.0.2.10"], loadBalancerSourceRanges: ["10.0.0.1/24"],
    trafficDistribution: "PreferClose" }, { loadBalancer: { ingress: [
    { ip: "2001:0db8::1", ipMode: "Other" }, { hostname: "192.0.2.1", ipMode: "VIP" }, { ip: "invalid" },
  ] }, conditions: [{}] });
  object.metadata.annotations = { "service.kubernetes.io/topology-aware-hints": "auto" };
  prepareServiceStatusConditions(object);
  assert.deepEqual(object.status?.conditions, [{ type: "", status: "", reason: "", message: "", lastTransitionTime: null }]);
  const fields = serviceStatusCauses(object).map((cause) => cause.field);
  for (const field of ["status.loadBalancer.ingress[0].ipMode", "status.loadBalancer.ingress[1].ipMode",
    "status.loadBalancer.ingress[1].hostname", "status.loadBalancer.ingress[2].ip"]) assert.ok(fields.includes(field), field);
  assert.ok(serviceWarnings(object).some((warning) => warning.includes("deprecated")));
  assert.ok(serviceWarnings(object).some((warning) => warning.includes("ambiguous")));
  assert.ok(serviceStatusWarnings(object).some((warning) => warning.includes("RFC 5952")));
});

test("LoadBalancer updates retain immutable allocations and validate source ranges", () => {
  const previous = service({ type: "LoadBalancer", externalTrafficPolicy: "Local", healthCheckNodePort: 30100,
    loadBalancerClass: "example.com/lb", ports: [{ port: 80, targetPort: 80, protocol: "TCP" }],
    sessionAffinity: "None", externalIPs: ["192.0.2.1"], loadBalancerSourceRanges: ["10.0.0.0/24"] });
  const updated = structuredClone(previous);
  updated.spec!.healthCheckNodePort = 30101;
  updated.spec!.loadBalancerClass = "other.example.com/lb";
  updated.spec!.loadBalancerSourceRanges = ["10.0.0.0/24", "10.1.0.1/24", "invalid"];
  const causes = serviceCauses(updated, previous);
  assert.ok(causes.some((cause) => cause.field === "spec.healthCheckNodePort" && cause.reason === "FieldValueForbidden"));
  assert.ok(causes.some((cause) => cause.field === "spec.loadBalancerClass"));
  assert.deepEqual(causes.filter((cause) => cause.field?.startsWith("spec.loadBalancerSourceRanges"))
    .map((cause) => cause.field), ["spec.loadBalancerSourceRanges[1]", "spec.loadBalancerSourceRanges[2]"]);
  assert.deepEqual(serviceCauses(updated, previous, false).filter((cause) => cause.field?.startsWith("spec.loadBalancerSourceRanges"))
    .map((cause) => cause.field), ["spec.loadBalancerSourceRanges[2]"]);
  const retained = structuredClone(previous);
  retained.spec!.loadBalancerSourceRanges = ["invalid"];
  assert.deepEqual(serviceCauses(retained, retained), []);
});

test("Source range annotations are validated when the spec has no ranges", () => {
  const annotation = "service.beta.kubernetes.io/load-balancer-source-ranges";
  const object = service({ type: "LoadBalancer", externalTrafficPolicy: "Cluster", sessionAffinity: "None",
    ports: [{ port: 80, targetPort: 80, protocol: "TCP" }] });
  object.metadata.annotations = { [annotation]: "10.0.0.0/8, 192.0.2.1/24, bad" };
  assert.equal(serviceCauses(object).filter((cause) => cause.field === `metadata.annotations[${annotation}]`).length, 2);
  assert.equal(serviceCauses(object, undefined, false).length, 1);
  assert.deepEqual(serviceCauses(object, object), []);
  object.spec!.loadBalancerSourceRanges = ["10.0.0.0/8"];
  assert.deepEqual(serviceCauses(object), []);
  object.spec!.type = "ClusterIP";
  assert.ok(serviceCauses(object).some((cause) => cause.field === "spec.loadBalancerSourceRanges"));
  delete object.spec!.loadBalancerSourceRanges;
  assert.ok(serviceCauses(object).some((cause) => cause.field === `metadata.annotations[${annotation}]` && cause.reason === "FieldValueForbidden"));
});

test("Service warnings identify noncanonical addresses and ignored headless settings", () => {
  const object = service({ type: "ClusterIP", clusterIP: "None", externalIPs: ["192.168.001.1"],
    loadBalancerIP: "2001:0db8::1", externalName: "ignored.example.com", sessionAffinity: "ClientIP",
    loadBalancerSourceRanges: ["2001:0db8::/32", "10.0.0.1/24", "192.168.001.0/24", "bad"] });
  const warnings = serviceWarnings(object);
  for (const fragment of ["loadBalancerIP is ignored", "externalIPs is ignored", "SessionAffinity is ignored",
    "non-standard IP", "RFC 5952", "ambiguous", "non-standard CIDR", "externalName is ignored"]) {
    assert.ok(warnings.some((warning) => warning.includes(fragment)), fragment);
  }
  const external = service({ type: "ExternalName", externalName: "example.com", externalIPs: ["192.0.2.1"] });
  assert.ok(serviceWarnings(external).some((warning) => warning.includes('ignored when spec.type is "ExternalName"')));
});

test("Service status validates ingress by type and preserves previously accepted addresses", () => {
  const previous = service({ type: "LoadBalancer" }, { loadBalancer: { ingress: [{ ip: "192.168.001.1", ipMode: "VIP" }] } });
  const object = service({ type: "LoadBalancer" }, { loadBalancer: { ingress: [
    { ip: "192.168.001.1", ipMode: "Proxy" }, { ip: "::ffff:192.0.2.1" }, { ipMode: "VIP" },
    { hostname: "bad name" }, null,
  ] } });
  assert.deepEqual(serviceStatusCauses(object, previous).map((cause) => cause.field), [
    "status.loadBalancer.ingress[1].ip", "status.loadBalancer.ingress[1].ipMode",
    "status.loadBalancer.ingress[2].ipMode", "status.loadBalancer.ingress[3].hostname", "status.loadBalancer.ingress[4]",
  ]);
  object.spec!.type = "ClusterIP";
  assert.deepEqual(serviceStatusCauses(object, previous).map((cause) => cause.field), ["status.loadBalancer.ingress"]);
});
