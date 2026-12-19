import assert from "node:assert/strict";
import test from "node:test";
import {
  defaultService, prepareServiceStatusConditions, prepareServiceTransition, serviceCauses,
  serviceExternallyAccessible, serviceStatusCauses, serviceStatusWarnings, serviceWarnings,
} from "../src/api/service-validation.js";
import type { KubernetesObject } from "../src/api/types.js";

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
