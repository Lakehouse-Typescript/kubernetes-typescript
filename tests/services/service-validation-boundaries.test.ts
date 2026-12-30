import assert from "node:assert/strict";
import test from "node:test";
import {
  defaultService, prepareServiceStatusConditions, prepareServiceTransition, serviceCauses,
  serviceStatusCauses, serviceStatusWarnings, serviceWarnings,
} from "../../src/api/service-validation.js";
import type { KubernetesObject } from "../../src/api/types.js";

function service(spec?: Record<string, unknown>, status?: Record<string, unknown>): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Service",
    metadata: { name: "web", namespace: "default" },
    ...(spec === undefined ? {} : { spec }),
    ...(status === undefined ? {} : { status }),
  };
}

test("Service defaults preserve valid optional shapes and skip malformed entries", () => {
  const empty = service();
  defaultService(empty);
  assert.deepEqual(empty.spec, { sessionAffinity: "None", type: "ClusterIP", internalTrafficPolicy: "Cluster" });

  const malformed = service() as unknown as { spec: unknown };
  malformed.spec = "invalid";
  defaultService(malformed as KubernetesObject);
  assert.equal(malformed.spec, "invalid");

  const nodePort = service({
    type: "NodePort",
    sessionAffinity: "ClientIP",
    sessionAffinityConfig: { clientIP: { timeoutSeconds: 300 } },
    ports: [null, { protocol: "", targetPort: "" }, { protocol: "UDP", targetPort: 0 }],
  });
  defaultService(nodePort);
  assert.equal(nodePort.spec?.externalTrafficPolicy, "Cluster");
  assert.equal(nodePort.spec?.internalTrafficPolicy, "Cluster");
  assert.deepEqual(nodePort.spec?.sessionAffinityConfig, { clientIP: { timeoutSeconds: 300 } });
  assert.deepEqual(nodePort.spec?.ports, [
    null,
    { protocol: "TCP", targetPort: undefined },
    { protocol: "UDP", targetPort: undefined },
  ]);

  const emptyType = service({ type: "", sessionAffinity: "" });
  defaultService(emptyType);
  assert.equal(emptyType.spec?.type, "ClusterIP");
  assert.equal(emptyType.spec?.sessionAffinity, "None");

  const loadBalancer = service({ type: "LoadBalancer" });
  defaultService(loadBalancer);
  assert.equal(loadBalancer.spec?.allocateLoadBalancerNodePorts, true);
  assert.equal(loadBalancer.spec?.externalTrafficPolicy, "Cluster");

  const conditions = service({}, { conditions: [null, { type: "Ready", lastTransitionTime: "2026-01-01T00:00:00Z" }] });
  prepareServiceStatusConditions(conditions);
  assert.deepEqual(conditions.status?.conditions, [null, {
    type: "Ready", status: "", reason: "", message: "", lastTransitionTime: "2026-01-01T00:00:00Z",
  }]);
});

test("Service transitions retain changed allocations and handle missing old fields", () => {
  const noSpec = service();
  prepareServiceTransition(noSpec, service({ type: "LoadBalancer" }));
  prepareServiceTransition(service({ type: "LoadBalancer" }), undefined);

  const previous = service({
    type: "LoadBalancer",
    externalTrafficPolicy: "Local",
    healthCheckNodePort: 30100,
    clusterIP: "10.0.0.1",
    clusterIPs: ["10.0.0.1"],
    ipFamilies: ["IPv4"],
    ipFamilyPolicy: "SingleStack",
    allocateLoadBalancerNodePorts: true,
    loadBalancerClass: "example.com/lb",
    ports: [null, { port: 80, nodePort: 0 }],
  });
  const changed = structuredClone(previous);
  changed.spec!.type = "ExternalName";
  changed.spec!.externalName = "web.example.com";
  changed.spec!.clusterIP = "10.0.0.2";
  changed.spec!.clusterIPs = ["10.0.0.2"];
  changed.status = { loadBalancer: { ingress: [{ ip: "192.0.2.1" }] } };
  prepareServiceTransition(changed, previous);
  assert.equal(changed.spec?.clusterIP, "10.0.0.2");
  assert.deepEqual(changed.spec?.clusterIPs, ["10.0.0.2"]);
  assert.equal(changed.spec?.ipFamilies, undefined);
  assert.equal(changed.spec?.ipFamilyPolicy, undefined);
  assert.equal(changed.spec?.healthCheckNodePort, undefined);
  assert.equal(changed.spec?.allocateLoadBalancerNodePorts, undefined);
  assert.equal(changed.spec?.loadBalancerClass, undefined);
  assert.deepEqual(changed.spec?.ports, [null, { port: 80 }]);
  assert.deepEqual(changed.status?.loadBalancer, {});

  const sameIpDifferentFamilies = structuredClone(previous);
  sameIpDifferentFamilies.spec!.type = "ExternalName";
  sameIpDifferentFamilies.spec!.externalName = "web.example.com";
  sameIpDifferentFamilies.spec!.clusterIPs = ["10.0.0.2"];
  prepareServiceTransition(sameIpDifferentFamilies, previous);
  assert.equal(sameIpDifferentFamilies.spec?.clusterIP, "10.0.0.1");
  assert.deepEqual(sameIpDifferentFamilies.spec?.clusterIPs, ["10.0.0.2"]);

  const unchangedHealthPort = service({ type: "LoadBalancer", externalTrafficPolicy: "Local", healthCheckNodePort: 30100 });
  prepareServiceTransition(unchangedHealthPort, unchangedHealthPort);
  assert.equal(unchangedHealthPort.spec?.healthCheckNodePort, 30100);

  const missingOptionalFields = service({ type: "LoadBalancer", externalTrafficPolicy: "Local" });
  prepareServiceTransition(missingOptionalFields, missingOptionalFields);
  assert.equal(missingOptionalFields.spec?.healthCheckNodePort, undefined);

  const missingClusterFields = service({ type: "LoadBalancer" });
  const externalNameWithoutClusterFields = structuredClone(missingClusterFields);
  externalNameWithoutClusterFields.spec!.type = "ExternalName";
  externalNameWithoutClusterFields.spec!.externalName = "web.example.com";
  prepareServiceTransition(externalNameWithoutClusterFields, missingClusterFields);
  assert.equal(externalNameWithoutClusterFields.spec?.clusterIP, undefined);

  const missingLoadBalancerFields = service({ type: "LoadBalancer" });
  const clusterIpWithoutLoadBalancerFields = structuredClone(missingLoadBalancerFields);
  clusterIpWithoutLoadBalancerFields.spec!.type = "ClusterIP";
  prepareServiceTransition(clusterIpWithoutLoadBalancerFields, missingLoadBalancerFields);
  assert.equal(clusterIpWithoutLoadBalancerFields.spec?.allocateLoadBalancerNodePorts, undefined);
});

test("Service validation covers required fields and malformed port and policy values", () => {
  const missingSpec = service();
  assert.ok(serviceCauses(missingSpec).some((cause) => cause.field === "spec"));

  const invalid = service({
    type: "Unknown",
    ports: [null, { name: "", port: 0, protocol: "RAW", targetPort: {}, appProtocol: "!", nodePort: 70000 },
      { name: "Bad!", port: 80, protocol: "TCP", targetPort: "http", nodePort: 30080 },
      { name: "Bad!", port: 80, protocol: "TCP", targetPort: "http", nodePort: 30080 }],
    selector: { team: "", long: "x".repeat(64), good: "valid-value" },
    sessionAffinity: "Other",
    externalIPs: ["192.168.001.2", "::ffff:192.0.2.1", "0.0.0.0", "::", "::1", "fe80::1", "ff02::1", "2001:db8::1"],
    loadBalancerSourceRanges: [null, "10.0.0.1/24"],
    allocateLoadBalancerNodePorts: false,
    loadBalancerClass: "bad name",
    externalTrafficPolicy: "Other",
    healthCheckNodePort: 30000,
    internalTrafficPolicy: "Other",
    trafficDistribution: "Other",
  });
  invalid.metadata.annotations = {
    "service.kubernetes.io/topology-aware-hints": "auto",
    "service.kubernetes.io/topology-mode": "disabled",
  };
  const causes = serviceCauses(invalid);
  const fields = causes.map((cause) => cause.field);
  for (const field of [
    "metadata.annotations[service.kubernetes.io/topology-mode]", "spec.type", "spec.ports[0]", "spec.ports[1].name",
    "spec.ports[1].port", "spec.ports[1].protocol", "spec.ports[1].targetPort", "spec.ports[1].appProtocol",
    "spec.ports[1].nodePort", "spec.sessionAffinity", "spec.externalIPs[0]", "spec.externalIPs[1]",
    "spec.externalIPs[2]", "spec.externalIPs[3]", "spec.externalIPs[4]", "spec.externalIPs[5]", "spec.externalIPs[6]",
    "spec.loadBalancerSourceRanges", "spec.loadBalancerSourceRanges[0]", "spec.loadBalancerSourceRanges[1]",
    "spec.allocateLoadBalancerNodePorts", "spec.loadBalancerClass", "spec.externalTrafficPolicy",
    "spec.healthCheckNodePort", "spec.internalTrafficPolicy", "spec.trafficDistribution",
  ]) assert.ok(fields.includes(field), field);
  assert.ok(causes.some((cause) => cause.field === "spec.ports[1].name" && cause.reason === "FieldValueRequired"));
  assert.ok(causes.some((cause) => cause.field === "spec.ports[3]" && cause.reason === "FieldValueDuplicate"));
  assert.ok(causes.some((cause) => cause.field === "spec.selector[long]"));

  const emptyPorts = service({ type: "ClusterIP", ports: [] });
  assert.ok(serviceCauses(emptyPorts).some((cause) => cause.field === "spec.ports" && cause.reason === "FieldValueRequired"));

  const nonObjectSelector = service({ type: "ClusterIP", sessionAffinity: "None", selector: "invalid",
    ports: [{ port: 80, targetPort: 80, protocol: "TCP" }] });
  assert.ok(serviceCauses(nonObjectSelector).some((cause) => cause.field === "spec.selector"));

  const headlessNodePort = service({ type: "NodePort", clusterIP: "None", ports: [] });
  assert.ok(serviceCauses(headlessNodePort).some((cause) => cause.field === "spec.clusterIPs[0]"));
  const headlessLoadBalancer = service({ type: "LoadBalancer", clusterIPs: ["None"], ports: [] });
  assert.ok(serviceCauses(headlessLoadBalancer).some((cause) => cause.field === "spec.clusterIPs[0]"));

  const missingAffinityConfiguration = service({ type: "ClusterIP", sessionAffinity: "ClientIP", sessionAffinityConfig: null,
    ports: [{ port: 80, targetPort: 80, protocol: "TCP" }] });
  assert.ok(serviceCauses(missingAffinityConfiguration).some((cause) => cause.field === "spec.sessionAffinityConfig.clientIP.timeoutSeconds"));
  const missingClientIpConfiguration = service({ type: "ClusterIP", sessionAffinity: "ClientIP", sessionAffinityConfig: {},
    ports: [{ port: 80, targetPort: 80, protocol: "TCP" }] });
  assert.ok(serviceCauses(missingClientIpConfiguration).some((cause) => cause.field === "spec.sessionAffinityConfig.clientIP.timeoutSeconds"));
});

test("ExternalName and LoadBalancer validation cover valid and changed optional values", () => {
  const externalName = service({ type: "ExternalName", externalName: "web.example.com.", clusterIP: "", clusterIPs: [], sessionAffinity: "None" });
  assert.deepEqual(serviceCauses(externalName), []);
  const missingExternalName = service({ type: "ExternalName" });
  assert.ok(serviceCauses(missingExternalName).some((cause) => cause.field === "spec.externalName" && cause.reason === "FieldValueRequired"));

  const previous = service({
    type: "LoadBalancer", externalTrafficPolicy: "Local", healthCheckNodePort: 30100,
    loadBalancerClass: "example.com/old", ports: [{ port: 80, targetPort: 80, protocol: "TCP" }],
  });
  const updated = structuredClone(previous);
  updated.spec!.healthCheckNodePort = 70000;
  updated.spec!.loadBalancerClass = "bad name";
  const fields = serviceCauses(updated, previous).map((cause) => cause.field);
  assert.ok(fields.includes("spec.healthCheckNodePort"));
  assert.ok(fields.includes("spec.loadBalancerClass"));

  const invalidClusterIp = service({
    type: "ClusterIP", ports: [{ port: 80, targetPort: 80, protocol: "TCP" }],
    externalTrafficPolicy: "Local", healthCheckNodePort: 30000, allocateLoadBalancerNodePorts: false,
    loadBalancerClass: "example.com/lb",
  });
  const invalidFields = serviceCauses(invalidClusterIp).map((cause) => cause.field);
  for (const field of ["spec.externalTrafficPolicy", "spec.healthCheckNodePort", "spec.allocateLoadBalancerNodePorts", "spec.loadBalancerClass"])
    assert.ok(invalidFields.includes(field), field);

  const missingOldHealthPort = service({ type: "LoadBalancer", externalTrafficPolicy: "Local", sessionAffinity: "None",
    ports: [{ port: 80, targetPort: 80, protocol: "TCP" }] });
  const previousWithoutHealthPort = service({ type: "LoadBalancer", externalTrafficPolicy: "Local", sessionAffinity: "None",
    ports: [{ port: 80, targetPort: 80, protocol: "TCP" }] });
  assert.deepEqual(serviceCauses(missingOldHealthPort, previousWithoutHealthPort), []);
});

test("Service status and warning helpers handle absent and non-object entries", () => {
  const object = service({ type: "LoadBalancer" }, { loadBalancer: { ingress: [null, { ip: "192.168.001.1", ipMode: "VIP" }] } });
  const previous = service({ type: "LoadBalancer" }, { loadBalancer: { ingress: [null, { ip: "192.168.001.1" }] } });
  assert.deepEqual(serviceStatusCauses(object, previous).map((cause) => cause.field), ["status.loadBalancer.ingress[0]"]);

  const absentSpec = service(undefined, { loadBalancer: { ingress: [null] } });
  assert.deepEqual(serviceWarnings(absentSpec), []);
  assert.ok(serviceStatusCauses(absentSpec).some((cause) => cause.field === "status.loadBalancer.ingress"));
  assert.deepEqual(serviceStatusWarnings(absentSpec), []);

  const warnings = serviceWarnings(service({ loadBalancerSourceRanges: [null, 10] }));
  assert.deepEqual(warnings, []);

  const nullableAnnotation = service({ type: "LoadBalancer", sessionAffinity: "None", externalTrafficPolicy: "Cluster",
    ports: [{ port: 80, targetPort: 80, protocol: "TCP" }] });
  nullableAnnotation.metadata.annotations = {
    "service.beta.kubernetes.io/load-balancer-source-ranges": null,
  } as unknown as Record<string, string>;
  assert.deepEqual(serviceCauses(nullableAnnotation), []);

  const malformedStatus = service({ type: "LoadBalancer" }) as unknown as KubernetesObject;
  malformedStatus.status = "invalid" as unknown as Record<string, unknown>;
  assert.deepEqual(serviceStatusCauses(malformedStatus), []);
  assert.deepEqual(serviceStatusWarnings(malformedStatus), []);
});
