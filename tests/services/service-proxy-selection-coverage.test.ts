import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import {
  addressMatchesCidr,
  endpointSetsForPort,
  indexEndpointSlices,
  parseIpCidr,
  serviceClusterIps,
  serviceExternalIps,
  serviceLoadBalancerIps,
  serviceUsesDefaultProxy,
  topologyPreferredTargets,
  trafficPolicyTargets,
} from "../../src/node/service-proxy.js";

test("Service proxy CIDRs validate both address families and match network prefixes", () => {
  assert.equal(parseIpCidr("invalid"), undefined);
  assert.equal(parseIpCidr("10.0.0.1/33"), undefined);
  assert.equal(parseIpCidr("fd00::1/129"), undefined);
  const ipv4 = parseIpCidr("10.0.0.1/24")!;
  const ipv6 = parseIpCidr("fd00::1/64")!;
  assert.equal(addressMatchesCidr("10.0.0.99", ipv4), true);
  assert.equal(addressMatchesCidr("10.0.1.1", ipv4), false);
  assert.equal(addressMatchesCidr("fd00::2", ipv4), false);
  assert.equal(addressMatchesCidr("not-an-address", ipv4), false);
  assert.equal(addressMatchesCidr("fd00::1234", ipv6), true);
  assert.equal(addressMatchesCidr("fd01::1", ipv6), false);
  assert.equal(addressMatchesCidr("10.0.0.1", { family: 4, cidr: "invalid", prefix: 24 }), false);
});

test("Service IP helpers filter malformed values and preserve first-seen order", () => {
  const service = {
    apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "ns" },
    spec: { clusterIPs: ["10.96.0.1", "None", "invalid", "fd00::1", "10.96.0.1"],
      externalIPs: ["192.0.2.1", "not-an-ip", "192.0.2.1"] },
    status: { loadBalancer: { ingress: [
      { ip: "192.0.2.2" }, { ip: "192.0.2.3", ipMode: "VIP" },
      { ip: "192.0.2.4", ipMode: "Proxy" }, { ip: "invalid" }, {}, null,
    ] } },
  } as unknown as KubernetesObject;
  assert.deepEqual(serviceClusterIps(service), ["10.96.0.1", "fd00::1"]);
  assert.deepEqual(serviceExternalIps(service), ["192.0.2.1", "192.0.2.2", "192.0.2.3"]);
  assert.deepEqual(serviceLoadBalancerIps({ ...service, status: undefined }), []);
  assert.deepEqual(serviceClusterIps({ ...service, spec: { clusterIPs: [], clusterIP: "10.96.0.2" } }), ["10.96.0.2"]);
  assert.deepEqual(serviceClusterIps({ ...service, spec: { clusterIPs: [], clusterIP: "None" } }), []);
  assert.equal(serviceUsesDefaultProxy({ ...service, metadata: { name: "web", namespace: "ns" } }), true);
  assert.equal(serviceUsesDefaultProxy({ ...service, metadata: { name: "web", namespace: "ns", labels: {
    "service.kubernetes.io/service-proxy-name": "",
  } } }), false);
});

test("EndpointSlice indexing and target selection retain ready, serving, and terminating states", () => {
  const slice = (name: string, serviceName: string | undefined, namespace: string | undefined, fields: Record<string, unknown> = {}) => ({
    apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name, ...(namespace === undefined ? {} : { namespace }), labels: serviceName === undefined
      ? {} : { "kubernetes.io/service-name": serviceName } },
    ...fields,
  }) as KubernetesObject;
  const indexed = indexEndpointSlices([
    slice("missing-namespace", "web", undefined),
    slice("missing-service", undefined, "ns"),
    slice("web-a", "web", "ns"),
    slice("web-b", "web", "ns"),
  ]);
  assert.equal(indexed.size, 1);
  assert.equal(indexed.get("ns/web")?.length, 2);

  const sets = endpointSetsForPort({ name: "http", protocol: "TCP" }, 4, [
    slice("wrong-port", "web", "ns", { ports: [
      { name: "other", port: 8080 }, { name: "http", protocol: "UDP", port: 8081 },
      { name: "http", port: 0 }, { name: "http", port: "8080" },
    ], endpoints: [{ addresses: ["10.0.0.8"] }] }),
    slice("valid", "web", "ns", { ports: [{ name: "http", port: 8080 }], endpoints: [
      { addresses: [], targetRef: { uid: "empty" } },
      { addresses: ["fd00::1"], targetRef: { uid: "wrong-family" } },
      { addresses: ["10.0.0.1"], nodeName: "worker", zone: "zone-a", hints: {
        forZones: [{ name: "zone-a" }, {}, { name: "" }], forNodes: [{ name: "worker" }],
      }, conditions: { ready: true, serving: true } },
      { addresses: ["10.0.0.1"], conditions: { terminating: true, ready: false, serving: true } },
      { addresses: ["10.0.0.2"], conditions: { terminating: true, ready: false, serving: true } },
      { addresses: ["10.0.0.3"], conditions: { ready: false, serving: false } },
    ] }),
    slice("malformed", "web", "ns", { ports: "invalid", endpoints: "invalid" }),
  ]);
  assert.deepEqual(sets.ready.map((endpoint) => endpoint.address), ["10.0.0.1"]);
  assert.deepEqual(sets.serving.map((endpoint) => endpoint.address), ["10.0.0.1", "10.0.0.2"]);
  assert.deepEqual(sets.terminatingServing.map((endpoint) => endpoint.address), ["10.0.0.2"]);
  assert.deepEqual(sets.ready[0], { address: "10.0.0.1", port: 8080, nodeName: "worker", zone: "zone-a",
    topologyHints: ["zone-a"], nodeHints: ["worker"] });
});

test("Service topology preferences fall back when hints are incomplete or unmatched", () => {
  const local = { address: "10.0.0.1", port: 80, nodeName: "worker", nodeHints: ["worker"], topologyHints: ["zone-a"] };
  const remote = { address: "10.0.0.2", port: 80, nodeName: "other", nodeHints: ["other"], topologyHints: ["zone-b"] };
  const partial = { address: "10.0.0.3", port: 80, nodeName: "other" };
  const empty: typeof local[] = [];
  assert.equal(topologyPreferredTargets(empty, "worker", "zone-a"), empty);
  assert.deepEqual(topologyPreferredTargets([local, remote], "missing", "zone-a"), [local]);
  assert.deepEqual(topologyPreferredTargets([local, remote], "missing", undefined), [local, remote]);
  assert.deepEqual(topologyPreferredTargets([local, partial], "worker", "zone-a"), [local, partial]);
  assert.deepEqual(trafficPolicyTargets({ ready: [local], serving: [local, remote], terminatingServing: [remote] }, "worker", "zone-a"),
    { cluster: [local], local: [local] });
  assert.deepEqual(trafficPolicyTargets({ ready: [], serving: [local], terminatingServing: [local, remote] }, "missing", undefined),
    { cluster: [local, remote], local: [] });
});
