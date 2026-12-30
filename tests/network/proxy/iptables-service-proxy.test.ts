import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { buildFamilyPlan, KubernetesServiceProxy, serviceExternalIps, serviceLoadBalancerIps } from "../../../src/node/service-proxy.js";

test("iptables mark targets use a value and mark matches use a mask", () => {
  const plan = buildFamilyPlan(4, [], [], "worker", undefined, []);
  const rules = [...plan.nat.values()].flat();
  assert.ok(rules.includes("-j MARK --or-mark 0x4000"));
  assert.ok(rules.includes("-m mark --mark 0x4000/0x4000 -j MASQUERADE"));
});

test("endpoint DNAT includes its transport protocol", () => {
  const service = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { clusterIP: "10.96.0.10", ports: [{ name: "http", port: 80, protocol: "TCP" }] } };
  const slice = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    addressType: "IPv4", ports: [{ name: "http", port: 8080, protocol: "TCP" }],
    endpoints: [{ addresses: ["10.244.0.2"], conditions: { ready: true } }] };
  const plan = buildFamilyPlan(4, [service], [slice], "worker", undefined, []);
  assert.ok([...plan.nat.values()].flat().includes("-p tcp -j DNAT --to-destination 10.244.0.2:8080"));
});

test("services assigned to another proxy are removed from the default routing plan", () => {
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { clusterIP: "10.96.0.10", ports: [{ name: "http", port: 80 }] } };
  const slice = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ name: "http", port: 8080 }], endpoints: [{ addresses: ["10.244.0.2"] }] };
  const hasRoute = (): boolean => [...buildFamilyPlan(4, [service], [slice], "worker", undefined, []).nat.values()]
    .flat().some((rule) => rule.includes("DNAT --to-destination"));
  assert.equal(hasRoute(), true);
  service.metadata = { ...service.metadata, labels: { "service.kubernetes.io/service-proxy-name": "other" } };
  assert.equal(hasRoute(), false);
  service.metadata.labels!["service.kubernetes.io/service-proxy-name"] = "";
  assert.equal(hasRoute(), false);
  delete service.metadata.labels!["service.kubernetes.io/service-proxy-name"];
  assert.equal(hasRoute(), true);
});

test("only assigned VIP-mode load balancer addresses are proxied", () => {
  const service = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { type: "LoadBalancer", loadBalancerIP: "192.0.2.1", externalIPs: ["192.0.2.2"] },
    status: { loadBalancer: { ingress: [{ ip: "192.0.2.3" }, { ip: "192.0.2.4", ipMode: "VIP" },
      { ip: "192.0.2.5", ipMode: "Proxy" }, { hostname: "example.test" }] } } };
  assert.deepEqual(serviceLoadBalancerIps(service), ["192.0.2.3", "192.0.2.4"]);
  assert.deepEqual(serviceExternalIps(service), ["192.0.2.2", "192.0.2.3", "192.0.2.4"]);
});

test("client affinity shares endpoint state across traffic policies and preserves it when ports reorder", () => {
  const service = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { type: "NodePort", clusterIP: "10.96.0.10", internalTrafficPolicy: "Local", sessionAffinity: "ClientIP",
      ports: [{ name: "http", port: 80, nodePort: 30080 }, { name: "metrics", port: 81, nodePort: 30081 }] } };
  const slice = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ name: "http", port: 8080 }, { name: "metrics", port: 8081 }],
    endpoints: [{ addresses: ["10.244.0.2"], nodeName: "worker" }] };
  const plan = () => buildFamilyPlan(4, [service], [slice], "worker", undefined, []);
  const initial = plan();
  const endpointChains = [...initial.nat.entries()].filter(([name]) => name.startsWith("KTS-SEP-"));
  assert.equal(endpointChains.length, 2);
  for (const [, rules] of endpointChains) {
    assert.equal(rules.filter((rule) => rule.endsWith(" --set")).length, 1);
    assert.equal(rules.filter((rule) => rule.includes("DNAT")).length, 1);
  }
  service.spec.ports.reverse();
  const reordered = plan();
  assert.deepEqual([...reordered.endpointProtocols.keys()].sort(), [...initial.endpointProtocols.keys()].sort());
});

test("the node watch uses the collection with a name selector", async () => {
  const controller = new AbortController();
  const watches: Array<{ path: string; query: Record<string, string> }> = [];
  let ready!: () => void;
  const started = new Promise<void>((resolve) => { ready = resolve; });
  const api = {
    list: async () => ({ items: [], metadata: { resourceVersion: "10" } }),
    get: async () => ({ metadata: { resourceVersion: "9" } }),
    async *watch(path: string, query: Record<string, string>, signal: AbortSignal) {
      watches.push({ path, query });
      if (watches.length === 3) ready();
      if (!signal.aborted) await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
      yield { type: "BOOKMARK", object: {} };
    },
  } as unknown as KubernetesApiClient;
  const proxy = new KubernetesServiceProxy(api, { sync: async () => undefined }, { nodeName: "worker" });
  const running = proxy.run(controller.signal);
  try {
    await started;
    assert.deepEqual(watches.find((watch) => watch.path === "/api/v1/nodes"), {
      path: "/api/v1/nodes", query: { resourceVersion: "9", fieldSelector: "metadata.name=worker" },
    });
  } finally {
    controller.abort();
    await running;
  }
});
