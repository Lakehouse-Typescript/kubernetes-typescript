import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { buildNetworkPolicyPlan, type NetworkPolicyPolicyState } from "../../src/node/network-policy-agent.js";

function namespace(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Namespace", metadata: { name, labels: { group: "shared" } } };
}

function pod(name: string, ns: string, app: string, ip: string, port: number, nodeName = "remote"): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: ns, uid: name, labels: { app } },
    spec: { nodeName, containers: [{ name: "main", ports: [{ name: "http", containerPort: port }] }] }, status: { podIP: ip } };
}

function policy(ns: string, spec: Record<string, unknown>): NetworkPolicyPolicyState {
  return { object: { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: "web", namespace: ns }, spec },
    namespace: ns, spec, policyTypes: new Set(["Ingress", "Egress"]) };
}

function chain(uid: string, direction: "Ingress" | "Egress"): string {
  const hash = createHash("sha256").update(uid).digest("hex").slice(0, 18).toUpperCase();
  return `KNP-${direction === "Ingress" ? "I" : "E"}-${hash}`;
}

test("named ingress ports follow each target and preserve peer and port order", () => {
  const namespaces = new Map(["red", "blue"].map((name) => [name, namespace(name)]));
  const targets = [pod("a", "red", "web", "10.0.0.1", 8080, "worker"),
    pod("b", "red", "web", "10.0.0.2", 9090, "worker"), pod("c", "red", "web", "10.0.0.3", 8080, "worker")];
  const peers = [pod("blue-client", "blue", "client", "10.0.0.4", 7000),
    pod("red-client", "red", "client", "10.0.0.5", 7001)];
  const rule = { from: [{ namespaceSelector: { matchLabels: { group: "shared" } },
    podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "http" }, { protocol: "UDP", port: 53 }] };
  const state = policy("red", { podSelector: { matchLabels: { app: "web" } }, ingress: [rule, rule] });
  const plan = buildNetworkPolicyPlan(4, [state], namespaces, [peers[0]!, targets[0]!, targets[1]!, peers[1]!, targets[2]!], [], "worker");
  for (const [name, port] of [["a", 8080], ["b", 9090], ["c", 8080]] as const) {
    assert.deepEqual(plan.chains.get(chain(name, "Ingress")), [
      "-m conntrack --ctstate ESTABLISHED,RELATED -j RETURN",
      `-s 10.0.0.4 -p tcp --dport ${port} -j RETURN`, `-s 10.0.0.5 -p tcp --dport ${port} -j RETURN`,
      "-s 10.0.0.4 -p udp --dport 53 -j RETURN", "-s 10.0.0.5 -p udp --dport 53 -j RETURN", "-j DROP",
    ]);
  }
});

test("shared rule objects resolve independently by policy namespace and direction", () => {
  const namespaces = new Map(["red", "blue"].map((name) => [name, namespace(name)]));
  const pods = [pod("red-web", "red", "web", "10.0.0.1", 8080, "worker"),
    pod("blue-web", "blue", "web", "10.0.0.2", 9090, "worker"),
    pod("red-client", "red", "client", "10.0.0.3", 7000), pod("blue-client", "blue", "client", "10.0.0.4", 7001)];
  const peer = { podSelector: { matchLabels: { app: "client" } } };
  const rule = { from: [peer], to: [peer], ports: [{ port: "http" }] };
  const spec = { podSelector: { matchLabels: { app: "web" } }, ingress: [rule], egress: [rule, { ports: [{ port: "http" }] }] };
  const states = [policy("red", spec), policy("blue", spec)];
  const plan = buildNetworkPolicyPlan(4, states, namespaces, pods, [], "worker");
  for (const [ns, targetPort, peerIp, peerPort] of [["red", 8080, "10.0.0.3", 7000], ["blue", 9090, "10.0.0.4", 7001]] as const) {
    assert.ok(plan.chains.get(chain(`${ns}-web`, "Ingress"))?.includes(`-s ${peerIp} -p tcp --dport ${targetPort} -j RETURN`));
    const egress = plan.chains.get(chain(`${ns}-web`, "Egress"))!;
    assert.ok(egress.includes(`-d ${peerIp} -p tcp --dport ${peerPort} -j RETURN`));
    assert.ok(egress.includes("-d 10.0.0.3 -p tcp --dport 7000 -j RETURN"));
    assert.ok(egress.includes("-d 10.0.0.4 -p tcp --dport 7001 -j RETURN"));
  }
  pods[2]!.metadata.labels = { app: "other" };
  const next = buildNetworkPolicyPlan(4, states, namespaces, pods, [], "worker");
  assert.ok(!next.chains.get(chain("red-web", "Ingress"))?.some((rule) => rule.includes("10.0.0.3")));
  assert.ok(next.chains.get(chain("blue-web", "Ingress"))?.some((rule) => rule.includes("10.0.0.4")));
});

test("selector expressions treat non-string labels as absent", () => {
  const namespaces = new Map([["red", namespace("red")]]);
  const target = pod("web", "red", "web", "10.0.0.1", 8080, "worker");
  const peer = pod("client", "red", "client", "10.0.0.2", 7000);
  peer.metadata.labels = { app: 42 } as unknown as Record<string, string>;
  const selector = (operator: string) => ({ matchExpressions: [{ key: "app", operator, values: ["client"] }] });
  const plan = (operator: string) => buildNetworkPolicyPlan(4, [policy("red", {
    podSelector: { matchLabels: { app: "web" } }, ingress: [{ from: [{ podSelector: selector(operator) }] }],
  })], namespaces, [target, peer], [], "worker");
  assert.deepEqual(plan("Exists").chains.get(chain("web", "Ingress")), [
    "-m conntrack --ctstate ESTABLISHED,RELATED -j RETURN", "-s 10.0.0.1 -j RETURN", "-j DROP",
  ]);
  assert.deepEqual(plan("DoesNotExist").chains.get(chain("web", "Ingress")), [
    "-m conntrack --ctstate ESTABLISHED,RELATED -j RETURN", "-s 10.0.0.2 -j RETURN", "-j DROP",
  ]);
});

test("rules beyond the plan cache budget still resolve for every target", () => {
  const namespaces = new Map([["red", namespace("red")]]);
  const pods = [pod("a", "red", "web", "10.0.0.1", 8080, "worker"),
    pod("b", "red", "web", "10.0.0.2", 9090, "worker"), pod("client", "red", "client", "10.0.0.3", 7000)];
  const empty = { from: [{ podSelector: { matchLabels: { app: "missing" } } }] };
  const rules = Array.from({ length: 1_030 }, () => ({ ...empty }));
  rules.push({ from: [{ podSelector: { matchLabels: { app: "client" } } }] });
  const state = policy("red", { podSelector: { matchLabels: { app: "web" } }, ingress: rules });
  const plan = buildNetworkPolicyPlan(4, [state], namespaces, pods, [], "worker");
  for (const uid of ["a", "b"]) assert.deepEqual(plan.chains.get(chain(uid, "Ingress")), [
    "-m conntrack --ctstate ESTABLISHED,RELATED -j RETURN", "-s 10.0.0.3 -j RETURN", "-j DROP",
  ]);
});
