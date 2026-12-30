import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { buildNetworkPolicyPlan, NetworkPolicyAgent, type NetworkPolicyBackend, type NetworkPolicyPolicyState } from "../../src/node/network-policy-agent.js";
import type { KubernetesApiClient, KubernetesList } from "../../src/node/kubernetes-api-client.js";

function namespace(name: string, labels: Record<string, string> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Namespace", metadata: { name, labels } };
}

function pod(
  name: string,
  namespaceName: string | undefined,
  uid: string,
  labels: Record<string, string>,
  ip: string,
  options: { nodeName?: string; hostNetwork?: boolean; port?: number } = {},
): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, namespace: namespaceName, uid, labels },
    spec: {
      nodeName: options.nodeName ?? "worker",
      hostNetwork: options.hostNetwork,
      containers: [{ name: "main", ports: options.port === undefined ? [] : [{ name: "http", containerPort: options.port }] }],
    },
    status: { podIP: ip },
  };
}

function policy(spec: Record<string, unknown>, namespaceName = "default", types: Array<"Ingress" | "Egress"> = ["Ingress"]): NetworkPolicyPolicyState {
  const object: KubernetesObject = {
    apiVersion: "networking.k8s.io/v1",
    kind: "NetworkPolicy",
    metadata: { name: "web", namespace: namespaceName, uid: "web-policy" },
    spec,
  };
  return { object, namespace: namespaceName, spec, policyTypes: new Set(types) };
}

function build(
  policies: NetworkPolicyPolicyState[],
  pods: KubernetesObject[],
  namespaces: Map<string, KubernetesObject>,
  family: 4 | 6 = 4,
  nodeAddresses: string[] = [],
) {
  return buildNetworkPolicyPlan(family, policies, namespaces, pods, nodeAddresses, "worker");
}

function chain(uid: string, direction: "Ingress" | "Egress"): string {
  const hash = createHash("sha256").update(uid).digest("hex").slice(0, 18).toUpperCase();
  return `KNP-${direction === "Ingress" ? "I" : "E"}-${hash}`;
}

test("selector failures and negative expression matches keep peers out of ingress chains", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1");
  const peer = pod("client", "default", "client", { app: "client" }, "10.0.0.2");
  const namespaces = new Map([["default", namespace("default")]]);
  assert.throws(() => build([
    policy({ podSelector: null, ingress: [] }),
  ], [target], namespaces), /label selector must be an object/);
  const unnamedPolicy: NetworkPolicyPolicyState = {
    object: { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { namespace: "default" }, spec: {} },
    namespace: "default",
    spec: {},
    policyTypes: new Set(["Ingress"]),
  };
  assert.throws(() => build([unnamedPolicy], [target], namespaces), /requires spec.podSelector/);

  for (const expression of [
    { key: "missing", operator: "In", values: ["client"] },
    { key: "app", operator: "NotIn", values: ["client"] },
  ]) {
    const plan = build([policy({
      podSelector: { matchLabels: { app: "web" } },
      ingress: [{ from: [{ podSelector: { matchExpressions: [expression] } }] }],
    })], [target, peer], namespaces);
    const rules = plan.chains.get(chain("web", "Ingress")) ?? [];
    assert.equal(rules.some((rule) => rule.includes("10.0.0.2")), false);
  }
});

test("egress IPBlocks use destination matches and tolerate omitted exceptions", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1");
  const plan = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    egress: [{ to: [{ ipBlock: { cidr: "192.0.2.0/30" } }] }],
  }, "default", ["Egress"])], [target], new Map([["default", namespace("default")]]));
  assert.ok(plan.chains.get(chain("web", "Egress"))?.includes("-d 192.0.2.0/30 -j RETURN"));
});

test("numeric port ranges and family-specific IPBlocks preserve their direction", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1");
  const namespaces = new Map([["default", namespace("default")]]);
  const ranged = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [{ ports: [{ protocol: "UDP" }, { port: 80, endPort: 90 }] }],
  })], [target], namespaces, 4, ["192.0.2.10", "2001:db8::10"]);
  const ingress = ranged.chains.get(chain("web", "Ingress")) ?? [];
  assert.ok(ingress.includes("-p udp -j RETURN"));
  assert.ok(ingress.includes("-p tcp --dport 80:90 -j RETURN"));
  assert.ok(ingress.includes("-s 192.0.2.10 -j RETURN"));
  assert.equal(ingress.some((rule) => rule.includes("2001:db8::10")), false);

  const egress = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    egress: [{}],
  }, "default", ["Egress"])], [target], namespaces, 4, ["192.0.2.10"]);
  assert.ok(egress.chains.get(chain("web", "Egress"))?.includes("-d 192.0.2.10 -j RETURN"));

  const ipv6Target = pod("v6", "default", "v6", { app: "web" }, "fd00::1");
  const familyMismatch = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [{ from: [{ ipBlock: { cidr: "192.0.2.0/24" } }] }],
  })], [ipv6Target], namespaces, 6);
  assert.deepEqual(familyMismatch.chains.get(chain("v6", "Ingress")), [
    "-m conntrack --ctstate ESTABLISHED,RELATED -j RETURN", "-j DROP",
  ]);
});

test("namespace peers filter host-network Pods and apply the default namespace", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1");
  const defaultPeer = pod("default-client", undefined, "default-client", { app: "client" }, "10.0.0.2");
  const selectedPeer = pod("selected-client", "selected", "selected-client", { app: "client" }, "10.0.0.3");
  const unrelatedPeer = pod("unrelated", "other", "unrelated", { app: "client" }, "10.0.0.4");
  const hostPeer = pod("host", "default", "host", { app: "client" }, "10.0.0.5", { hostNetwork: true });
  const namespaces = new Map([
    ["default", namespace("default", { group: "selected" })],
    ["selected", namespace("selected", { group: "selected" })],
    ["other", namespace("other", { group: "other" })],
  ]);
  const plan = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [{
      from: [{
        namespaceSelector: { matchLabels: { group: "selected" } },
        podSelector: { matchLabels: { app: "client" } },
      }],
    }],
  })], [target, defaultPeer, selectedPeer, unrelatedPeer, hostPeer], namespaces);
  const rules = plan.chains.get(chain("web", "Ingress")) ?? [];
  assert.ok(rules.includes("-s 10.0.0.2 -j RETURN"));
  assert.ok(rules.includes("-s 10.0.0.3 -j RETURN"));
  assert.equal(rules.some((rule) => rule.includes("10.0.0.4") || rule.includes("10.0.0.5")), false);
});

test("a single selected namespace with no peer Pods resolves to an empty match list", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1");
  const namespaces = new Map([
    ["default", namespace("default", { group: "target" })],
    ["peer", namespace("peer", { group: "peer" })],
  ]);
  const plan = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [{ from: [{ namespaceSelector: { matchLabels: { group: "peer" } } }] }],
  })], [target], namespaces);
  assert.deepEqual(plan.chains.get(chain("web", "Ingress")), [
    "-m conntrack --ctstate ESTABLISHED,RELATED -j RETURN", "-j DROP",
  ]);
});

test("namespace-scoped peer lookup defaults Pods without a namespace", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1");
  const peer = pod("client", undefined, "client", { app: "client" }, "10.0.0.2");
  const namespaces = new Map([["default", namespace("default", { group: "selected" })]]);
  const plan = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [{ from: [{
      namespaceSelector: { matchLabels: { group: "selected" } },
      podSelector: { matchLabels: { app: "client" } },
    }] }],
  })], [target, peer], namespaces);
  assert.ok(plan.chains.get(chain("web", "Ingress"))?.includes("-s 10.0.0.2 -j RETURN"));
});

test("IPBlock exclusions sort equal starts and invalid addresses are ignored", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1");
  const plan = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [{ from: [{ ipBlock: { cidr: "10.0.0.0/29", except: ["10.0.0.2/32", "10.0.0.2/31"] } }] }],
  })], [target], new Map([["default", namespace("default")]]), 4, ["not-an-ip"]);
  const rules = plan.chains.get(chain("web", "Ingress")) ?? [];
  assert.ok(rules.includes("-s 10.0.0.0/31 -j RETURN"));
  assert.ok(rules.includes("-s 10.0.0.4/30 -j RETURN"));
  assert.equal(rules.some((rule) => rule.includes("not-an-ip")), false);

  const invalidTarget = pod("bad", "default", "bad", { app: "web" }, "invalid-address");
  assert.equal(build([policy({ podSelector: {} })], [invalidTarget], new Map([["default", namespace("default")]])).chains.size, 0);
});

test("malformed named port values are rejected and IPBlock named egress has no Pod target", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1", { port: 8080 });
  const namespaces = new Map([["default", namespace("default")]]);
  assert.throws(() => build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [{ ports: [{ port: {} }] }],
  })], [target], namespaces), /port must be a number or string/);

  const plan = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    egress: [{ to: [{ ipBlock: { cidr: "192.0.2.0/30" } }], ports: [{ port: "http" }] }],
  }, "default", ["Egress"])], [target], namespaces);
  const egress = [...plan.chains].find(([name]) => name.startsWith("KNP-E-"))?.[1] ?? [];
  assert.equal(egress.some((rule) => rule.includes("192.0.2.0/30")), false);
});

test("egress named ports tolerate peer Pods without a spec", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1");
  const peer = { ...pod("client", "default", "client", { app: "client" }, "10.0.0.2"), spec: undefined };
  const plan = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    egress: [{ to: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "http" }] }],
  }, "default", ["Egress"])], [target, peer], new Map([["default", namespace("default")]]));
  const rules = plan.chains.get(chain("web", "Egress")) ?? [];
  assert.equal(rules.some((rule) => rule.includes("--dport")), false);
});

test("named ingress rules beyond the rule cache continue to match", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1", { port: 8080 });
  const peer = pod("client", "default", "client", { app: "client" }, "10.0.0.2");
  const rules = Array.from({ length: 1_026 }, () => ({
    from: [{ podSelector: { matchLabels: { app: "client" } } }],
    ports: [{ port: "http" }],
  }));
  const plan = build([policy({ podSelector: { matchLabels: { app: "web" } }, ingress: rules })],
    [target, peer], new Map([["default", namespace("default")]]));
  assert.ok(plan.chains.get(chain("web", "Ingress"))?.includes("-s 10.0.0.2 -p tcp --dport 8080 -j RETURN"));
});

test("NetworkPolicy initialization skips Pods without names and requires list revisions", async () => {
  const snapshots = new Map<string, KubernetesList<KubernetesObject>>([
    ["/apis/networking.k8s.io/v1/networkpolicies", { metadata: { resourceVersion: "1" }, items: [] }],
    ["/api/v1/namespaces", { metadata: { resourceVersion: "2" }, items: [] }],
    ["/api/v1/pods", { metadata: { resourceVersion: "3" }, items: [{
      apiVersion: "v1", kind: "Pod", metadata: { namespace: "default" },
    }] }],
  ]);
  let observedPods: KubernetesObject[] = [];
  const api = { async list(path: string) { const result = snapshots.get(new URL(path, "http://localhost").pathname); assert.ok(result); return result; } };
  const backend: NetworkPolicyBackend = { async sync(_policies, _namespaces, pods) { observedPods = pods; } };
  await new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend }).initialize(new AbortController().signal);
  assert.deepEqual(observedPods, []);

  const incomplete = { async list() { return { items: [] }; } };
  await assert.rejects(new NetworkPolicyAgent(incomplete as unknown as KubernetesApiClient, "worker", [], { backend })
    .initialize(new AbortController().signal), /missing its resource version/);
});

test("NetworkPolicy agent can use the default backend with an empty snapshot", { skip: process.platform !== "linux" }, async () => {
  const api = { async list() { return { metadata: { resourceVersion: "1" }, items: [] }; } };
  await new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", []).initialize(new AbortController().signal);
});

test("named port rules reject malformed later entries after entering the named-port path", () => {
  const target = pod("web", "default", "web", { app: "web" }, "10.0.0.1", { port: 8080 });
  const peer = pod("client", "default", "client", { app: "client" }, "10.0.0.2");
  assert.throws(() => build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [{ from: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "http" }, null] }],
  })], [target, peer], new Map([["default", namespace("default")]])), /port must be an object/);
});

test("ingress named-port plans cache repeated targets and remain complete past cache capacity", () => {
  const namespaceValue = namespace("default");
  const peer = pod("client", "default", "client", { app: "client" }, "192.0.2.1");
  const targets = Array.from({ length: 2_050 }, (_, index) => pod(
    `web-${index}`,
    "default",
    `web-${index}`,
    { app: "web" },
    `10.0.${Math.floor(index / 255)}.${index % 255 + 1}`,
    { port: index === 2_049 ? 1 : index + 1 },
  ));
  const sharedRule = { from: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "http" }] };
  const plan = build([policy({
    podSelector: { matchLabels: { app: "web" } },
    ingress: [sharedRule, sharedRule],
  })], [peer, ...targets], new Map([["default", namespaceValue]]));
  assert.equal(plan.chains.size, targets.length + 3);
  for (const index of [0, 1, 1_024, 1_025, 2_049]) {
    assert.ok(plan.chains.get(chain(`web-${index}`, "Ingress"))?.some((rule) => rule.includes("-s 192.0.2.1 -p tcp --dport")));
  }
});
