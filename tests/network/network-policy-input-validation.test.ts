import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { buildNetworkPolicyPlan, ipBlockAllowedCidrs, NetworkPolicyAgent, type NetworkPolicyBackend } from "../../src/node/network-policy-agent.js";
import type { KubernetesApiClient, KubernetesList } from "../../src/node/kubernetes-api-client.js";

const target: KubernetesObject = {
  apiVersion: "v1",
  kind: "Pod",
  metadata: { name: "target", namespace: "default", uid: "target-uid", labels: { app: "target" } },
  spec: { nodeName: "worker", containers: [{ name: "app", ports: [{ name: "http", containerPort: 8080 }] }] },
  status: { podIP: "10.0.0.1" },
};

const peer: KubernetesObject = {
  apiVersion: "v1",
  kind: "Pod",
  metadata: { name: "peer", namespace: "default", uid: "peer-uid", labels: { app: "client" } },
  spec: { nodeName: "worker", containers: [{ name: "client", ports: [{ name: "client", containerPort: 9090 }] }] },
  status: { podIP: "10.0.0.2", podIPs: [{ ip: "fd00::2" }] },
};

const defaultNamespace: KubernetesObject = {
  apiVersion: "v1", kind: "Namespace", metadata: { name: "default", labels: { environment: "prod" } },
};

function plan(
  spec: Record<string, unknown>,
  options: {
    pods?: KubernetesObject[];
    namespaces?: Map<string, KubernetesObject>;
    family?: 4 | 6;
    policyTypes?: Array<"Ingress" | "Egress">;
  } = {},
) {
  const object: KubernetesObject = {
    apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
    metadata: { name: "test", namespace: "default", uid: "policy-uid" }, spec,
  };
  return buildNetworkPolicyPlan(
    options.family ?? 4,
    [{ object, namespace: "default", spec, policyTypes: new Set(options.policyTypes ?? ["Ingress"]) }],
    options.namespaces ?? new Map([["default", defaultNamespace]]),
    options.pods ?? [target, peer],
    [],
    "worker",
  );
}

function ingress(rule: unknown, selector: unknown = { matchLabels: { app: "target" } }) {
  return plan({ podSelector: selector, ingress: [rule] });
}

test("NetworkPolicy selectors support label requirements and namespace matching", () => {
  const expressions = [
    { key: "environment", operator: "In", values: ["prod"] },
    { key: "environment", operator: "NotIn", values: ["test"] },
    { key: "environment", operator: "Exists" },
    { key: "missing", operator: "DoesNotExist" },
  ];
  const matching = ingress({
    from: [{
      namespaceSelector: { matchExpressions: expressions },
      podSelector: { matchExpressions: [{ key: "app", operator: "In", values: ["client", 1] }] },
    }],
  });
  assert.ok([...matching.chains.values()].flat().includes("-s 10.0.0.2 -j RETURN"));

  const excluded = ingress({ from: [{ namespaceSelector: { matchLabels: { environment: "test" } } }] });
  assert.ok(![...excluded.chains.values()].flat().includes("-s 10.0.0.2 -j RETURN"));
  const absentLabel = ingress({ from: [{ podSelector: { matchExpressions: [{ key: "app", operator: "NotIn", values: ["client"] }] } }] });
  assert.ok(![...absentLabel.chains.values()].flat().includes("-s 10.0.0.2 -j RETURN"));
  assert.throws(() => ingress({ from: [{ podSelector: { matchLabels: null } }] }), /matchLabels must be an object/);
  assert.throws(() => ingress({ from: [{ podSelector: { matchExpressions: {} } }] }), /matchExpressions must be an array/);
  assert.throws(() => ingress({ from: [{ podSelector: { matchExpressions: [{ operator: "Exists" }] } }] }), /require a key and operator/);
  assert.throws(() => ingress({ from: [{ podSelector: { matchExpressions: [{ key: "app", operator: "Equals" }] } }] }), /unsupported NetworkPolicy selector operator/);
  assert.throws(() => ingress({ from: [{}] }), /requires an IPBlock or selector/);
  assert.throws(() => plan({ ingress: [] }), /requires spec.podSelector/);
});

test("NetworkPolicy rejects malformed peers, rules, and ports", () => {
  const invalid = [
    [{ from: {} }, /from must be an array/],
    [{ ports: {} }, /ports must be an array/],
    [{ from: [null] }, /peer must be an object/],
    [{ from: [{ ipBlock: { cidr: "bad" } }] }, /CIDR .* is invalid/],
    [{ from: [{ ipBlock: {} }] }, /IPBlock requires a CIDR/],
    [{ from: [{ ipBlock: { cidr: "10.0.0.0/24", except: "10.0.0.0/25" } }] }, /except must be an array/],
    [{ from: [{ ipBlock: { cidr: "10.0.0.0/24", except: [4] } }] }, /exceptions must be CIDR strings/],
    [{ from: [{ ipBlock: { cidr: "10.0.0.0/24", except: ["10.0.1.0/24"] } }] }, /outside its CIDR/],
    [{ from: [{ ipBlock: { cidr: "10.0.0.0/24" }, podSelector: {} }] }, /cannot be combined/],
    [{ ports: [null] }, /port must be an object/],
    [{ ports: [{ protocol: "ICMP", port: 80 }] }, /unsupported NetworkPolicy port protocol/],
    [{ ports: [{ port: 0 }] }, /numeric port must be between/],
    [{ ports: [{ endPort: 90 }] }, /endPort requires a numeric port/],
    [{ ports: [{ port: 80, endPort: 79 }] }, /endPort must be an integer/],
    [{ ports: [{ port: 80, endPort: "90" }] }, /endPort must be an integer/],
    [{ ports: [{ port: "http", endPort: 90 }] }, /named ports cannot have endPort/],
  ] as const;
  for (const [rule, message] of invalid) assert.throws(() => ingress(rule), message);
  assert.throws(() => plan({ podSelector: { matchLabels: { app: "target" } }, ingress: {} }), /ingress must be an array/);
  assert.throws(() => plan({ podSelector: { matchLabels: { app: "target" } }, egress: {} }, {
    pods: [{ ...target, metadata: { ...target.metadata, labels: { app: "target" } } }],
    policyTypes: ["Egress"],
  }), /egress must be an array/);
});

test("NetworkPolicy IPBlock exclusions merge ranges and retain both address families", () => {
  assert.deepEqual(ipBlockAllowedCidrs("192.0.2.0/29", []), ["192.0.2.0/29"]);
  assert.deepEqual(ipBlockAllowedCidrs("192.0.2.0/29", ["192.0.2.4/32", "192.0.2.2/32", "192.0.2.3/32"]), [
    "192.0.2.0/31", "192.0.2.5/32", "192.0.2.6/31",
  ]);
  assert.deepEqual(ipBlockAllowedCidrs("192.0.2.0/29", ["192.0.2.0/29"]), []);
  assert.deepEqual(ipBlockAllowedCidrs("::/0", []), ["0:0:0:0:0:0:0:0/0"]);
  assert.throws(() => ipBlockAllowedCidrs("192.0.2.0/24", ["192.0.2.0/23"]), /outside its CIDR/);
  const v6 = plan({
    podSelector: { matchLabels: { app: "target" } },
    ingress: [{ from: [{ ipBlock: { cidr: "2001:db8::/32", except: ["2001:db8:1::/48"] } }] }],
  }, { family: 6, pods: [{ ...target, status: { podIP: "fd00::1", podIPs: [{ ip: "fd00::1" }] } }, peer] });
  assert.ok([...v6.chains.values()].flat().some((rule) => rule.includes("2001:db8:2:0:0:0:0:0/47")));
});

test("NetworkPolicy planner skips unprotected Pods and supports policy rule defaults", () => {
  const noPolicies = plan({ podSelector: { matchLabels: { app: "target" } } }, { policyTypes: [] });
  assert.deepEqual(noPolicies.chains, new Map());
  for (const skipped of [
    { ...target, spec: { ...target.spec, nodeName: "other" } },
    { ...target, spec: { ...target.spec, hostNetwork: true } },
    { ...target, metadata: { ...target.metadata, uid: undefined } },
    { ...target, status: {} },
  ]) {
    const value = plan({ podSelector: { matchLabels: { app: "target" } } }, { pods: [skipped] });
    assert.deepEqual(value.chains, new Map());
  }

  const noRules = ingress({});
  assert.ok([...noRules.chains.values()].flat().includes("-j RETURN"));
  const namedPortWithoutPod = ingress({ ports: [{ port: "unknown" }] });
  assert.ok(![...namedPortWithoutPod.chains.values()].flat().some((rule) => rule.includes("--dport")));
  const invalidRule = { podSelector: { matchLabels: { app: "target" } }, ingress: [null] };
  assert.throws(() => plan(invalidRule), /ingress rule must be an object/);
});

test("NetworkPolicy initialization derives policy types from policy contents", async () => {
  async function initializePolicy(spec: Record<string, unknown>): Promise<string[][]> {
    const snapshots = new Map<string, KubernetesList>([
      ["/apis/networking.k8s.io/v1/networkpolicies", { metadata: { resourceVersion: "1" }, items: [{
        apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: "test", namespace: "default" }, spec,
      }] }],
      ["/api/v1/namespaces", { metadata: { resourceVersion: "2" }, items: [defaultNamespace] }],
      ["/api/v1/pods", { metadata: { resourceVersion: "3" }, items: [] }],
    ]);
    const api = { async list(path: string) { const snapshot = snapshots.get(new URL(path, "http://localhost").pathname); assert.ok(snapshot); return snapshot; } };
    const seen: string[][] = [];
    const backend: NetworkPolicyBackend = { async sync(policies) { seen.push([...(policies[0]?.policyTypes ?? [])]); } };
    await new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend }).initialize(new AbortController().signal);
    return seen;
  }

  assert.deepEqual(await initializePolicy({ podSelector: {} }), [["Ingress"]]);
  assert.deepEqual(await initializePolicy({ podSelector: {}, policyTypes: [], egress: [{}] }), [["Ingress", "Egress"]]);
  await assert.rejects(initializePolicy({ podSelector: {}, policyTypes: "Ingress" }), /policyTypes must be an array/);
  await assert.rejects(initializePolicy({ podSelector: {}, policyTypes: ["Unknown"] }), /unsupported NetworkPolicy policy type/);
});
