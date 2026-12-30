import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { buildNetworkPolicyPlan, LinuxIptablesNetworkPolicyBackend, type NetfilterPlan, type NetworkPolicyPolicyState } from "../../src/node/network-policy-agent.js";
import { shareNetworkPolicyChains } from "../../src/node/network-policy-chains.js";
import { LinuxNftablesNetworkPolicyBackend } from "../../src/node/nftables-network-policy.js";

function expanded(plan: NetfilterPlan): Map<string, string[][]> {
  return new Map(["KNP-IN", "KNP-OUT", "KNP-FWD"].map((name) => [name, (plan.chains.get(name) ?? []).map((rule) => {
    const match = /^(.* -j )(KNP-[IE]-[A-F0-9]{18})$/.exec(rule);
    return match === null ? [rule] : [match[1] + "POLICY", ...(plan.chains.get(match[2]!) ?? [])];
  })]));
}

test("identical policy chains share rules while named ports and directions remain distinct", () => {
  const namespace: KubernetesObject = { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } };
  const pod = (name: string, port: number, local = true): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name, namespace: "default", uid: name, labels: { app: local ? "web" : "client" } },
    spec: { nodeName: local ? "worker" : "remote", containers: [{ name: "app", ports: [{ name: "http", containerPort: port }] }] },
    status: { podIP: `10.0.0.${name === "a" ? 1 : name === "b" ? 2 : name === "c" ? 3 : 4}`,
      podIPs: [{ ip: `fd00::${name === "a" ? 1 : name === "b" ? 2 : name === "c" ? 3 : 4}` }] } });
  const pods = [pod("a", 8080), pod("b", 9090), pod("c", 8080), pod("client", 7000, false)];
  const spec = { podSelector: { matchLabels: { app: "web" } },
    ingress: [{ from: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "http" }] }],
    egress: [{ to: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: 80 }] }] };
  const policy: NetworkPolicyPolicyState = { object: { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
    metadata: { name: "web", namespace: "default" } }, namespace: "default", spec, policyTypes: new Set(["Ingress", "Egress"]) };
  for (const family of [4, 6] as const) {
    const build = (items: KubernetesObject[]) => buildNetworkPolicyPlan(family, [policy], new Map([["default", namespace]]), items, [], "worker");
    const original = build(pods), copy = structuredClone(original), shared = shareNetworkPolicyChains(original);
    assert.deepEqual(original, copy);
    assert.equal(original.chains.size, 9);
    assert.equal(shared.chains.size, 6);
    assert.deepEqual(expanded(shared), expanded(original));
    const reordered = shareNetworkPolicyChains(build([...pods].reverse()));
    for (const name of shared.chains.keys()) if (/^KNP-[IE]-/.test(name)) assert.ok(reordered.chains.has(name));
  }
});

test("large chains retain their original names and rules", () => {
  const a = "KNP-I-000000000000000001", b = "KNP-I-000000000000000002";
  const rules = ["x".repeat(4_194_305)];
  const plan: NetfilterPlan = { family: 4, chains: new Map([[a, rules], [b, rules],
    ["KNP-IN", [`-d 10.0.0.1 -j ${a}`, `-d 10.0.0.2 -j ${b}`]]]) };
  assert.equal(shareNetworkPolicyChains(plan), plan);
});

test("matching rule samples preserve differences in the remaining rules", () => {
  const name = (index: number): string => `KNP-I-${String(index).padStart(18, "0")}`;
  const rules = (value: string): string[] => ["a", "b", "c", value, "e", "f", "g", "h", "i", "j"];
  const plan: NetfilterPlan = { family: 4, chains: new Map([
    [name(1), rules("one")], [name(2), rules("two")], [name(3), rules("two")], [name(4), rules("one")],
    ["KNP-IN", [1, 2, 3, 4].map((index) => `-d 10.0.0.${index} -j ${name(index)}`)],
  ]) };
  const shared = shareNetworkPolicyChains(plan);
  assert.ok(shared.chains.has(name(1)));
  assert.ok(shared.chains.has(name(2)));
  assert.equal(shared.chains.has(name(3)), false);
  assert.equal(shared.chains.has(name(4)), false);
  assert.deepEqual(expanded(shared), expanded(plan));
});

test("chain sharing rewrites jump targets and preserves rules without jumps", () => {
  const first = "KNP-I-000000000000000001", second = "KNP-I-000000000000000002";
  const plan: NetfilterPlan = { family: 4, chains: new Map([
    [second, ["shared rule"]], [first, ["shared rule"]],
    ["KNP-IN", [`-A KNP-IN -j ${second}`, "-A KNP-IN -m comment --comment keep"]],
  ]) };
  const shared = shareNetworkPolicyChains(plan);
  assert.equal(shared.chains.has(second), false);
  assert.deepEqual(shared.chains.get("KNP-IN"), [
    `-A KNP-IN -j ${first}`, "-A KNP-IN -m comment --comment keep",
  ]);
});

test("signature size limits leave later identical chains independent", () => {
  const name = (index: number): string => `KNP-I-${String(index).padStart(18, "0")}`;
  const chains = new Map<string, string[]>();
  for (let index = 1; index <= 360; index++) {
    chains.set(name(index), ["x".repeat(3_996) + String(index).padStart(4, "0")]);
  }
  const repeatedRules = ["x".repeat(3_996) + "pair"];
  const firstRepeated = name(361), secondRepeated = name(362);
  chains.set(firstRepeated, repeatedRules);
  chains.set(secondRepeated, repeatedRules);
  const plan: NetfilterPlan = { family: 4, chains };

  const shared = shareNetworkPolicyChains(plan);

  assert.equal(shared.chains.has(firstRepeated), true);
  assert.equal(shared.chains.has(secondRepeated), true);
});

test("both Linux backends install one chain for identical Pod rules", { skip: process.platform !== "linux" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "policy-chains-"));
  const save = join(directory, "save"), restore = join(directory, "restore"), nft = join(directory, "nft");
  const iptablesOutput = join(directory, "iptables-output"), nftOutput = join(directory, "nft-output");
  try {
    await writeFile(save, "#!/bin/sh\nprintf '%s\\n' '*filter' 'COMMIT'\n", { mode: 0o755 });
    await writeFile(restore, `#!/bin/sh\ncat > '${iptablesOutput}'\n`, { mode: 0o755 });
    await writeFile(nft, `#!/bin/sh\nif [ "$1" = "--json" ]; then printf '%s' '{"nftables":[]}'; else cat > '${nftOutput}'; fi\n`, { mode: 0o755 });
    const namespace: KubernetesObject = { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } };
    const pods: KubernetesObject[] = [1, 2].map((index) => ({ apiVersion: "v1", kind: "Pod",
      metadata: { name: `pod-${index}`, namespace: "default", uid: `pod-${index}` },
      spec: { nodeName: "worker" }, status: { podIP: `10.0.0.${index}` } }));
    const spec = { podSelector: {}, ingress: [] };
    const policy: NetworkPolicyPolicyState = { object: { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
      metadata: { name: "deny", namespace: "default" } }, namespace: "default", spec, policyTypes: new Set(["Ingress"]) };
    const namespaces = new Map([["default", namespace]]);
    await new LinuxIptablesNetworkPolicyBackend({ iptablesSaveBinary: save, iptablesRestoreBinary: restore,
      ip6tablesSaveBinary: save, ip6tablesRestoreBinary: restore }).sync([policy], namespaces, pods, [], "worker");
    await new LinuxNftablesNetworkPolicyBackend(nft).sync([policy], namespaces, pods, [], "worker");
    const iptables = await readFile(iptablesOutput, "utf8"), nftables = await readFile(nftOutput, "utf8");
    const jumps = [...iptables.matchAll(/-A KNP-IN -d 10\.0\.0\.[12] -j (KNP-I-[A-F0-9]{18})/g)].map((match) => match[1]);
    assert.equal(jumps.length, 2);
    assert.equal(jumps[0], jumps[1]);
    assert.equal([...iptables.matchAll(/^:KNP-I-[A-F0-9]{18} /gm)].length, 1);
    assert.equal([...nftables.matchAll(/add chain ip kubernetes_typescript_policy KNP-I-[A-F0-9]{18}\n/g)].length, 1);
    assert.equal([...nftables.matchAll(/KNP-IN ip daddr 10\.0\.0\.[12] jump KNP-I-[A-F0-9]{18}\n/g)].length, 2);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
