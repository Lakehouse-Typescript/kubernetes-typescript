import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import {
  buildNetworkPolicyPlan, LinuxIptablesNetworkPolicyBackend, type NetworkPolicyPolicyState,
} from "../../../src/node/network-policy-agent.js";
import { createLinuxNetworkPolicyBackend, LinuxNftablesNetworkPolicyBackend, renderNftNetworkPolicy } from "../../../src/node/nftables-network-policy.js";

const namespace: KubernetesObject = { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } };
const namespaces = new Map([["default", namespace]]);
const pod = (name: string, ip: string): KubernetesObject => ({
  apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name, labels: { app: name } },
  spec: { nodeName: "n1", containers: [{ name: "main", ports: [{ name: "web", containerPort: 8080 }] }] },
  status: { podIP: ip, podIPs: [{ ip }, { ip: name === "web" ? "fd00::1" : "fd00::2" }] },
});
const pods = [pod("web", "10.0.0.1"), pod("client", "10.0.0.2")];
const policy: KubernetesObject = {
  apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: "web", namespace: "default" },
  spec: { podSelector: { matchLabels: { app: "web" } }, policyTypes: ["Ingress", "Egress"],
    ingress: [{ from: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "web" }] }],
    egress: [{ to: [{ ipBlock: { cidr: "192.0.2.0/24", except: ["192.0.2.128/25"] } }],
      ports: [{ protocol: "SCTP", port: 1000, endPort: 1005 }] }, { ports: [{ protocol: "UDP" }] }] },
};
const policies: NetworkPolicyPolicyState[] = [{ object: policy, namespace: "default",
  spec: policy.spec as Record<string, unknown>, policyTypes: new Set(["Ingress", "Egress"]) }];

test("nftables renders the shared policy plan for both address families", () => {
  const v4 = renderNftNetworkPolicy(buildNetworkPolicyPlan(4, policies, namespaces, pods, ["192.0.2.1"], "n1"), false);
  const v6 = renderNftNetworkPolicy(buildNetworkPolicyPlan(6, policies, namespaces, pods, ["2001:db8::1"], "n1"), false);
  assert.match(v4, /type filter hook forward priority -5/);
  assert.match(v4, /ip saddr 10\.0\.0\.2 tcp dport 8080 return/);
  assert.match(v4, /ip daddr 192\.0\.2\.0\/25 sctp dport 1000-1005 return/);
  assert.match(v4, /meta l4proto udp return/);
  assert.match(v4, /ct state \{ established, related \} return/);
  assert.match(v4, /ip saddr 192\.0\.2\.1 return/);
  assert.match(v4, /drop/);
  assert.match(v6, /ip6 saddr fd00::2 tcp dport 8080 return/);
  assert.match(v6, /ip6 daddr 2001:db8::1 return/);
  assert.doesNotMatch(v6, /192\.0\.2/);
  assert.equal(renderNftNetworkPolicy({ family: 4, chains: new Map() }, true),
    "delete table ip kubernetes_typescript_policy\n");
  const parsed = spawnSync("nft", ["--check", "--file", "-"], { input: v4 + v6, encoding: "utf8" });
  if ((parsed.error as NodeJS.ErrnoException | undefined)?.code !== "ENOENT") {
    assert.doesNotMatch(parsed.stderr, /syntax error/);
    if (parsed.status !== 0) assert.match(parsed.stderr, /Operation not permitted|Permission denied/);
  }
});

test("nftables migration installs policy before removing the previous backend", async () => {
  const directory = await mkdtemp(join(tmpdir(), "nft-policy-"));
  const binary = join(directory, "command"), log = join(directory, "log");
  try {
    await writeFile(binary, `#!/usr/bin/env node
import { appendFileSync } from 'node:fs';
let input = ''; for await (const chunk of process.stdin) input += chunk;
appendFileSync(${JSON.stringify(log)}, JSON.stringify({ args: process.argv.slice(2), input }) + '\\n');
if (process.argv.includes('list')) console.log('{"nftables":[]}');
else if (process.argv.includes('--table')) console.log(':KNP-IN - [0:0]\\n-A INPUT -m comment --comment KNP-HOOK-IN -j KNP-IN');
`, { mode: 0o755 });
    const backend = createLinuxNetworkPolicyBackend("nftables", {
      nftBinary: binary, iptablesSaveBinary: binary, iptablesRestoreBinary: binary,
      ip6tablesSaveBinary: binary, ip6tablesRestoreBinary: binary,
    });
    await backend.sync(policies, namespaces, pods, [], "n1");
    const calls = (await readFile(log, "utf8")).trim().split("\n").map((line) =>
      JSON.parse(line) as { args: string[]; input: string });
    assert.deepEqual(calls[0]?.args, ["--json", "list", "tables"]);
    assert.match(calls[1]?.input ?? "", /add table ip kubernetes_typescript_policy/);
    assert.deepEqual(calls[2]?.args, ["--table", "filter"]);
    assert.match(calls[3]?.input ?? "", /-D INPUT/);
    await backend.sync(policies, namespaces, pods, [], "n1");
    const later = (await readFile(log, "utf8")).trim().split("\n").slice(calls.length);
    assert.equal(later.length, 2);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("named egress ports target all non-host-network Pods and cleanup tolerates missing binaries", async () => {
  const directory = await mkdtemp(join(tmpdir(), "network-policy-missing-binary-"));
  const missing = join(directory, "missing-command");
  try {
    const hostNetworkPod = { ...pod("host", "10.0.0.3"), spec: { hostNetwork: true, containers: [] } };
    const egressPolicy: NetworkPolicyPolicyState = {
      object: { ...policy, spec: { podSelector: { matchLabels: { app: "web" } }, policyTypes: ["Egress"],
        egress: [{ ports: [{ port: "web" }] }] } },
      namespace: "default",
      spec: { podSelector: { matchLabels: { app: "web" } }, policyTypes: ["Egress"], egress: [{ ports: [{ port: "web" }] }] },
      policyTypes: new Set(["Egress"]),
    };
    const plan = buildNetworkPolicyPlan(4, [egressPolicy], namespaces, [...pods, hostNetworkPod], [], "n1");
    const rules = [...plan.chains.values()].flat();
    assert.ok(rules.some((rule) => rule.includes("-d 10.0.0.2 -p tcp --dport 8080")));
    assert.ok(rules.every((rule) => !rule.includes("10.0.0.3")));

    await new LinuxNftablesNetworkPolicyBackend(missing).clearIfAvailable();
    await new LinuxIptablesNetworkPolicyBackend({ iptablesSaveBinary: missing, ip6tablesSaveBinary: missing })
      .sync([], namespaces, [], [], "n1");
  } finally { await rm(directory, { recursive: true, force: true }); }
});
