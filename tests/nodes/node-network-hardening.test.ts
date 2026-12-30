import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import {
  buildNetworkPolicyPlan, LinuxIptablesNetworkPolicyBackend, NetworkPolicyAgent, type NetworkPolicyPolicyState,
} from "../../src/node/network-policy-agent.js";
import type { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { LinuxNftablesNetworkPolicyBackend, renderNftNetworkPolicy } from "../../src/node/nftables-network-policy.js";
import { LinuxNftablesServiceProxyBackend, renderNftablesUpdate } from "../../src/node/nftables-service-proxy.js";
import { buildIpvsPlan } from "../../src/node/ipvs-service-proxy.js";
import { ipvsServiceKey } from "../../src/node/ipvs-netlink.js";
import {
  buildFamilyPlan, KubernetesServiceProxy, LinuxIptablesServiceProxyBackend, parseIpCidr, runCommand,
} from "../../src/node/service-proxy.js";

const hostileAddresses = [
  "1.2.3.4\n-A INPUT -j ACCEPT", "fe80::1%eth0 -j ACCEPT", "fe80::1%eth0\nCOMMIT\n*nat\n-F", "fe80::1%-j",
  "1.2.3.4/0", "1.2.3.4 ", "0x7f000001", "1.2.3.4;flush ruleset", "::1%\0",
];

function pod(name: string, ips: string[], nodeName = "n1"): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name, labels: { app: name } },
    spec: { nodeName, containers: [] }, status: { podIP: ips[0], podIPs: ips.map((ip) => ({ ip })) },
  };
}

const namespaces = new Map<string, KubernetesObject>([
  ["default", { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } }],
]);
const policySpec = {
  podSelector: { matchLabels: { app: "web" } }, policyTypes: ["Ingress", "Egress"],
  ingress: [{ from: [{ podSelector: {} }] }], egress: [{ to: [{ podSelector: {} }] }],
};
const policies: NetworkPolicyPolicyState[] = [{
  object: { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: "web", namespace: "default" }, spec: policySpec },
  namespace: "default", spec: policySpec, policyTypes: new Set(["Ingress", "Egress"]),
}];

async function fakeCommand(directory: string): Promise<{ binary: string; inputs(): Promise<{ args: string[]; input: string; stdin: string }[]> }> {
  const binary = join(directory, "command"), log = join(directory, "log");
  await writeFile(binary, `#!/usr/bin/env node
import { appendFileSync, fstatSync, readFileSync } from 'node:fs';
const kind = fstatSync(0);
const input = readFileSync(0, 'utf8');
const stdin = kind.isFile() ? 'file:' + (kind.mode & 0o777).toString(8) : kind.isFIFO() ? 'pipe' : 'socket';
appendFileSync(${JSON.stringify(log)}, JSON.stringify({ args: process.argv.slice(2), input, stdin }) + '\\n');
if (process.argv.includes('list')) console.log('{"nftables":[]}');
`, { mode: 0o755 });
  return { binary, inputs: async () => (await readFile(log, "utf8")).trim().split("\n")
    .map((line) => JSON.parse(line) as { args: string[]; input: string; stdin: string }) };
}

test("hostile Pod addresses never reach NetworkPolicy rules", async () => {
  const pods = [pod("web", ["10.0.0.1", "FD00:0:0:0::1"]), pod("peer", ["10.0.0.2", ...hostileAddresses], "n2")];
  for (const family of [4, 6] as const) {
    const plan = buildNetworkPolicyPlan(family, policies, namespaces, pods, ["192.0.2.1", ...hostileAddresses], "n1");
    const rules = [...plan.chains.values()].flat();
    assert.ok(rules.length > 0);
    for (const rule of rules) assert.match(rule, /^[-\w .,:/]+$/);
    assert.ok(rules.every((rule) => !/ACCEPT|COMMIT|flush|1\.2\.3\.4|fe80/.test(rule)));
    if (family === 6) assert.ok(rules.includes("-s fd00::1 -j RETURN"));
    renderNftNetworkPolicy(plan, false);
  }
  const directory = await mkdtemp(join(tmpdir(), "node-hardening-"));
  try {
    const { binary, inputs } = await fakeCommand(directory);
    await new LinuxIptablesNetworkPolicyBackend({
      iptablesSaveBinary: binary, iptablesRestoreBinary: binary, ip6tablesSaveBinary: binary, ip6tablesRestoreBinary: binary,
    }).sync(policies, namespaces, pods, [], "n1");
    const scripts = (await inputs()).map((call) => call.input).join("");
    assert.match(scripts, /-A KNP-IN -d 10\.0\.0\.1 -j KNP-I-/);
    assert.doesNotMatch(scripts, /ACCEPT|flush|nat|fe80/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("a selected Pod without a usable address does not start unprotected", async () => {
  const lists: Record<string, unknown[]> = {
    "/apis/networking.k8s.io/v1/networkpolicies": [policies[0]!.object], "/api/v1/namespaces": [...namespaces.values()],
  };
  const api = { list: (path: string) => Promise.resolve({ metadata: { resourceVersion: "1" }, items: lists[new URL(path, "http://localhost").pathname] ?? [] }) };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "n1", [], { backend: { sync: () => Promise.resolve() } });
  await agent.initialize(new AbortController().signal);
  await assert.rejects(agent.protectPod(pod("web", []), ["fe80::1%eth0"]), /no Pod IP/);
  await agent.protectPod(pod("web", []), ["10.0.0.1"]);
});

test("isolated IPv6 Pods keep neighbor discovery", () => {
  const plan = buildNetworkPolicyPlan(6, policies, namespaces, [pod("web", ["fd00::1"])], [], "n1");
  for (const chain of ["KNP-IN", "KNP-OUT", "KNP-FWD"]) {
    const rules = plan.chains.get(chain)!;
    assert.deepEqual(rules.slice(0, 2), ["135", "136"].map((type) => `-p ipv6-icmp -m icmp6 --icmpv6-type ${type} -j RETURN`));
    assert.ok(rules.slice(2).some((rule) => rule.startsWith("-d fd00::1 -j KNP-I-")));
  }
  const nft = renderNftNetworkPolicy(plan, false);
  assert.match(nft, /KNP-OUT icmpv6 type 135 return/);
  const checked = spawnSync("nft", ["--check", "--file", "-"], { input: nft, encoding: "utf8" });
  if (checked.error === undefined) assert.doesNotMatch(checked.stderr, /syntax error/);
  assert.ok(![...buildNetworkPolicyPlan(4, policies, namespaces, [pod("web", ["10.0.0.1"])], [], "n1").chains.values()].flat()
    .some((rule) => rule.includes("icmp")));
});

function service(name: string, spec: Record<string, unknown>, extra: Partial<KubernetesObject> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { name, namespace: "default", ...extra.metadata },
    spec: { ports: [{ port: 80, nodePort: spec.type === undefined ? undefined : 30_080 }], ...spec }, status: extra.status };
}

function slice(name: string, addresses: string[]): KubernetesObject {
  return { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", addressType: "IPv4",
    metadata: { name, namespace: "default", labels: { "kubernetes.io/service-name": name } },
    ports: [{ port: 8080 }], endpoints: addresses.map((address) => ({ addresses: [address], nodeName: "n1" })) };
}

test("hostile Service and endpoint addresses never reach proxy rules", () => {
  const web = service("web", { type: "LoadBalancer", clusterIPs: ["10.96.0.1", ...hostileAddresses], externalIPs: hostileAddresses,
    loadBalancerSourceRanges: [" 192.0.2.0/24 ", "fe80::1%eth0/64", "1.2.3.4/33\n-j ACCEPT", "::ffff:198.51.100.0/120"] },
  { status: { loadBalancer: { ingress: [{ ip: "203.0.113.1" }, ...hostileAddresses.map((ip) => ({ ip }))] } } });
  const slices = [slice("web", ["10.0.0.1", ...hostileAddresses])];
  for (const family of [4, 6] as const) {
    const plan = buildFamilyPlan(family, [web], slices, "n1", undefined, []);
    const rules = [...plan.nat.values(), ...plan.filter.values()].flat();
    for (const rule of rules) assert.match(rule, /^[-\w .,:/[\]]+$/);
    assert.ok(rules.every((rule) => !/ACCEPT|flush|fe80|1\.2\.3\.4/.test(rule)));
    if (family === 4) {
      assert.ok(rules.some((rule) => rule.startsWith("-s 192.0.2.0/24 -d 203.0.113.1/32")));
      assert.ok(rules.some((rule) => rule.startsWith("-s 198.51.100.0/24 -d 203.0.113.1/32")));
    }
    renderNftablesUpdate(plan, { exists: false, chains: new Set(), sets: new Set() });
  }
  assert.equal(parseIpCidr("::ffff:10.0.0.0/95"), undefined);
  const ipvs = buildIpvsPlan([web], slices, "n1", undefined, [], [], "rr");
  assert.deepEqual([...ipvs.services.values()].map((entry) => entry.service.address), ["10.96.0.1", "203.0.113.1"]);
  assert.deepEqual([...[...ipvs.services.values()][0]!.destinations.values()].map((entry) => entry.address), ["10.0.0.1"]);
});

test("node ports share one jump at the end of the service chain", () => {
  const services = Array.from({ length: 20 }, (_, index) => service(`web-${index}`, {
    type: "NodePort", clusterIP: `10.96.0.${index + 1}`, ports: [{ port: 80, nodePort: 30_000 + index }] }));
  const chain = buildFamilyPlan(4, services, services.map((item) => slice(item.metadata.name!, ["10.0.0.1"])), "n1", undefined, [])
    .nat.get("KTS-SERVICES")!;
  assert.equal(chain.filter((rule) => rule.endsWith("-j KTS-NODEPORTS")).length, 1);
  assert.ok(chain.at(-1)!.endsWith("-j KTS-NODEPORTS"));
});

test("nft reads its rules from an unlinked private file", async (context) => {
  if (process.platform !== "linux") return context.skip("nftables requires Linux");
  const directory = await mkdtemp(join(tmpdir(), "node-hardening-"));
  const previous = process.env.TMPDIR;
  try {
    const { binary, inputs } = await fakeCommand(directory);
    process.env.TMPDIR = directory;
    await new LinuxNftablesNetworkPolicyBackend(binary).sync(policies, namespaces, [pod("web", ["10.0.0.1"])], [], "n1");
    const proxy = new LinuxNftablesServiceProxyBackend({ nftBinary: binary });
    await proxy.sync([service("web", { clusterIP: "10.96.0.1" })], [slice("web", ["10.0.0.1"])], "n1", undefined, new AbortController().signal);
    await proxy.stop();
    const updates = (await inputs()).filter((call) => call.args[0] === "--file");
    assert.equal(updates.length, 2);
    for (const update of updates) {
      assert.deepEqual(update.args, ["--file", "-"]);
      assert.equal(update.stdin, "file:600");
      assert.match(update.input, /^add table ip kubernetes_typescript/);
    }
    assert.deepEqual((await readdir(directory)).sort(), ["command", "log"]);
  } finally {
    if (previous === undefined) delete process.env.TMPDIR; else process.env.TMPDIR = previous;
    await rm(directory, { recursive: true, force: true });
  }
  if (spawnSync("nft", ["--version"]).error !== undefined) return;
  await assert.rejects(runCommand("nft", ["--check", "--file", "-"], { input: "add nonsense\n", inputFromFile: true }),
    /syntax error|not permitted|Permission denied/);
});

test("one conflicting IPVS claim does not stop the other Services", () => {
  const victim = service("victim", { clusterIP: "10.96.0.1" }, { metadata: { creationTimestamp: "2026-01-02T00:00:00Z" } });
  const attacker = service("attacker", { clusterIP: "10.96.0.2", externalIPs: ["10.96.0.1", "192.0.2.1", "192.0.2.9"] },
    { metadata: { creationTimestamp: "2026-01-01T00:00:00Z" } });
  const other = service("other", { clusterIP: "10.96.0.3", externalIPs: ["192.0.2.1"] }, { metadata: { creationTimestamp: "2026-01-03T00:00:00Z" } });
  const key = (address: string) => ipvsServiceKey({ family: 4, address, port: 80, protocol: "tcp" });
  const plan = buildIpvsPlan([attacker, other, victim], [slice("victim", ["10.0.0.1"]), slice("attacker", ["10.0.0.2"]), slice("other", ["10.0.0.3"])],
    "n1", undefined, [], [], "rr", new Set([key("192.0.2.9")]));
  const target = (address: string) => [...plan.services.get(key(address))?.destinations.values() ?? []].map((entry) => entry.address);
  assert.deepEqual(target("10.96.0.1"), ["10.0.0.1"]);
  assert.deepEqual(target("192.0.2.1"), ["10.0.0.2"]);
  assert.deepEqual(target("10.96.0.3"), ["10.0.0.3"]);
  assert.equal(plan.services.has(key("192.0.2.9")), false);
  assert.equal(plan.conflicts.length, 3);
});

test("iptables scripts refuse a rule with a line break", async () => {
  const backend = new LinuxIptablesServiceProxyBackend({ iptablesSaveBinary: "true", iptablesRestoreBinary: "true" });
  const plan = buildFamilyPlan(4, [service("web", { clusterIP: "10.96.0.1" })], [], "n1", undefined, []);
  plan.filter.get("KTS-SERVICES")!.push("-j DROP\n-A INPUT -j ACCEPT");
  await assert.rejects(backend.syncPlans([plan], [], [], "n1", new AbortController().signal), /invalid netfilter rule/);
});

test("the service proxy applies a burst of events in one synchronization", { timeout: 20_000 }, async () => {
  const stop = new AbortController();
  const lists: string[] = [], syncs: { services: number; addresses: string[] }[] = [];
  const node = (address: string, resourceVersion: string, condition: string) => ({ apiVersion: "v1", kind: "Node",
    metadata: { name: "n1", resourceVersion }, status: { addresses: [{ type: "InternalIP", address }], conditions: [{ type: condition }] } });
  const api = {
    list: (path: string) => {
      lists.push(path);
      return Promise.resolve({ metadata: { resourceVersion: "1" }, items: new URL(path, "http://localhost").pathname.endsWith("services") ? [service("web-0", { clusterIP: "10.96.0.1" })] : [] });
    },
    get: () => Promise.resolve(node("192.0.2.1", "1", "Ready")),
    async *watch(path: string, _query: Record<string, string>, signal: AbortSignal) {
      if (path.endsWith("services")) {
        yield { type: "DELETED", object: service("web-0", {}) };
        for (let index = 1; index <= 500; index++) yield { type: "ADDED", object: service(`web-${index}`, {}, { metadata: { resourceVersion: String(index + 1) } }) };
      } else if (path.endsWith("nodes")) {
        yield { type: "MODIFIED", object: node("192.0.2.1", "2", "MemoryPressure") };
      }
      await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
    },
  };
  const proxy = new KubernetesServiceProxy(api as unknown as KubernetesApiClient, {
    sync: (services, _slices, _node, _zone, _signal, addresses = []) => {
      syncs.push({ services: services.length, addresses });
      return new Promise((resolve) => setTimeout(resolve, 5));
    },
  }, { nodeName: "n1", minSyncPeriodMs: 20 });
  const running = proxy.run(stop.signal);
  try {
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.deepEqual(syncs[0], { services: 1, addresses: ["192.0.2.1"] });
    assert.equal(syncs.at(-1)!.services, 500);
    assert.ok(syncs.length <= 3, `${syncs.length} synchronizations`);
    assert.equal(lists.length, 2);
  } finally { stop.abort(); await running; }
});
