import { isIP } from "node:net";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import {
  buildNetworkPolicyPlan, LinuxIptablesNetworkPolicyBackend, type NetfilterPlan,
  type NetworkPolicyBackend, type NetworkPolicyAgentOptions, type NetworkPolicyPolicyState,
} from "./network-policy-agent.js";
import { runCommand } from "./service-proxy.js";
import { shareNetworkPolicyChains } from "./network-policy-chains.js";

const tableName = "kubernetes_typescript_policy";
const hooks = [
  ["input", "KNP-IN"], ["output", "KNP-OUT"], ["forward", "KNP-FWD"],
] as const;

function nftRule(rule: string, family: 4 | 6): string {
  const tokens = rule.split(" ");
  const parts: string[] = [];
  const ip = family === 4 ? "ip" : "ip6";
  let index = 0;
  const take = (): string => {
    const value = tokens[index++];
    if (value === undefined || value === "") throw new Error("incomplete NetworkPolicy rule");
    return value;
  };
  while (index < tokens.length) {
    const token = take();
    if (token === "-s" || token === "-d") {
      const address = take();
      const [host, prefix, extra] = address.split("/");
      const max = family === 4 ? 32 : 128;
      if (host === undefined || isIP(host) !== family || host.includes("%") || extra !== undefined ||
        (prefix !== undefined && (!/^\d+$/.test(prefix) || Number(prefix) > max))) {
        throw new Error("invalid NetworkPolicy address");
      }
      parts.push(`${ip} ${token === "-s" ? "saddr" : "daddr"} ${address}`);
    } else if (token === "-p") {
      const protocol = take();
      if (protocol === "ipv6-icmp" && family === 6) {
        if (take() !== "-m" || take() !== "icmp6" || take() !== "--icmpv6-type") throw new Error("invalid NetworkPolicy ICMPv6 match");
        const type = take();
        if (type !== "135" && type !== "136") throw new Error("invalid NetworkPolicy ICMPv6 type");
        parts.push(`icmpv6 type ${type}`);
        continue;
      }
      if (!["tcp", "udp", "sctp"].includes(protocol)) throw new Error("invalid NetworkPolicy protocol");
      if (tokens[index] === "--dport") {
        index++;
        const port = take();
        const match = /^(\d+)(?::(\d+))?$/.exec(port);
        if (match === null || Number(match[1]) < 1 || Number(match[1]) > 65_535 ||
          (match[2] !== undefined && (Number(match[2]) < Number(match[1]) || Number(match[2]) > 65_535))) {
          throw new Error("invalid NetworkPolicy port");
        }
        parts.push(`${protocol} dport ${port.replace(":", "-")}`);
      } else {
        parts.push(`meta l4proto ${protocol}`);
      }
    } else if (token === "-m" && take() === "conntrack") {
      if (take() !== "--ctstate" || take() !== "ESTABLISHED,RELATED") throw new Error("invalid NetworkPolicy connection state");
      parts.push("ct state { established, related }");
    } else if (token === "-j") {
      const target = take();
      if (index !== tokens.length) throw new Error("invalid NetworkPolicy verdict");
      if (target === "RETURN" || target === "DROP") parts.push(target.toLowerCase());
      else if (/^KNP-(?:IN|OUT|FWD|[IE]-[A-F0-9]{18})$/.test(target)) parts.push(`jump ${target}`);
      else throw new Error("invalid NetworkPolicy target");
    } else {
      throw new Error("unsupported NetworkPolicy rule: " + rule);
    }
  }
  return parts.join(" ");
}

export function renderNftNetworkPolicy(plan: NetfilterPlan, exists: boolean): string {
  const family = plan.family === 4 ? "ip" : "ip6";
  const table = `${family} ${tableName}`;
  const commands: string[] = exists ? [`delete table ${table}`] : [];
  if (plan.chains.size === 0) return commands.length === 0 ? "" : commands.join("\n") + "\n";
  commands.push(`add table ${table}`);
  for (const [hook] of hooks) {
    commands.push(`add chain ${table} hook-${hook} { type filter hook ${hook} priority -5; policy accept; }`);
  }
  for (const name of plan.chains.keys()) {
    if (!/^KNP-(?:IN|OUT|FWD|[IE]-[A-F0-9]{18})$/.test(name)) throw new Error("invalid NetworkPolicy chain");
    commands.push(`add chain ${table} ${name}`);
  }
  for (const [hook, target] of hooks) commands.push(`add rule ${table} hook-${hook} jump ${target}`);
  for (const [name, rules] of plan.chains) {
    for (const rule of rules) commands.push(`add rule ${table} ${name} ${nftRule(rule, plan.family)}`);
  }
  return commands.join("\n") + "\n";
}

export class LinuxNftablesNetworkPolicyBackend implements NetworkPolicyBackend {
  readonly podProjection = "network-policy" as const;
  constructor(private readonly binary = "nft") {}

  async sync(
    policies: NetworkPolicyPolicyState[], namespaces: Map<string, KubernetesObject>, pods: KubernetesObject[],
    nodeAddresses: string[], nodeName: string,
  ): Promise<void> {
    if (process.platform !== "linux") throw new Error("the nftables NetworkPolicy backend requires Linux");
    const plans = ([4, 6] as const).map((family) =>
      shareNetworkPolicyChains(buildNetworkPolicyPlan(family, policies, namespaces, pods, nodeAddresses, nodeName)));
    const output = JSON.parse(await runCommand(this.binary, ["--json", "list", "tables"])) as unknown;
    const tables = records(record(output)?.nftables).flatMap((entry) => {
      const table = record(entry.table);
      return table?.name === tableName && (table.family === "ip" || table.family === "ip6") ? [table.family] : [];
    });
    const script = plans.map((plan) => renderNftNetworkPolicy(plan, tables.includes(plan.family === 4 ? "ip" : "ip6"))).join("");
    if (script !== "") await runCommand(this.binary, ["--file", "-"], { input: script, inputFromFile: true });
  }

  async clearIfAvailable(): Promise<void> {
    let output: unknown;
    try {
      output = JSON.parse(await runCommand(this.binary, ["--json", "list", "tables"])) as unknown;
    } catch (error) {
      if (error instanceof Error && (error.name === "MissingBinaryError" || /Operation not supported/.test(error.message))) return;
      throw error;
    }
    const families = records(record(output)?.nftables).flatMap((entry) => {
      const table = record(entry.table);
      return table?.name === tableName && (table.family === "ip" || table.family === "ip6") ? [table.family] : [];
    });
    if (families.length === 0) return;
    const script = families.map((family) => `delete table ${family} ${tableName}\n`).join("");
    await runCommand(this.binary, ["--file", "-"], { input: script, inputFromFile: true });
  }
}

export type NetworkPolicyMode = "iptables" | "nftables";

export function createLinuxNetworkPolicyBackend(
  mode: NetworkPolicyMode, options: NetworkPolicyAgentOptions & { nftBinary?: string },
): NetworkPolicyBackend {
  const iptables = new LinuxIptablesNetworkPolicyBackend(options);
  const nftables = new LinuxNftablesNetworkPolicyBackend(options.nftBinary);
  const selected = mode === "nftables" ? nftables : iptables;
  let migrated = false;
  return {
    podProjection: selected.podProjection,
    async sync(policies, namespaces, pods, addresses, nodeName) {
      await selected.sync(policies, namespaces, pods, addresses, nodeName);
      if (migrated) return;
      if (mode === "nftables") await iptables.sync([], new Map(), [], [], nodeName);
      else await nftables.clearIfAvailable();
      migrated = true;
    },
  };
}
