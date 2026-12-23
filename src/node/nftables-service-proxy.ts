import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import {
  buildFamilyPlan, parseIpCidr, runCommand, ServiceHealthCheckServer,
  type FamilyPlan, type IpCidr, type IpFamily,
} from "./service-proxy.js";
import { assertNetfilterRules } from "./host-address.js";

const tableName = "kubernetes_typescript";
const chainPattern = "KTS-[A-Z0-9-]+";

interface NftState {
  exists: boolean;
  chains: Set<string>;
  sets: Set<string>;
}

interface NftPlan {
  chains: Map<string, string[]>;
  sets: Map<string, number>;
  bases: Map<string, string>;
}

function nftPlan(plan: FamilyPlan): NftPlan {
  const ip = plan.family === 4 ? "ip" : "ip6";
  const chains = new Map<string, string[]>();
  const sets = new Map<string, number>();
  const bases = new Map<string, string>([
    ["nat-prerouting", "type nat hook prerouting priority dstnat; policy accept;"],
    ["nat-output", "type nat hook output priority dstnat; policy accept;"],
    ["nat-postrouting", "type nat hook postrouting priority srcnat; policy accept;"],
    ["filter-input", "type filter hook input priority filter; policy accept;"],
    ["filter-forward", "type filter hook forward priority filter; policy accept;"],
    ["filter-output", "type filter hook output priority filter; policy accept;"],
  ]);
  for (const name of bases.keys()) chains.set(name, []);
  chains.set("nat-prerouting", ["jump n-KTS-SERVICES"]);
  chains.set("nat-output", ["jump n-KTS-SERVICES"]);
  chains.set("nat-postrouting", ["jump n-KTS-POSTROUTING"]);
  for (const name of ["filter-input", "filter-forward", "filter-output"]) {
    chains.set(name, ["jump f-KTS-SERVICES", "jump f-KTS-EXTERNAL-SERVICES"]);
  }
  for (const rules of plan.nat.values()) {
    for (const rule of rules) {
      const affinity = /^-m recent --name ([A-Z0-9]+) --rcheck --seconds (\d+) --reap -j /.exec(rule);
      if (affinity !== null) sets.set("aff-" + affinity[1], Number(affinity[2]));
    }
  }
  const translate = (rule: string, prefix: "n-" | "f-", chain: string): string => {
    let remaining = rule;
    const parts: string[] = [];
    let transport: string | undefined;
    const consume = (pattern: RegExp): RegExpExecArray | null => {
      const match = pattern.exec(remaining);
      if (match !== null) remaining = remaining.slice(match[0].length).trimStart();
      return match;
    };
    let match: RegExpExecArray | null;
    if ((match = consume(/^-s ([^ ]+)/)) !== null) parts.push(`${ip} saddr ${match[1]}`);
    if (consume(/^-m addrtype --dst-type LOCAL/) !== null) {
      parts.push("fib daddr type local", `${ip} daddr != ${plan.family === 4 ? "127.0.0.0/8" : "::1/128"}`);
    }
    if (consume(/^-m addrtype --src-type LOCAL/) !== null) parts.push("fib saddr type local");
    if ((match = consume(/^-d ([^ ]+)/)) !== null) parts.push(`${ip} daddr ${match[1]}`);
    if ((match = consume(/^-p (tcp|udp|sctp) --dport (\d+)/)) !== null) parts.push(`${match[1]} dport ${match[2]}`);
    else if ((match = consume(/^-p (tcp|udp|sctp)(?= |$)/)) !== null) {
      transport = match[1];
      parts.push(`meta l4proto ${transport}`);
    }
    if ((match = consume(/^-m recent --name ([A-Z0-9]+) --rcheck --seconds \d+ --reap/)) !== null) {
      parts.push(`${ip} saddr @aff-${match[1]}`);
    }
    if ((match = consume(/^-m recent --name ([A-Z0-9]+) --set$/)) !== null) {
      const name = "aff-" + match[1], timeout = sets.get(name);
      if (timeout === undefined) throw new Error("missing nftables affinity timeout");
      parts.push(`update @${name} { ${ip} saddr timeout ${timeout}s }`);
    }
    if ((match = consume(/^-m statistic --mode random --probability ([\d.]+)/)) !== null) {
      parts.push(`numgen random mod 1000000 < ${Math.round(Number(match[1]) * 1_000_000)}`);
    }
    if (consume(/^-m mark --mark 0x4000\/0x4000 -j MASQUERADE$/) !== null) parts.push("meta mark & 0x4000 == 0x4000 masquerade");
    else if (consume(/^-j MARK --or-mark 0x4000$/) !== null) parts.push("meta mark set meta mark | 0x4000");
    else if ((match = consume(/^-j DNAT --to-destination (\[[0-9a-fA-F:%.]+\]:\d+|[0-9.]+:\d+)$/)) !== null) {
      const protocol = plan.endpointProtocols.get(chain);
      if (protocol === undefined || transport !== undefined && transport !== protocol) throw new Error("invalid transport protocol for nftables destination");
      if (transport === undefined) parts.push(`meta l4proto ${protocol}`);
      parts.push(`dnat to ${match[1]}`);
    } else if (consume(/^-j REJECT$/) !== null) parts.push("reject");
    else if (consume(/^-j DROP$/) !== null) parts.push("drop");
    else if ((match = consume(new RegExp(`^-j (${chainPattern})$`))) !== null) parts.push(`jump ${prefix}${match[1]}`);
    if (remaining !== "" || parts.length === 0) throw new Error("unsupported service proxy rule: " + rule);
    return parts.join(" ");
  };
  for (const [prefix, source] of [["n-", plan.nat], ["f-", plan.filter]] as const) {
    for (const [name, rules] of source) {
      assertNetfilterRules(name, rules);
      const result: string[] = [];
      const serviceEntries = new Map<string, string>();
      const nodePortEntries = new Map<string, string>();
      for (const rule of rules) {
        const service = name === "KTS-SERVICES" && prefix === "n-"
          ? new RegExp(`^-d (.+)\\/(?:32|128) -p (tcp|udp|sctp) --dport (\\d+) -j (${chainPattern})$`).exec(rule) : null;
        const nodePort = name === "KTS-NODEPORTS" && prefix === "n-"
          ? new RegExp(`^-p (tcp|udp|sctp) --dport (\\d+) -j (${chainPattern})$`).exec(rule) : null;
        if (service !== null) {
          const key = `${service[1]} . ${service[2]} . ${service[3]}`;
          if (!serviceEntries.has(key)) serviceEntries.set(key, `jump n-${service[4]}`);
          continue;
        }
        if (nodePort !== null) {
          const key = `${nodePort[1]} . ${nodePort[2]}`;
          if (!nodePortEntries.has(key)) nodePortEntries.set(key, `jump n-${nodePort[3]}`);
          continue;
        }
        result.push(translate(rule, prefix, name));
      }
      if (serviceEntries.size > 0) {
        result.unshift(`${ip} daddr . meta l4proto . th dport vmap { ${[...serviceEntries].map(([key, value]) => `${key} : ${value}`).join(", ")} }`);
      }
      if (nodePortEntries.size > 0) {
        result.unshift(`meta l4proto . th dport vmap { ${[...nodePortEntries].map(([key, value]) => `${key} : ${value}`).join(", ")} }`);
      }
      chains.set(prefix + name, result);
    }
  }
  return { chains, sets, bases };
}

export function renderNftablesUpdate(plan: FamilyPlan, existing: NftState, retainedChains = new Set<string>()): string {
  const family = plan.family === 4 ? "ip" : "ip6";
  const table = `${family} ${tableName}`;
  if (!plan.active) return existing.exists ? `delete table ${table}\n` : "";
  const desired = nftPlan(plan);
  const commands = existing.exists ? [] : [`add table ${table}`];
  for (const name of existing.chains) commands.push(`flush chain ${table} ${name}`);
  for (const name of existing.chains) {
    if (!desired.chains.has(name) && !retainedChains.has(name)) commands.push(`delete chain ${table} ${name}`);
  }
  for (const name of existing.sets) if (!desired.sets.has(name)) commands.push(`delete set ${table} ${name}`);
  for (const [name, timeout] of desired.sets) {
    if (!existing.sets.has(name)) {
      const type = plan.family === 4 ? "ipv4_addr" : "ipv6_addr";
      commands.push(`add set ${table} ${name} { type ${type}; flags dynamic,timeout; timeout ${timeout}s; size 65536; }`);
    }
  }
  for (const name of desired.chains.keys()) {
    if (existing.chains.has(name)) continue;
    const base = desired.bases.get(name);
    commands.push(`add chain ${table} ${name}${base === undefined ? "" : ` { ${base} }`}`);
  }
  for (const [name, rules] of desired.chains) {
    for (const rule of rules) commands.push(`add rule ${table} ${name} ${rule}`);
  }
  return commands.join("\n") + "\n";
}

export interface LinuxNftablesServiceProxyOptions {
  nftBinary?: string;
  nodePortAddresses?: string[];
}

export class LinuxNftablesServiceProxyBackend {
  private readonly binary: string;
  private readonly configuredAddresses: IpCidr[] | undefined;
  private readonly healthChecks = new ServiceHealthCheckServer([]);
  private readonly staleChains = new Map<IpFamily, Map<string, number>>();

  constructor(options: LinuxNftablesServiceProxyOptions = {}) {
    this.binary = options.nftBinary ?? "nft";
    this.configuredAddresses = options.nodePortAddresses?.map((value) => {
      const address = parseIpCidr(value);
      if (address === undefined) throw new Error(`NodePort address ${JSON.stringify(value)} must be a valid IPv4 or IPv6 CIDR`);
      return address;
    });
  }

  async sync(
    services: KubernetesObject[], endpointSlices: KubernetesObject[], nodeName: string,
    nodeZone: string | undefined, signal: AbortSignal, nodeAddresses: string[] = [],
  ): Promise<void> {
    if (process.platform !== "linux") throw new Error("the nftables service proxy requires a Linux node");
    const primary = nodeAddresses.flatMap((address) => {
      const parsed = parseIpCidr(address + (address.includes(":") ? "/128" : "/32"));
      return parsed === undefined ? [] : [parsed];
    });
    const addresses = this.configuredAddresses ?? primary;
    const disabled = addresses.length === 0;
    this.healthChecks.setNodePortAddresses(addresses);
    try {
      for (const family of [4, 6] as const) {
        if (signal.aborted) return;
        const plan = buildFamilyPlan(family, services, endpointSlices, nodeName, nodeZone, addresses, disabled);
        const state = await this.readState(family, signal);
        const desired = plan.active ? nftPlan(plan).chains : new Map<string, string[]>();
        const stale = this.staleChains.get(family) ?? new Map<string, number>();
        const retained = new Set<string>();
        for (const name of stale.keys()) if (!state.chains.has(name) || desired.has(name)) stale.delete(name);
        if (plan.active) {
          for (const name of state.chains) {
            if (desired.has(name)) continue;
            const since = stale.get(name) ?? Date.now();
            stale.set(name, since);
            if (Date.now() - since < 60_000) retained.add(name);
          }
        }
        this.staleChains.set(family, stale);
        const script = renderNftablesUpdate(plan, state, retained);
        if (script !== "") await runCommand(this.binary, ["--file", "-"], { input: script, inputFromFile: true, signal });
      }
      if (signal.aborted) return;
      await this.healthChecks.sync(services, endpointSlices, nodeName);
      this.healthChecks.setProxyHealthy(true);
    } catch (error) {
      this.healthChecks.setProxyHealthy(false);
      throw error;
    }
  }

  private async readState(family: IpFamily, signal: AbortSignal): Promise<NftState> {
    const nftFamily = family === 4 ? "ip" : "ip6";
    const tables = JSON.parse(await runCommand(this.binary, ["--json", "list", "tables"], { signal })) as unknown;
    const entries = records(record(tables)?.nftables);
    const exists = entries.some((entry) => {
      const table = record(entry.table);
      return table?.family === nftFamily && table.name === tableName;
    });
    if (!exists) return { exists, chains: new Set(), sets: new Set() };
    const output = JSON.parse(await runCommand(this.binary, ["--json", "list", "table", nftFamily, tableName], { signal })) as unknown;
    const objects = records(record(output)?.nftables);
    const names = (kind: string): Set<string> => new Set(objects.flatMap((entry) => {
      const value = record(entry[kind]);
      return typeof value?.name === "string" ? [value.name] : [];
    }));
    return { exists, chains: names("chain"), sets: names("set") };
  }

  async stop(): Promise<void> {
    this.healthChecks.setProxyHealthy(false);
    await this.healthChecks.stop();
  }
}
