import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, unlink, writeFile } from "node:fs/promises";
import { release } from "node:os";
import { join } from "node:path";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import {
  IpvsNetlink, IpvsNetlinkError, ipvsDestinationKey, ipvsServiceKey,
  type IpvsDestination, type IpvsProtocol, type IpvsService,
} from "./ipvs-netlink.js";
import {
  addressMatchesCidr, buildFamilyPlan, endpointSetsForPort, indexEndpointSlices, ipAddressNumber, ipFamily,
  LinuxIptablesServiceProxyBackend, parseIpCidr, runCommand, serviceClusterIps, serviceExternalIps,
  serviceLoadBalancerIps, serviceUsesDefaultProxy, trafficPolicyTargets, type EndpointTarget, type FamilyPlan,
  type IpCidr, type IpFamily, type LinuxIptablesServiceProxyOptions,
} from "./service-proxy.js";

const device = "kts-ipvs0";
const deviceOwner = "kubernetes-typescript-ipvs";
const servicesChain = "KTS-SERVICES";
const nodePortsChain = "KTS-NODEPORTS";
const postroutingChain = "KTS-POSTROUTING";
const masqueradeChain = "KTS-MARK-MASQ";
const externalFilterChain = "KTS-EXTERNAL-SERVICES";
const mark = "0x4000";

export interface LinuxIpvsServiceProxyOptions extends LinuxIptablesServiceProxyOptions {
  ipBinary?: string;
  pythonBinary?: string;
  modprobeBinary?: string;
  stateDirectory?: string;
  scheduler?: string;
  strictArp?: boolean;
}

interface DesiredService {
  service: IpvsService;
  destinations: Map<string, IpvsDestination>;
  bind: boolean;
}

interface InterfaceAddress {
  device: string;
  address: string;
  family: IpFamily;
  scope?: string;
  kind?: string;
  alias?: string;
}

interface DesiredPlan {
  services: Map<string, DesiredService>;
  plans: FamilyPlan[];
  conflicts: string[];
}

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function addressKey(address: string): string {
  const parsed = ipAddressNumber(address);
  if (parsed === undefined) throw new Error("Invalid IP address: " + address);
  return parsed.family + "/" + parsed.value.toString(16);
}

function cidr(address: string, family: IpFamily): string {
  return address + (family === 4 ? "/32" : "/128");
}

function portMatch(address: string, family: IpFamily, protocol: IpvsProtocol, port: number): string {
  return "-d " + cidr(address, family) + " -p " + protocol + " --dport " + port;
}

function affinity(service: KubernetesObject): { flags: number; timeout: number } {
  const spec = record(service.spec) ?? {};
  if (spec.sessionAffinity !== "ClientIP") return { flags: 0, timeout: 0 };
  const timeout = record(record(spec.sessionAffinityConfig)?.clientIP)?.timeoutSeconds;
  return { flags: 1, timeout: typeof timeout === "number" && Number.isInteger(timeout) && timeout > 0 && timeout <= 86_400 ? timeout : 10_800 };
}

function emptyPlan(family: IpFamily): FamilyPlan {
  return {
    family, active: false, endpointProtocols: new Map(),
    nat: new Map([
      [servicesChain, []], [nodePortsChain, []],
      [postroutingChain, ["-m mark --mark " + mark + "/" + mark + " -j MASQUERADE"]],
      [masqueradeChain, ["-j MARK --or-mark " + mark]],
    ]),
    filter: new Map([[servicesChain, []], [externalFilterChain, []]]),
  };
}

const knownRules = new WeakMap<string[], Set<string>>();

function addRule(chains: Map<string, string[]>, chain: string, rule: string): void {
  const rules = chains.get(chain);
  if (rules === undefined) throw new Error("Missing IPVS netfilter chain " + chain);
  let known = knownRules.get(rules);
  if (known === undefined) { known = new Set(rules); knownRules.set(rules, known); }
  if (known.has(rule)) return;
  known.add(rule);
  rules.push(rule);
}

function dispatchers(plan: FamilyPlan): Map<string, string> {
  const result = new Map<string, string>();
  for (const rule of plan.nat.get(servicesChain) ?? []) {
    const match = /^(.+) -j (KTS-SVC-[A-Z0-9]+)$/.exec(rule);
    if (match !== null && !result.has(match[1]!)) result.set(match[1]!, match[2]!);
  }
  return result;
}

function copyDispatcher(source: FamilyPlan, destination: FamilyPlan, root: string | undefined): string | undefined {
  if (root === undefined) return undefined;
  const copy = (chain: string): void => {
    if (destination.nat.has(chain)) return;
    const rules = source.nat.get(chain);
    if (rules === undefined) throw new Error("Missing IPVS fallback chain " + chain);
    destination.nat.set(chain, [...rules]);
    for (const entry of rules) {
      const child = /(?:^| )-j (KTS-(?:SVC|SEP)-[A-Z0-9]+)$/.exec(entry)?.[1];
      if (child !== undefined) copy(child);
    }
  };
  copy(root);
  return root;
}

function serviceAge(service: KubernetesObject): string {
  return [stringValue(service.metadata.creationTimestamp) ?? "", service.metadata.namespace ?? "", service.metadata.name ?? ""].join("/");
}

// The kernel holds one virtual service per address, protocol and port, while
// any Service may name any external address. A second claim is reported and
// skipped so that it cannot stop the other Services from being programmed.
// ClusterIPs always win, then the oldest Service.
export function buildIpvsPlan(
  services: KubernetesObject[], slices: KubernetesObject[], nodeName: string, nodeZone: string | undefined,
  nodeAddresses: InterfaceAddress[], nodePortAddresses: IpCidr[], scheduler: string, foreign: ReadonlySet<string> = new Set(),
): DesiredPlan {
  const desired = new Map<string, DesiredService>();
  const conflicts: string[] = [];
  const ages = new Map(services.map((service) => [service, serviceAge(service)]));
  const ordered = [...ages.keys()].sort((left, right) => ages.get(left)! < ages.get(right)! ? -1 : 1);
  const clusterClaims = new Map<string, KubernetesObject>();
  for (const service of ordered) {
    if (!serviceUsesDefaultProxy(service) || service.spec?.type === "ExternalName") continue;
    for (const address of serviceClusterIps(service)) {
      const key = addressKey(address);
      if (!clusterClaims.has(key)) clusterClaims.set(key, service);
    }
  }
  const plans = ([4, 6] as const).map(emptyPlan);
  const slicesByService = indexEndpointSlices(slices);
  const clusterPolicyServices = services.map((service) => ({
    ...service, spec: { ...(record(service.spec) ?? {}), internalTrafficPolicy: "Cluster", externalTrafficPolicy: "Cluster" },
  }));
  const clusterPlans = new Map<IpFamily, { plan: FamilyPlan; roots: Map<string, string> }>();

  for (const object of ordered) {
    const spec = record(object.spec) ?? {};
    if (!serviceUsesDefaultProxy(object) || spec.type === "ExternalName") continue;
    const key = String(object.metadata.namespace ?? "") + "/" + String(object.metadata.name ?? "");
    const serviceSlices = slicesByService.get(key) ?? [];
    const clusterIps = serviceClusterIps(object);
    const externalIps = serviceExternalIps(object);
    const lbIps = new Set(serviceLoadBalancerIps(object).map(addressKey));
    const ranges = Array.isArray(spec.loadBalancerSourceRanges) ? spec.loadBalancerSourceRanges : [];
    const affinityConfig = affinity(object);

    for (const port of records(spec.ports)) {
      const protocol = (stringValue(port.protocol) ?? "TCP").toLowerCase();
      const portNumber = port.port;
      if ((protocol !== "tcp" && protocol !== "udp" && protocol !== "sctp") ||
        typeof portNumber !== "number" || !Number.isInteger(portNumber) || portNumber < 1 || portNumber > 65535) continue;
      for (const plan of plans) {
        const family = plan.family;
        const familyCluster = clusterIps.filter((address) => ipFamily(address) === family);
        if (familyCluster.length === 0) continue;
        const targets = trafficPolicyTargets(endpointSetsForPort(port, family, serviceSlices), nodeName, nodeZone);
        const internal = spec.internalTrafficPolicy === "Local" ? targets.local : targets.cluster;
        const external = spec.externalTrafficPolicy === "Local" ? targets.local : targets.cluster;
        const hasEndpoints = targets.cluster.length > 0 || targets.local.length > 0;
        const flags = affinityConfig.flags | (scheduler === "mh" ? 0x10 : 0);
        let localSourceDispatcher: string | undefined;
        if (spec.externalTrafficPolicy === "Local" && targets.cluster.length > 0) {
          let cluster = clusterPlans.get(family);
          if (cluster === undefined) {
            const clusterPlan = buildFamilyPlan(family, clusterPolicyServices, slices, nodeName, nodeZone, []);
            cluster = { plan: clusterPlan, roots: dispatchers(clusterPlan) };
            clusterPlans.set(family, cluster);
          }
          localSourceDispatcher = copyDispatcher(cluster.plan, plan,
            cluster.roots.get(portMatch(familyCluster[0]!, family, protocol, portNumber)));
        }

        const add = (address: string, number: number, endpoints: EndpointTarget[], bind: boolean,
          kind: "cluster" | "external" | "loadbalancer" | "node"): void => {
          const service: IpvsService = {
            family, address, port: number, protocol, scheduler, flags, timeout: affinityConfig.timeout,
          };
          const id = ipvsServiceKey(service);
          const owner = clusterClaims.get(addressKey(address));
          if (desired.has(id) || foreign.has(id) || owner !== undefined && owner !== object) {
            conflicts.push(`${key}: ${protocol} ${address} port ${number} is already in use on this node`);
            return;
          }
          const destinations = new Map<string, IpvsDestination>();
          for (const endpoint of endpoints) {
            const destination = { address: endpoint.address, port: endpoint.port, weight: 1, active: 0, inactive: 0 };
            destinations.set(ipvsDestinationKey(destination, family), destination);
            if (endpoint.nodeName === nodeName) {
              addRule(plan.nat, postroutingChain, "-s " + cidr(endpoint.address, family) + " " +
                portMatch(endpoint.address, family, protocol, endpoint.port) + " -j MASQUERADE");
            }
          }
          desired.set(id, { service, destinations, bind });
          plan.active = true;
          const match = portMatch(address, family, protocol, number);
          if (kind !== "cluster") {
            const local = spec.externalTrafficPolicy === "Local";
            addRule(plan.nat, servicesChain, match + (local ? " -m addrtype --src-type LOCAL" : "") + " -j " + masqueradeChain);
            if (local && localSourceDispatcher !== undefined) {
              const sourceRanges = kind === "loadbalancer" && ranges.length > 0
                ? ranges.flatMap((range) => {
                  const parsed = parseIpCidr(String(range));
                  return parsed?.family === family ? [parsed.cidr] : [];
                }) : [undefined];
              for (const source of sourceRanges) {
                addRule(plan.nat, servicesChain, (source === undefined ? "" : "-s " + source + " ") +
                  match + " -m addrtype --src-type LOCAL -j " + localSourceDispatcher);
              }
            }
          }
          const filterChain = kind === "node" ? externalFilterChain : servicesChain;
          const failure = hasEndpoints ? "DROP" : "REJECT";
          if (kind === "loadbalancer" && ranges.length > 0 && hasEndpoints) {
            for (const range of ranges) {
              const parsed = parseIpCidr(String(range));
              if (parsed?.family !== family) continue;
              addRule(plan.filter, filterChain, "-s " + parsed.cidr + " " + match + " -j " +
                (endpoints.length === 0 ? failure : "RETURN"));
            }
            addRule(plan.filter, filterChain, match + " -j DROP");
          } else if (endpoints.length === 0) {
            addRule(plan.filter, filterChain, match + " -j " + failure);
          }
        };

        for (const address of familyCluster) add(address, portNumber, internal, true, "cluster");
        for (const address of externalIps) {
          if (ipFamily(address) !== family) continue;
          add(address, portNumber, external, true, lbIps.has(addressKey(address)) ? "loadbalancer" : "external");
        }
        const nodePort = port.nodePort;
        if ((spec.type === "NodePort" || spec.type === "LoadBalancer") && typeof nodePort === "number" &&
          Number.isInteger(nodePort) && nodePort > 0 && nodePort <= 65535) {
          for (const address of nodeAddresses) {
            if (address.family !== family || address.scope !== "global" ||
              (nodePortAddresses.length > 0 && !nodePortAddresses.some((range) => addressMatchesCidr(address.address, range)))) continue;
            add(address.address, nodePort, external, false, "node");
          }
        }
      }
    }
  }
  return { services: desired, plans, conflicts };
}

function isMissing(error: unknown): boolean {
  return error instanceof Error && "code" in error && error.code === "ENOENT";
}

async function readOwned(path: string): Promise<Set<string>> {
  const contents = await readFile(path, "utf8").catch((error: unknown) => {
    if (isMissing(error)) return undefined;
    throw error;
  });
  if (contents === undefined) return new Set();
  const state = record(JSON.parse(contents) as unknown);
  if (state?.version !== 1 || !Array.isArray(state.services) ||
    state.services.some((key: unknown) => typeof key !== "string" || !/^[46]\/(?:tcp|udp|sctp)\/[0-9a-f]+\/[0-9]+$/.test(key))) {
    throw new Error("Invalid IPVS ownership state at " + path);
  }
  return new Set(state.services as string[]);
}

async function writeOwned(path: string, services: Iterable<string>): Promise<void> {
  const temporary = path + "." + randomUUID();
  try {
    await writeFile(temporary, JSON.stringify({ version: 1, services: [...services].sort() }) + "\n", { mode: 0o600, flag: "wx" });
    await rename(temporary, path);
  } finally {
    await unlink(temporary).catch(() => {});
  }
}

async function ensureSysctl(path: string, value: string): Promise<void> {
  const current = (await readFile(path, "utf8")).trim();
  if (current !== value) await writeFile(path, value);
}

export class LinuxIpvsServiceProxyBackend {
  private readonly ip: string;
  private readonly python: string;
  private readonly modprobe: string;
  private readonly stateDirectory: string;
  private readonly scheduler: string;
  private readonly strictArp: boolean;
  private readonly nodePortAddresses: IpCidr[];
  private readonly iptables: LinuxIptablesServiceProxyBackend;
  private initialized = false;
  private conflicts = new Set<string>();

  constructor(options: LinuxIpvsServiceProxyOptions = {}) {
    this.ip = options.ipBinary ?? "ip";
    this.python = options.pythonBinary ?? "python3";
    this.modprobe = options.modprobeBinary ?? "modprobe";
    this.stateDirectory = options.stateDirectory ?? "/var/lib/kubernetes-typescript/service-proxy";
    this.scheduler = options.scheduler ?? "rr";
    if (!/^[a-z0-9_]{1,15}$/.test(this.scheduler)) throw new Error("Invalid IPVS scheduler");
    this.strictArp = options.strictArp ?? false;
    this.nodePortAddresses = (options.nodePortAddresses ?? []).map((value) => {
      const parsed = parseIpCidr(value);
      if (parsed === undefined) throw new Error("Invalid NodePort CIDR: " + value);
      return parsed;
    });
    this.iptables = new LinuxIptablesServiceProxyBackend(options);
  }

  async sync(
    services: KubernetesObject[], slices: KubernetesObject[], nodeName: string,
    nodeZone: string | undefined, signal: AbortSignal,
  ): Promise<void> {
    if (process.platform !== "linux") throw new Error("The IPVS service proxy requires Linux");
    let netlink: IpvsNetlink;
    try {
      netlink = await IpvsNetlink.open(this.python, signal);
    } catch (error) {
      if (signal.aborted || !(error instanceof IpvsNetlinkError) || error.errno !== 2) throw error;
      await runCommand(this.modprobe, ["ip_vs"], { signal });
      netlink = await IpvsNetlink.open(this.python, signal);
    }
    try {
      await this.initialize(signal);
      const interfaces = await this.interfaces(signal);
      const host = new Set(interfaces.filter((entry) => entry.device !== device).map((entry) => addressKey(entry.address)));
      const bound = new Map(interfaces.filter((entry) => entry.device === device && entry.scope === "global")
        .map((entry) => [addressKey(entry.address), entry]));
      const statePath = join(this.stateDirectory, "ipvs-state.json");
      await mkdir(this.stateDirectory, { recursive: true, mode: 0o700 });
      const owned = await readOwned(statePath);
      const current = new Map((await netlink.services()).map((service) => [ipvsServiceKey(service), service]));
      const foreign = new Set([...current.keys()].filter((key) => !owned.has(key)));
      const desired = buildIpvsPlan(services, slices, nodeName, nodeZone,
        interfaces.filter((entry) => entry.device !== device), this.nodePortAddresses, this.scheduler, foreign);
      for (const conflict of desired.conflicts) if (!this.conflicts.has(conflict)) console.error("IPVS Service skipped: " + conflict);
      this.conflicts = new Set(desired.conflicts);
      await writeOwned(statePath, new Set([...owned, ...desired.services.keys()]));

      const desiredBindings = new Map<string, { address: string; family: IpFamily }>();
      for (const entry of desired.services.values()) {
        const service = entry.service;
        if (entry.bind) desiredBindings.set(addressKey(service.address), { address: service.address, family: service.family });
      }
      for (const [key, entry] of desiredBindings) {
        if (signal.aborted) return;
        if (host.has(key) || bound.has(key)) continue;
        await runCommand(this.ip, ["address", "add", cidr(entry.address, entry.family), "dev", device,
          ...(entry.family === 6 ? ["nodad"] : [])], { signal });
      }

      for (const [key, entry] of desired.services) {
        if (signal.aborted) return;
        const existing = current.get(key);
        if (existing === undefined) await netlink.service("add", entry.service);
        else if (existing.scheduler !== entry.service.scheduler || (existing.flags & 0x39) !== entry.service.flags ||
          existing.timeout !== entry.service.timeout) await netlink.service("update", entry.service);
        const destinations = new Map((await netlink.destinations(entry.service))
          .map((destination) => [ipvsDestinationKey(destination, entry.service.family), destination]));
        for (const [destinationKey, destination] of entry.destinations) {
          const previous = destinations.get(destinationKey);
          if (previous === undefined) await netlink.destination("add", entry.service, destination);
          else if (previous.weight !== destination.weight) await netlink.destination("update", entry.service, destination);
          destinations.delete(destinationKey);
        }
        for (const destination of destinations.values()) {
          if (entry.service.protocol === "tcp" && destination.active + destination.inactive > 0) {
            if (destination.weight !== 0) await netlink.destination("update", entry.service, { ...destination, weight: 0 });
          } else await netlink.destination("delete", entry.service, destination);
        }
      }

      await this.iptables.syncPlans(desired.plans, services, slices, nodeName, signal);
      if (signal.aborted) return;
      for (const key of owned) {
        if (desired.services.has(key)) continue;
        const service = current.get(key);
        if (service !== undefined) await netlink.service("delete", service);
      }
      for (const [key, entry] of bound) {
        if (!desiredBindings.has(key)) {
          await runCommand(this.ip, ["address", "delete", cidr(entry.address, entry.family), "dev", device], { signal });
        }
      }
      await writeOwned(statePath, desired.services.keys());
    } finally {
      netlink.close();
    }
  }

  async stop(): Promise<void> {
    await this.iptables.stop();
  }

  private async interfaces(signal: AbortSignal): Promise<InterfaceAddress[]> {
    const output = JSON.parse(await runCommand(this.ip, ["-j", "-details", "address", "show"], { signal })) as unknown;
    return records(output).flatMap((entry) => {
      const name = stringValue(entry.ifname);
      if (name === undefined) return [];
      return records(entry.addr_info).flatMap((info) => {
        const address = stringValue(info.local);
        const family = address === undefined ? undefined : ipFamily(address);
        return address === undefined || family === undefined ? [] : [{
          device: name, address, family, scope: stringValue(info.scope),
          kind: stringValue(record(entry.linkinfo)?.info_kind), alias: stringValue(entry.ifalias),
        }];
      });
    });
  }

  private async initialize(signal: AbortSignal): Promise<void> {
    if (this.initialized) return;
    const links = JSON.parse(await runCommand(this.ip, ["-j", "-details", "link", "show"], { signal })) as unknown;
    const existing = records(links).find((link) => link.ifname === device);
    if (existing === undefined) {
      await runCommand(this.ip, ["link", "add", "name", device, "type", "dummy"], { signal });
      try {
        await runCommand(this.ip, ["link", "set", "dev", device, "alias", deviceOwner], { signal });
      } catch (error) {
        await runCommand(this.ip, ["link", "delete", "dev", device], {}).catch(() => {});
        throw error;
      }
    } else if (record(existing.linkinfo)?.info_kind !== "dummy" || existing.ifalias !== deviceOwner) {
      throw new Error("The IPVS dummy interface name is already in use: " + device);
    }
    await runCommand(this.ip, ["link", "set", "dev", device, "up"], { signal });
    for (const [path, value] of [
      ["/proc/sys/net/ipv4/vs/conntrack", "1"],
      ["/proc/sys/net/ipv4/vs/expire_nodest_conn", "1"],
      ["/proc/sys/net/ipv4/vs/expire_quiescent_template", "1"],
      ["/proc/sys/net/ipv4/ip_forward", "1"],
      ...(this.strictArp ? [
        ["/proc/sys/net/ipv4/conf/all/arp_ignore", "1"],
        ["/proc/sys/net/ipv4/conf/all/arp_announce", "2"],
      ] : []),
    ] as Array<[string, string]>) await ensureSysctl(path, value);
    const kernel = /^(\d+)\.(\d+)/.exec(release());
    if (kernel !== null) {
      const major = Number(kernel[1]), minor = Number(kernel[2]);
      if ((major > 4 || (major === 4 && minor >= 1)) && (major < 5 || (major === 5 && minor < 9))) {
        await ensureSysctl("/proc/sys/net/ipv4/vs/conn_reuse_mode", "0");
      }
    }
    this.initialized = true;
  }
}
