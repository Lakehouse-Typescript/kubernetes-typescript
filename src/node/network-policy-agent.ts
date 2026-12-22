import { record, records } from "../api/json.js";
import { parseLegacyIpNetwork } from "../api/ip-network.js";
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { isIP } from "node:net";
import { isKubernetesObject, type KubernetesObject } from "../api/types.js";
import { KubernetesApiClient, KubernetesApiError, type KubernetesList, type KubernetesWatchEvent } from "./kubernetes-api-client.js";
import { projectNetworkPolicyPod } from "./network-policy-pod.js";
import { shareNetworkPolicyChains } from "./network-policy-chains.js";

type JsonRecord = Record<string, unknown>;
type IpFamily = 4 | 6;
export type NetworkPolicyDirection = "Ingress" | "Egress";
type Direction = NetworkPolicyDirection;

interface IptablesFamilyOptions {
  save: string;
  restore: string;
}

interface IptablesPolicyBackendOptions {
  iptablesSaveBinary?: string;
  iptablesRestoreBinary?: string;
  ip6tablesSaveBinary?: string;
  ip6tablesRestoreBinary?: string;
}

interface ParsedCidr {
  value: string;
  family: IpFamily;
  prefix: number;
  network: bigint;
}

interface PeerMatch {
  args: string[];
  pod?: KubernetesObject;
}

interface PortMatch {
  args: string[];
  protocol?: string;
}

export interface NetworkPolicyPolicyState {
  object: KubernetesObject;
  namespace: string;
  spec: JsonRecord;
  policyTypes: Set<Direction>;
}

export interface NetfilterPlan {
  family: IpFamily;
  chains: Map<string, string[]>;
}

const policyCollectionPath = "/apis/networking.k8s.io/v1/networkpolicies";
const namespaceCollectionPath = "/api/v1/namespaces";
const podCollectionPath = "/api/v1/pods";
const managedPrefix = "KNP-";
const watchRefreshMs = 60 * 60_000;
const watchRefreshJitterMs = 15 * 60_000;
const hooks = [
  { chain: "INPUT", target: "KNP-IN", comment: "KNP-HOOK-IN" },
  { chain: "OUTPUT", target: "KNP-OUT", comment: "KNP-HOOK-OUT" },
  { chain: "FORWARD", target: "KNP-FWD", comment: "KNP-HOOK-FWD" },
] as const;


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function labelMap(object: KubernetesObject | undefined): Record<string, string> {
  const labels = record(object?.metadata.labels) ?? {};
  return Object.fromEntries(Object.entries(labels).filter((entry): entry is [string, string] => typeof entry[1] === "string"));
}

const emptyLabels: JsonRecord = {};

function selectorLabels(object: KubernetesObject): JsonRecord {
  return record(object.metadata.labels) ?? emptyLabels;
}

function objectKey(object: KubernetesObject): string | undefined {
  const namespace = stringValue(object.metadata.namespace) ?? "";
  const name = stringValue(object.metadata.name);
  return name === undefined ? undefined : `${namespace}/${name}`;
}

function uidOf(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.uid);
}

function podAddresses(pod: KubernetesObject): string[] {
  const status = record(pod.status) ?? {};
  const addresses = [stringValue(status.podIP), ...records(status.podIPs).map((entry) => stringValue(entry.ip))]
    .filter((address): address is string => address !== undefined && address !== "");
  return [...new Set(addresses)];
}

function addressFamily(address: string): IpFamily | undefined {
  const family = isIP(address.split("%")[0] ?? "");
  return family === 4 || family === 6 ? family : undefined;
}

function parseCidr(value: string): ParsedCidr {
  const network = parseLegacyIpNetwork(value);
  if (network === undefined) throw new Error(`NetworkPolicy CIDR ${JSON.stringify(value)} is invalid`);
  return { value, family: network.family, prefix: network.prefix, network: network.network };
}

function cidrContainsCidr(parent: ParsedCidr, child: ParsedCidr): boolean {
  if (parent.family !== child.family || child.prefix < parent.prefix) return false;
  const bits = BigInt(parent.family === 4 ? 32 : 128);
  const shift = bits - BigInt(parent.prefix);
  return (child.network >> shift) === (parent.network >> shift);
}

function cidrBounds(cidr: ParsedCidr): { first: bigint; last: bigint } {
  const bitCount = BigInt(cidr.family === 4 ? 32 : 128);
  const size = 1n << (bitCount - BigInt(cidr.prefix));
  return { first: cidr.network, last: cidr.network + size - 1n };
}

function formatIp(address: bigint, family: IpFamily): string {
  if (family === 4) {
    return [24n, 16n, 8n, 0n].map((shift) => Number((address >> shift) & 255n)).join(".");
  }
  const groups: string[] = [];
  for (let shift = 112n; shift >= 0n; shift -= 16n) groups.push(((address >> shift) & 65_535n).toString(16));
  return groups.join(":");
}

function rangeToCidrs(first: bigint, last: bigint, family: IpFamily): string[] {
  const bitCount = family === 4 ? 32 : 128;
  const result: string[] = [];
  let current = first;
  while (current <= last) {
    let alignedBits = 0;
    if (current === 0n) {
      alignedBits = bitCount;
    } else {
      while (alignedBits < bitCount && ((current >> BigInt(alignedBits)) & 1n) === 0n) alignedBits += 1;
    }
    const remaining = last - current + 1n;
    let rangeBits = 0;
    while (rangeBits < bitCount && (1n << BigInt(rangeBits + 1)) <= remaining) rangeBits += 1;
    const hostBits = Math.min(alignedBits, rangeBits);
    result.push(`${formatIp(current, family)}/${bitCount - hostBits}`);
    current += 1n << BigInt(hostBits);
  }
  return result;
}

export function ipBlockAllowedCidrs(cidrValue: string, exceptValues: string[]): string[] {
  const cidr = parseCidr(cidrValue);
  const parent = cidrBounds(cidr);
  const exclusions = exceptValues.map((value) => {
    const exception = parseCidr(value);
    if (!cidrContainsCidr(cidr, exception)) {
      throw new Error(`NetworkPolicy IPBlock exception ${JSON.stringify(value)} is outside its CIDR`);
    }
    return cidrBounds(exception);
  }).sort((left, right) => left.first < right.first ? -1 : left.first > right.first ? 1 : 0);

  const merged: Array<{ first: bigint; last: bigint }> = [];
  for (const exclusion of exclusions) {
    const previous = merged[merged.length - 1];
    if (previous !== undefined && exclusion.first <= previous.last + 1n) {
      if (exclusion.last > previous.last) previous.last = exclusion.last;
    } else {
      merged.push({ ...exclusion });
    }
  }

  const allowed: string[] = [];
  let cursor = parent.first;
  for (const exclusion of merged) {
    if (cursor < exclusion.first) allowed.push(...rangeToCidrs(cursor, exclusion.first - 1n, cidr.family));
    if (exclusion.last >= cursor) cursor = exclusion.last + 1n;
    if (cursor > parent.last) break;
  }
  if (cursor <= parent.last) allowed.push(...rangeToCidrs(cursor, parent.last, cidr.family));
  return allowed;
}

function selectorMatches(selectorValue: unknown, labels: JsonRecord): boolean {
  const selector = record(selectorValue);
  if (selector === undefined) throw new Error("NetworkPolicy label selector must be an object");
  const matchLabels = selector.matchLabels === undefined ? {} : record(selector.matchLabels);
  if (matchLabels === undefined) throw new Error("NetworkPolicy matchLabels must be an object");
  for (const [key, value] of Object.entries(matchLabels)) {
    if (typeof value !== "string" || !Object.hasOwn(labels, key) || labels[key] !== value) return false;
  }
  if (selector.matchExpressions !== undefined && !Array.isArray(selector.matchExpressions)) {
    throw new Error("NetworkPolicy matchExpressions must be an array");
  }
  for (const expressionValue of Array.isArray(selector.matchExpressions) ? selector.matchExpressions : []) {
    const expression = record(expressionValue);
    const key = stringValue(expression?.key);
    const operator = stringValue(expression?.operator);
    const values = Array.isArray(expression?.values)
      ? expression.values.filter((value): value is string => typeof value === "string")
      : [];
    if (key === undefined || operator === undefined) throw new Error("NetworkPolicy selector expressions require a key and operator");
    const value = Object.hasOwn(labels, key) ? labels[key] : undefined;
    const exists = typeof value === "string";
    if (operator === "In" && (!exists || !values.includes(value ?? ""))) return false;
    if (operator === "NotIn" && exists && values.includes(value ?? "")) return false;
    if (operator === "Exists" && !exists) return false;
    if (operator === "DoesNotExist" && exists) return false;
    if (operator !== "In" && operator !== "NotIn" && operator !== "Exists" && operator !== "DoesNotExist") {
      throw new Error(`unsupported NetworkPolicy selector operator ${JSON.stringify(operator)}`);
    }
  }
  return true;
}

function policyTypes(spec: JsonRecord): Set<Direction> {
  if (spec.policyTypes === undefined || (Array.isArray(spec.policyTypes) && spec.policyTypes.length === 0)) {
    return new Set(Array.isArray(spec.egress) && spec.egress.length > 0 ? ["Ingress", "Egress"] : ["Ingress"]);
  }
  if (!Array.isArray(spec.policyTypes)) throw new Error("NetworkPolicy policyTypes must be an array");
  const result = new Set<Direction>();
  for (const value of spec.policyTypes) {
    if (value === "Ingress" || value === "Egress") result.add(value);
    else throw new Error(`unsupported NetworkPolicy policy type ${JSON.stringify(value)}`);
  }
  return result;
}

function policyChain(uid: string, direction: Direction): string {
  const digest = createHash("sha256").update(uid).digest("hex").slice(0, 18).toUpperCase();
  return `KNP-${direction === "Ingress" ? "I" : "E"}-${digest}`;
}

function targetPorts(pod: KubernetesObject, name: string, protocol: string): number[] {
  const spec = record(pod.spec) ?? {};
  const ports = [...records(spec.initContainers), ...records(spec.containers), ...records(spec.ephemeralContainers)]
    .flatMap((container) => records(container.ports));
  return [...new Set(ports.flatMap((port) => {
    if (port.name !== name || (stringValue(port.protocol) ?? "TCP") !== protocol) return [];
    const value = port.containerPort;
    return typeof value === "number" && Number.isInteger(value) && value >= 1 && value <= 65_535 ? [value] : [];
  }))];
}

function numericPortMatch(port: JsonRecord, protocol: string): PortMatch[] {
  const configured = port.port;
  const endPort = port.endPort;
  if (configured === undefined) {
    if (endPort !== undefined) throw new Error("NetworkPolicy endPort requires a numeric port");
    return [{ args: ["-p", protocol], protocol }];
  }
  if (typeof configured === "number") {
    if (!Number.isInteger(configured) || configured < 1 || configured > 65_535) throw new Error("NetworkPolicy numeric port must be between 1 and 65535");
    if (endPort === undefined) return [{ args: ["-p", protocol, "--dport", String(configured)], protocol }];
    if (typeof endPort !== "number" || !Number.isInteger(endPort) || endPort < configured || endPort > 65_535) {
      throw new Error("NetworkPolicy endPort must be an integer greater than or equal to port and at most 65535");
    }
    return [{ args: ["-p", protocol, "--dport", `${configured}:${endPort}`], protocol }];
  }
  if (typeof configured !== "string" || endPort !== undefined) throw new Error("NetworkPolicy named ports cannot have endPort");
  return [{ args: ["-p", protocol, "--dport", configured], protocol }];
}

function portMatches(
  portValue: unknown,
  direction: Direction,
  target: KubernetesObject,
  peer: PeerMatch | undefined,
): PortMatch[] {
  const port = record(portValue);
  if (port === undefined) throw new Error("NetworkPolicy port must be an object");
  const configuredProtocol = stringValue(port.protocol) ?? "TCP";
  const protocol = configuredProtocol.toLowerCase();
  if (protocol !== "tcp" && protocol !== "udp" && protocol !== "sctp") {
    throw new Error(`unsupported NetworkPolicy port protocol ${JSON.stringify(configuredProtocol)}`);
  }
  const configured = port.port;
  if (typeof configured !== "string") return numericPortMatch(port, protocol);
  if (port.endPort !== undefined) throw new Error("NetworkPolicy named ports cannot have endPort");
  const namedTarget = direction === "Ingress" ? target : peer?.pod;
  if (namedTarget === undefined) return [];
  return targetPorts(namedTarget, configured, configuredProtocol).map((number) => ({
    args: ["-p", protocol, "--dport", String(number)],
    protocol,
  }));
}

function allPodPeerMatches(pods: KubernetesObject[], family: IpFamily, direction: Direction): PeerMatch[] {
  const flag = direction === "Ingress" ? "-s" : "-d";
  return pods.flatMap((pod) => {
    if (record(pod.spec)?.hostNetwork === true) return [];
    return podAddresses(pod).flatMap((address) => addressFamily(address) === family ? [{ args: [flag, address], pod }] : []);
  });
}

function resolvePeerMatches(
  peerValue: unknown,
  policy: NetworkPolicyPolicyState,
  direction: Direction,
  inputs: NetworkPolicyPlanInputs,
): PeerMatch[] {
  const { family, pods, namespaces } = inputs;
  const peer = record(peerValue);
  if (peer === undefined) throw new Error("NetworkPolicy peer must be an object");
  const ipBlock = record(peer.ipBlock);
  const hasPodSelector = peer.podSelector !== undefined;
  const hasNamespaceSelector = peer.namespaceSelector !== undefined;
  if (ipBlock !== undefined) {
    if (hasPodSelector || hasNamespaceSelector) throw new Error("NetworkPolicy IPBlock cannot be combined with Pod or Namespace selectors");
    const cidrText = stringValue(ipBlock.cidr);
    if (cidrText === undefined) throw new Error("NetworkPolicy IPBlock requires a CIDR");
    const cidr = parseCidr(cidrText);
    if (cidr.family !== family) return [];
    const sourceFlag = direction === "Ingress" ? "-s" : "-d";
    if (ipBlock.except !== undefined && !Array.isArray(ipBlock.except)) throw new Error("NetworkPolicy IPBlock except must be an array");
    const exceptions = Array.isArray(ipBlock.except) ? ipBlock.except : [];
    const exceptionValues: string[] = [];
    for (const exception of exceptions) {
      if (typeof exception !== "string") throw new Error("NetworkPolicy IPBlock exceptions must be CIDR strings");
      exceptionValues.push(exception);
    }
    return ipBlockAllowedCidrs(cidrText, exceptionValues).map((allowedCidr) => ({ args: [sourceFlag, allowedCidr] }));
  }
  if (!hasPodSelector && !hasNamespaceSelector) throw new Error("NetworkPolicy peer requires an IPBlock or selector");
  const namespaceSelector = peer.namespaceSelector;
  const podSelector = peer.podSelector;
  const matchingNamespaces = [...namespaces.values()].filter((namespace) => {
    if (namespaceSelector === undefined) return stringValue(namespace.metadata.name) === policy.namespace;
    return selectorMatches(namespaceSelector, selectorLabels(namespace));
  });
  const namespaceNames = new Set(matchingNamespaces.map((namespace) => stringValue(namespace.metadata.name)).filter((name): name is string => name !== undefined));
  if (namespaceNames.size === 0) return [];
  const candidates = namespaceNames.size === 1 ? inputs.podsInNamespace(namespaceNames.values().next().value!) : pods;
  const flag = direction === "Ingress" ? "-s" : "-d";
  const matches: PeerMatch[] = [];
  for (const pod of candidates) {
    if (record(pod.spec)?.hostNetwork === true) continue;
    const namespace = stringValue(pod.metadata.namespace) ?? "default";
    if (!namespaceNames.has(namespace)) continue;
    if (podSelector !== undefined && !selectorMatches(podSelector, selectorLabels(pod))) continue;
    for (const address of podAddresses(pod)) if (addressFamily(address) === family) matches.push({ args: [flag, address], pod });
  }
  return matches;
}

interface ResolvedPolicyRule {
  peers: PeerMatch[];
  ports: unknown[];
  peerless: boolean;
  independent: boolean;
  cached: boolean;
  matches?: string[];
  targetMatches?: Map<string, string[]>;
}

// All lookups belong to one plan. The cache bounds the number of retained
// rules and peer matches while sharing work across the Pods selected by a policy.
class NetworkPolicyPlanInputs {
  private namespacePods: Map<string, KubernetesObject[]> | undefined;
  private egressPeers: PeerMatch[] | undefined;
  private readonly rules = new Map<NetworkPolicyPolicyState, Record<Direction, Map<unknown, ResolvedPolicyRule>>>();
  private cachedRules = 0;
  private cachedItems = 0;
  private cachedTargets = 0;

  constructor(readonly family: IpFamily, readonly pods: KubernetesObject[], readonly namespaces: Map<string, KubernetesObject>) {}

  podsInNamespace(namespace: string): KubernetesObject[] {
    if (this.namespacePods === undefined) {
      this.namespacePods = new Map();
      for (const pod of this.pods) {
        const name = stringValue(pod.metadata.namespace) ?? "default";
        let members = this.namespacePods.get(name);
        if (members === undefined) { members = []; this.namespacePods.set(name, members); }
        members.push(pod);
      }
    }
    return this.namespacePods.get(namespace) ?? [];
  }

  allEgressPeers(): PeerMatch[] {
    return this.egressPeers ??= allPodPeerMatches(this.pods, this.family, "Egress");
  }

  rule(value: unknown, direction: Direction, policy: NetworkPolicyPolicyState): ResolvedPolicyRule {
    const cached = this.rules.get(policy)?.[direction].get(value);
    if (cached !== undefined) return cached;
    const rule = record(value);
    if (rule === undefined) throw new Error(`NetworkPolicy ${direction.toLowerCase()} rule must be an object`);
    const peerField = direction === "Ingress" ? "from" : "to";
    const peersValue = rule[peerField];
    if (peersValue !== undefined && !Array.isArray(peersValue)) throw new Error(`NetworkPolicy ${peerField} must be an array`);
    const peerValues = Array.isArray(peersValue) ? peersValue : [];
    const peers = peerValues.length === 0 ? [{ args: [] }] :
      peerValues.flatMap((peer) => resolvePeerMatches(peer, policy, direction, this));
    const portsValue = rule.ports;
    if (portsValue !== undefined && !Array.isArray(portsValue)) throw new Error("NetworkPolicy ports must be an array");
    const ports = Array.isArray(portsValue) ? portsValue : [];
    const resolved: ResolvedPolicyRule = {
      peers, ports, peerless: peerValues.length === 0,
      independent: direction === "Egress" || !ports.some((port) => typeof record(port)?.port === "string"),
      cached: false,
    };
    if (this.cachedRules < 1_024 && this.cachedItems + peers.length <= 100_000) {
      let policyRules = this.rules.get(policy);
      if (policyRules === undefined) { policyRules = { Ingress: new Map(), Egress: new Map() }; this.rules.set(policy, policyRules); }
      policyRules[direction].set(value, resolved);
      this.cachedRules++;
      this.cachedItems += peers.length;
      resolved.cached = true;
    }
    return resolved;
  }

  remember(rule: ResolvedPolicyRule, matches: string[]): void {
    if (rule.cached && rule.independent && this.cachedItems + matches.length <= 100_000) {
      rule.matches = matches;
      this.cachedItems += matches.length;
    }
  }

  rememberTarget(rule: ResolvedPolicyRule, key: string, matches: string[]): void {
    if (!rule.cached || this.cachedTargets >= 2_048 || this.cachedItems + matches.length > 100_000) return;
    rule.targetMatches ??= new Map();
    rule.targetMatches.set(key, matches);
    this.cachedTargets++;
    this.cachedItems += matches.length;
  }
}

function policyRuleMatches(
  ruleValue: unknown,
  direction: Direction,
  policy: NetworkPolicyPolicyState,
  target: KubernetesObject,
  inputs: NetworkPolicyPlanInputs,
): string[] {
  const rule = inputs.rule(ruleValue, direction, policy);
  if (rule.matches !== undefined) return rule.matches;
  const returnRule = (match: string): string => `${match === "" ? "" : `${match} `}-j RETURN`;
  if (rule.ports.length === 0) {
    const matches = rule.peers.map((peer) => returnRule(peer.args.join(" ").trim()));
    inputs.remember(rule, matches);
    return matches;
  }

  if (direction === "Ingress" && !rule.independent) {
    const ports = rule.ports.map((value) => {
      if (record(value) === undefined) throw new Error("NetworkPolicy port must be an object");
      return rule.peers.length === 0 ? [] : portMatches(value, direction, target, undefined);
    });
    const key = rule.cached ? JSON.stringify(ports.map((matches) => matches.map((port) => port.args))) : undefined;
    const cached = key === undefined ? undefined : rule.targetMatches?.get(key);
    if (cached !== undefined) return cached;
    const matches: string[] = [];
    for (const targetPorts of ports) {
      for (const peer of rule.peers) {
        for (const port of targetPorts) matches.push(returnRule([...peer.args, ...port.args].join(" ")));
      }
    }
    if (key !== undefined) inputs.rememberTarget(rule, key, matches);
    return matches;
  }

  const result: string[] = [];
  for (const portValue of rule.ports) {
    const portRecord = record(portValue);
    if (portRecord === undefined) throw new Error("NetworkPolicy port must be an object");
    const isNamed = typeof portRecord.port === "string";
    const candidates = direction === "Egress" && isNamed && rule.peerless ? inputs.allEgressPeers() : rule.peers;
    const targetPorts = direction === "Ingress" && candidates.length > 0 ? portMatches(portValue, direction, target, undefined) : undefined;
    for (const peer of candidates) {
      for (const port of targetPorts ?? portMatches(portValue, direction, target, peer)) {
        result.push(returnRule([...peer.args, ...port.args].join(" ")));
      }
    }
  }
  inputs.remember(rule, result);
  return result;
}

function podSelectedByPolicy(pod: KubernetesObject, policy: NetworkPolicyPolicyState): boolean {
  if ((stringValue(pod.metadata.namespace) ?? "default") !== policy.namespace) return false;
  const selector = policy.spec.podSelector;
  if (selector === undefined) throw new Error(`NetworkPolicy ${stringValue(policy.object.metadata.name) ?? ""} requires spec.podSelector`);
  return selectorMatches(selector, selectorLabels(pod));
}

export function buildNetworkPolicyPlan(
  family: IpFamily,
  policies: NetworkPolicyPolicyState[],
  namespaces: Map<string, KubernetesObject>,
  pods: KubernetesObject[],
  nodeAddresses: string[],
  nodeName: string,
): NetfilterPlan {
  const chains = new Map<string, string[]>();
  const centralIn: string[] = [];
  const centralOut: string[] = [];
  const centralForward: string[] = [];
  const inputs = new NetworkPolicyPlanInputs(family, pods, namespaces);
  const policiesByNamespace = new Map<string, NetworkPolicyPolicyState[]>();
  for (const policy of policies) {
    let group = policiesByNamespace.get(policy.namespace);
    if (group === undefined) { group = []; policiesByNamespace.set(policy.namespace, group); }
    group.push(policy);
  }
  for (const pod of pods) {
    const spec = record(pod.spec) ?? {};
    if (stringValue(spec.nodeName) !== nodeName || spec.hostNetwork === true) continue;
    const uid = uidOf(pod);
    if (uid === undefined) continue;
    const targetAddresses = podAddresses(pod).filter((address) => addressFamily(address) === family);
    if (targetAddresses.length === 0) continue;
    const selected = (policiesByNamespace.get(stringValue(pod.metadata.namespace) ?? "default") ?? [])
      .filter((policy) => podSelectedByPolicy(pod, policy));
    const ingressIsolated = selected.some((policy) => policy.policyTypes.has("Ingress"));
    const egressIsolated = selected.some((policy) => policy.policyTypes.has("Egress"));
    if (!ingressIsolated && !egressIsolated) continue;
    const ingressChain = policyChain(uid, "Ingress");
    const egressChain = policyChain(uid, "Egress");
    if (ingressIsolated) {
      const rules = ["-m conntrack --ctstate ESTABLISHED,RELATED -j RETURN"];
      for (const address of nodeAddresses) {
        if (addressFamily(address) === family) rules.push(`-s ${address} -j RETURN`);
      }
      for (const policy of selected.filter((candidate) => candidate.policyTypes.has("Ingress"))) {
        const ingress = policy.spec.ingress;
        if (ingress !== undefined && !Array.isArray(ingress)) throw new Error("NetworkPolicy ingress must be an array");
        for (const rule of Array.isArray(ingress) ? ingress : []) {
          for (const match of policyRuleMatches(rule, "Ingress", policy, pod, inputs)) rules.push(match);
        }
      }
      rules.push("-j DROP");
      chains.set(ingressChain, [...new Set(rules)]);
    }
    if (egressIsolated) {
      const rules = ["-m conntrack --ctstate ESTABLISHED,RELATED -j RETURN"];
      for (const address of nodeAddresses) {
        if (addressFamily(address) === family) rules.push(`-d ${address} -j RETURN`);
      }
      for (const policy of selected.filter((candidate) => candidate.policyTypes.has("Egress"))) {
        const egress = policy.spec.egress;
        if (egress !== undefined && !Array.isArray(egress)) throw new Error("NetworkPolicy egress must be an array");
        for (const rule of Array.isArray(egress) ? egress : []) {
          for (const match of policyRuleMatches(rule, "Egress", policy, pod, inputs)) rules.push(match);
        }
      }
      rules.push("-j DROP");
      chains.set(egressChain, [...new Set(rules)]);
    }
    for (const address of targetAddresses) {
      if (ingressIsolated) {
        centralIn.push(`-d ${address} -j ${ingressChain}`);
        centralForward.push(`-d ${address} -j ${ingressChain}`);
      }
      if (egressIsolated) centralForward.push(`-s ${address} -j ${egressChain}`);
    }
  }
  if (chains.size > 0) {
    chains.set("KNP-IN", centralIn);
    chains.set("KNP-OUT", centralOut);
    chains.set("KNP-FWD", centralForward);
    chains.get("KNP-OUT")?.push(...centralIn);
  }
  return { family, chains };
}

class MissingNetworkBinaryError extends Error {
  constructor(binary: string, cause: unknown) {
    super(`required NetworkPolicy host command ${JSON.stringify(binary)} is unavailable`, { cause });
    this.name = "MissingNetworkBinaryError";
  }
}

async function runHostCommand(command: string, args: string[], input?: string): Promise<string> {
  return new Promise<string>((resolvePromise, rejectPromise) => {
    const child = spawn(command, args, { stdio: ["pipe", "pipe", "pipe"], windowsHide: true });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => { stdout += chunk; });
    child.stderr.on("data", (chunk: string) => { stderr += chunk; });
    child.stdin.on("error", () => undefined);
    child.once("error", (error: NodeJS.ErrnoException) => {
      rejectPromise(error.code === "ENOENT" ? new MissingNetworkBinaryError(command, error) : error);
    });
    child.once("close", (code, signal) => {
      if (code !== 0) rejectPromise(new Error(`${command} exited with ${code ?? signal}: ${stderr.trim()}`));
      else resolvePromise(stdout);
    });
    child.stdin.end(input);
  });
}

function savedChains(output: string): Set<string> {
  return new Set(output.split("\n").flatMap((line) => {
    const match = /^:([A-Za-z0-9_.+-]+)\s/.exec(line);
    return match === null ? [] : [match[1] as string];
  }));
}

function savedHookDeletions(output: string): string[] {
  return output.split("\n").flatMap((line) => {
    if (!/^-A (?:INPUT|OUTPUT|FORWARD) .*--comment "?KNP-HOOK-(?:IN|OUT|FWD)"? -j KNP-(?:IN|OUT|FWD)$/.test(line)) return [];
    return [line.replace(/^-A /, "-D ")];
  });
}

function restoreScript(desired: Map<string, string[]>, existingOutput: string): string {
  const existing = savedChains(existingOutput);
  const managedExisting = [...existing].filter((chain) => chain.startsWith(managedPrefix)).sort();
  const desiredNames = [...desired.keys()].sort();
  const declarations = desiredNames.filter((chain) => !existing.has(chain)).map((chain) => `:${chain} - [0:0]`);
  const flushes = [...new Set([...managedExisting, ...desiredNames])].sort().map((chain) => `-F ${chain}`);
  const deletions = managedExisting.filter((chain) => !desired.has(chain)).map((chain) => `-X ${chain}`);
  const hooked = desired.size > 0;
  const hookRules = hooked
    ? hooks.map((hook) => `-I ${hook.chain} 1 -m comment --comment ${hook.comment} -j ${hook.target}`)
    : [];
  const rules = desiredNames.flatMap((chain) => (desired.get(chain) ?? []).map((rule) => `-A ${chain} ${rule}`));
  return [
    "*filter",
    ...declarations,
    ...flushes,
    ...savedHookDeletions(existingOutput),
    ...hookRules,
    ...rules,
    ...deletions,
    "COMMIT",
    "",
  ].join("\n");
}

export class LinuxIptablesNetworkPolicyBackend implements NetworkPolicyBackend {
  readonly podProjection = "network-policy" as const;
  private readonly binaries: Record<IpFamily, IptablesFamilyOptions>;

  constructor(options: IptablesPolicyBackendOptions = {}) {
    this.binaries = {
      4: {
        save: options.iptablesSaveBinary ?? "iptables-save",
        restore: options.iptablesRestoreBinary ?? "iptables-restore",
      },
      6: {
        save: options.ip6tablesSaveBinary ?? "ip6tables-save",
        restore: options.ip6tablesRestoreBinary ?? "ip6tables-restore",
      },
    };
  }

  async sync(
    policies: NetworkPolicyPolicyState[],
    namespaces: Map<string, KubernetesObject>,
    pods: KubernetesObject[],
    nodeAddresses: string[],
    nodeName: string,
  ): Promise<void> {
    if (process.platform !== "linux") throw new Error("the built-in NetworkPolicy backend requires Linux");
    for (const family of [4, 6] as const) {
      const plan = shareNetworkPolicyChains(buildNetworkPolicyPlan(family, policies, namespaces, pods, nodeAddresses, nodeName));
      await this.syncFamily(plan);
    }
  }

  private async syncFamily(plan: NetfilterPlan): Promise<void> {
    const binaries = this.binaries[plan.family];
    let saved: string;
    try {
      saved = await runHostCommand(binaries.save, ["--table", "filter"]);
    } catch (error) {
      if (plan.chains.size === 0) return;
      throw error;
    }
    const script = restoreScript(plan.chains, saved);
    if (script.trim() === "*filter\nCOMMIT") return;
    await runHostCommand(binaries.restore, ["--noflush", "--wait", "5"], script);
  }
}

export interface NetworkPolicyBackend {
  // Opt in when the backend only needs the fields retained by projectNetworkPolicyPod.
  readonly podProjection?: "network-policy";
  sync(
    policies: NetworkPolicyPolicyState[],
    namespaces: Map<string, KubernetesObject>,
    pods: KubernetesObject[],
    nodeAddresses: string[],
    nodeName: string,
  ): Promise<void>;
}

export interface NetworkPolicyProtection {
  protectPod(pod: KubernetesObject, addresses: string[], signal?: AbortSignal): Promise<void>;
  releasePod(uid: string, signal?: AbortSignal): Promise<void>;
}

export interface NetworkPolicyAgentOptions extends IptablesPolicyBackendOptions {
  backend?: NetworkPolicyBackend;
}

export class NetworkPolicyAgent implements NetworkPolicyProtection {
  private policies = new Map<string, KubernetesObject>();
  private namespaces = new Map<string, KubernetesObject>();
  private pods = new Map<string, KubernetesObject>();
  private readonly overlays = new Map<string, KubernetesObject>();
  private readonly overlayFingerprints = new Map<string, string>();
  private readonly releasedUids = new Set<string>();
  private resourceVersions = new Map<string, string>();
  private syncQueue: Promise<void> = Promise.resolve();
  private pendingSync: { signals: Set<AbortSignal | undefined>; promise: Promise<void> } | undefined;
  private watchSyncTask: Promise<void> | undefined;
  private watchSyncDirty = false;
  private retryTimer: NodeJS.Timeout | undefined;
  private retryDelayMs = 250;
  private readonly backend: NetworkPolicyBackend;

  constructor(
    private readonly api: KubernetesApiClient,
    private readonly nodeName: string,
    private readonly nodeAddresses: string[],
    options: NetworkPolicyAgentOptions = {},
  ) {
    this.backend = options.backend ?? new LinuxIptablesNetworkPolicyBackend(options);
  }

  async initialize(signal: AbortSignal): Promise<void> {
    const [policies, namespaces, pods] = await Promise.all([
      this.api.list<KubernetesObject>(policyCollectionPath, signal),
      this.api.list<KubernetesObject>(namespaceCollectionPath, signal),
      this.listPods(signal),
    ]);
    this.replaceCollection("policies", policies);
    this.replaceCollection("namespaces", namespaces);
    this.replaceCollection("pods", pods);
    await this.sync(signal);
  }

  async run(signal: AbortSignal): Promise<void> {
    try {
      await Promise.all([
        this.watchCollection("policies", policyCollectionPath, signal),
        this.watchCollection("namespaces", namespaceCollectionPath, signal),
        this.watchCollection("pods", podCollectionPath, signal),
      ]);
    } finally {
      await this.watchSyncTask;
      await this.syncQueue.catch(() => undefined);
    }
  }

  async protectPod(pod: KubernetesObject, addresses: string[], signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    const uid = uidOf(pod);
    if (uid === undefined) throw new Error("NetworkPolicy protection requires a Pod UID");
    const source = this.projectPod(pod);
    const status = record(source.status) ?? {};
    const overlay: KubernetesObject = {
      ...source,
      status: {
        ...status,
        podIP: addresses[0] ?? "",
        podIPs: addresses.map((ip) => ({ ip })),
      },
    };
    const fingerprint = this.podFingerprint(overlay);
    if (record(pod.spec)?.hostNetwork !== true && addresses.length === 0) {
      const namespace = stringValue(pod.metadata.namespace) ?? "default";
      const selected = [...this.policies.values()].some((object) => {
        const spec = record(object.spec) ?? {};
        const policyNamespace = stringValue(object.metadata.namespace) ?? "default";
        if (policyNamespace !== namespace) return false;
        const types = policyTypes(spec);
        return types.size > 0 && selectorMatches(spec.podSelector, selectorLabels(overlay));
      });
      if (selected) throw new Error("CRI returned no Pod IP; the Pod cannot start until NetworkPolicy protection can be installed");
    }
    if (this.overlayFingerprints.get(uid) === fingerprint && !this.releasedUids.has(uid)) return;
    this.releasedUids.delete(uid);
    this.overlays.set(uid, overlay);
    this.overlayFingerprints.delete(uid);
    await this.sync(signal);
    signal?.throwIfAborted();
    if (this.overlays.get(uid) === overlay) this.overlayFingerprints.set(uid, fingerprint);
  }

  async releasePod(uid: string, signal?: AbortSignal): Promise<void> {
    this.overlays.delete(uid);
    this.overlayFingerprints.delete(uid);
    this.releasedUids.add(uid);
    await this.sync(signal);
  }

  private replaceCollection(kind: "policies" | "namespaces" | "pods", snapshot: KubernetesList<KubernetesObject>): void {
    const version = stringValue(snapshot.metadata?.resourceVersion);
    if (version === undefined || version === "") throw new Error("NetworkPolicy list is missing its resource version");
    const collection = new Map<string, KubernetesObject>();
    for (const object of snapshot.items) {
      const key = objectKey(object);
      if (key !== undefined) collection.set(key, object);
    }
    if (kind === "policies") this.policies = collection;
    else if (kind === "namespaces") this.namespaces = collection;
    else {
      this.pods = collection;
      for (const pod of collection.values()) this.refreshOverlay(pod);
      const present = new Set([...collection.values()].map(uidOf));
      for (const uid of this.releasedUids) if (!present.has(uid)) this.releasedUids.delete(uid);
    }
    this.resourceVersions.set(kind, version);
  }

  private projectPod(pod: KubernetesObject): KubernetesObject {
    return this.backend.podProjection === "network-policy" ? projectNetworkPolicyPod(pod) : pod;
  }

  private async listPods(signal: AbortSignal): Promise<KubernetesList<KubernetesObject>> {
    if (this.backend.podProjection !== "network-policy") return this.api.list(podCollectionPath, signal);
    // Each page is projected before the next response is read. Continuations
    // share a snapshot revision, which becomes the starting point for the watch.
    for (let attempt = 0; ; attempt++) {
      const items: KubernetesObject[] = [], seen = new Set<string>();
      let continuation: string | undefined, revision: string | undefined;
      try {
        do {
          const query = new URLSearchParams({ limit: "500" });
          if (continuation !== undefined) query.set("continue", continuation);
          const page = await this.api.list<KubernetesObject>(`${podCollectionPath}?${query}`, signal);
          const version = stringValue(page.metadata?.resourceVersion);
          if (version === undefined || version === "" || (revision !== undefined && version !== revision)) {
            throw new Error("NetworkPolicy Pod pages must share a resource version");
          }
          revision = version;
          for (const pod of page.items) items.push(this.projectPod(pod));
          continuation = stringValue(page.metadata?.continue) || undefined;
          if (continuation !== undefined) {
            if (seen.has(continuation)) throw new Error("NetworkPolicy Pod list repeated a continuation");
            seen.add(continuation);
          }
        } while (continuation !== undefined);
        return { metadata: { resourceVersion: revision }, items };
      } catch (error) {
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 410 || attempt > 0) throw error;
      }
    }
  }

  private async watchCollection(
    kind: "policies" | "namespaces" | "pods",
    path: string,
    signal: AbortSignal,
  ): Promise<void> {
    let relist = false;
    let delayMs = 250;
    while (!signal.aborted) {
      if (relist) {
        try {
          this.replaceCollection(kind, kind === "pods" ? await this.listPods(signal) : await this.api.list<KubernetesObject>(path, signal));
          relist = false;
          delayMs = 250;
          try {
            await this.sync(signal);
          } catch (error) {
            if (signal.aborted) return;
            console.error("NetworkPolicy relist reconciliation failed", error);
            this.scheduleSyncRetry(signal);
          }
        } catch (error) {
          if (signal.aborted) return;
          console.error("NetworkPolicy relist failed", error);
          await this.waitForRetry(delayMs, signal);
          delayMs = Math.min(delayMs * 2, 30_000);
          continue;
        }
      }
      const refresh = new AbortController();
      const watchSignal = AbortSignal.any([signal, refresh.signal]);
      // The API client resumes timed-out watches at their last resource version.
      // Spread safety relists across nodes and keep them within one hour.
      const timer = setTimeout(() => refresh.abort(), watchRefreshMs - Math.floor(Math.random() * watchRefreshJitterMs));
      const version = this.resourceVersions.get(kind);
      const query: Record<string, string> = version === undefined ? {} : { resourceVersion: version };
      try {
        let eventsSinceYield = 0;
        for await (const event of this.api.watch(path, query, watchSignal, { restartOnExpired: true, replayLastRevision: true })) {
          if (watchSignal.aborted) break;
          if (++eventsSinceYield === 256) {
            eventsSinceYield = 0;
            await new Promise<void>((resolve) => setImmediate(resolve));
            if (watchSignal.aborted) break;
          }
          const metadata = record(record(event.object)?.metadata);
          if (!stringValue(metadata?.resourceVersion) || (event.type !== "BOOKMARK" &&
            (!["ADDED", "MODIFIED", "DELETED"].includes(event.type) || !isKubernetesObject(event.object) ||
              objectKey(event.object) === undefined))) {
            throw new Error("NetworkPolicy watch event is missing a valid object or resource version");
          }
          if (event.type === "BOOKMARK") continue;
          try {
            if (this.applyEvent(kind, event)) this.requestWatchSync(signal);
          } catch (error) {
            if (signal.aborted) return;
            console.error("NetworkPolicy state update failed", error);
            this.scheduleSyncRetry(signal);
            break;
          }
        }
      } catch (error) {
        if (signal.aborted) return;
        if (!(error instanceof KubernetesApiError && error.statusCode === 410)) {
          console.error("NetworkPolicy watch failed", error);
          await this.waitForRetry(delayMs, signal);
          delayMs = Math.min(delayMs * 2, 30_000);
        }
      } finally {
        clearTimeout(timer);
      }
      relist = true;
    }
  }

  private applyEvent(kind: "policies" | "namespaces" | "pods", event: KubernetesWatchEvent): boolean {
    if (!isKubernetesObject(event.object)) return false;
    const object = kind === "pods" ? this.projectPod(event.object) : event.object;
    const key = objectKey(object);
    if (key === undefined) return false;
    const collection = kind === "policies" ? this.policies : kind === "namespaces" ? this.namespaces : this.pods;
    const previous = collection.get(key);
    if (kind === "pods") this.refreshOverlay(object);
    if (event.type === "DELETED") {
      collection.delete(key);
      if (kind === "pods") {
        const uid = uidOf(object);
        if (uid !== undefined) this.releasedUids.delete(uid);
      }
      return previous !== undefined;
    } else if (event.type === "ADDED" || event.type === "MODIFIED") {
      collection.set(key, object);
      return previous === undefined || this.collectionFingerprint(kind, previous) !== this.collectionFingerprint(kind, object);
    }
    return false;
  }

  private refreshOverlay(pod: KubernetesObject): void {
    const uid = uidOf(pod);
    const overlay = uid === undefined ? undefined : this.overlays.get(uid);
    if (uid === undefined || overlay === undefined) return;
    const status = record(overlay.status) ?? {};
    const refreshed: KubernetesObject = {
      ...pod,
      status: { ...record(pod.status), podIP: status.podIP, podIPs: status.podIPs },
    };
    if (this.podFingerprint(refreshed) === this.podFingerprint(overlay)) return;
    this.overlays.set(uid, refreshed);
    this.overlayFingerprints.delete(uid);
  }

  private collectionFingerprint(kind: "policies" | "namespaces" | "pods", object: KubernetesObject): string {
    if (kind === "pods") return this.podFingerprint(object) + ":" + (uidOf(object) ?? "");
    if (kind === "namespaces") return JSON.stringify([object.metadata.name, labelMap(object)]);
    return JSON.stringify([uidOf(object), object.metadata.namespace, object.spec]);
  }

  private waitForRetry(delayMs: number, signal: AbortSignal): Promise<void> {
    if (signal.aborted) return Promise.resolve();
    return new Promise<void>((resolvePromise) => {
      const finish = (): void => {
        clearTimeout(timer);
        signal.removeEventListener("abort", finish);
        resolvePromise();
      };
      const timer = setTimeout(finish, delayMs);
      signal.addEventListener("abort", finish, { once: true });
    });
  }

  private scheduleSyncRetry(signal: AbortSignal): void {
    if (signal.aborted || this.retryTimer !== undefined) return;
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      if (signal.aborted) return;
      void this.sync(signal).catch((error: unknown) => {
        if (signal.aborted) return;
        console.error("NetworkPolicy reconciliation retry failed", error);
        this.scheduleSyncRetry(signal);
      });
    }, this.retryDelayMs);
    this.retryTimer.unref();
    this.retryDelayMs = Math.min(this.retryDelayMs * 2, 5_000);
  }

  private currentPods(): KubernetesObject[] {
    const byUid = new Map<string, KubernetesObject>();
    for (const pod of this.pods.values()) {
      const uid = uidOf(pod);
      if (uid !== undefined && !this.releasedUids.has(uid)) byUid.set(uid, pod);
    }
    for (const [uid, pod] of this.overlays) {
      if (!this.releasedUids.has(uid)) byUid.set(uid, pod);
    }
    return [...byUid.values()];
  }

  private podFingerprint(pod: KubernetesObject): string {
    const spec = record(pod.spec) ?? {};
    const containers = [...records(spec.initContainers), ...records(spec.containers), ...records(spec.ephemeralContainers)]
      .map((container) => ({ name: container.name, ports: records(container.ports) }));
    return JSON.stringify({
      uid: uidOf(pod),
      namespace: pod.metadata.namespace,
      labels: labelMap(pod),
      nodeName: spec.nodeName,
      hostNetwork: spec.hostNetwork === true,
      addresses: podAddresses(pod),
      containers,
    });
  }

  private requestWatchSync(signal: AbortSignal): void {
    if (signal.aborted) return;
    this.watchSyncDirty = true;
    if (this.watchSyncTask !== undefined) return;
    const task = Promise.resolve().then(async () => {
      while (this.watchSyncDirty && !signal.aborted) {
        this.watchSyncDirty = false;
        try {
          await this.sync(signal);
        } catch (error) {
          if (signal.aborted) return;
          console.error("NetworkPolicy watch reconciliation failed", error);
          this.scheduleSyncRetry(signal);
        }
      }
    });
    this.watchSyncTask = task;
    const finish = (): void => {
      if (this.watchSyncTask !== task) return;
      this.watchSyncTask = undefined;
      if (this.watchSyncDirty && !signal.aborted) this.requestWatchSync(signal);
    };
    void task.then(finish, (error: unknown) => {
      if (!signal.aborted) {
        console.error("NetworkPolicy watch reconciliation failed", error);
        this.scheduleSyncRetry(signal);
      }
      finish();
    });
  }

  private sync(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return Promise.resolve();
    if (this.pendingSync !== undefined) {
      this.pendingSync.signals.add(signal);
      return this.pendingSync.promise;
    }
    const signals = new Set<AbortSignal | undefined>([signal]);
    const task = this.syncQueue.catch(() => undefined).then(async () => {
      if (this.pendingSync?.promise === task) this.pendingSync = undefined;
      if ([...signals].every((candidate) => candidate?.aborted === true)) return;
      const namespaces = new Map<string, KubernetesObject>();
      for (const namespace of this.namespaces.values()) {
        const name = stringValue(namespace.metadata.name);
        if (name !== undefined) namespaces.set(name, namespace);
      }
      const policies = [...this.policies.values()].map((object): NetworkPolicyPolicyState => {
        const spec = record(object.spec) ?? {};
        const namespace = stringValue(object.metadata.namespace) ?? "default";
        return { object, namespace, spec, policyTypes: policyTypes(spec) };
      });
      await this.backend.sync(policies, namespaces, this.currentPods(), this.nodeAddresses, this.nodeName);
      if (this.retryTimer !== undefined) clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
      this.retryDelayMs = 250;
    });
    this.pendingSync = { signals, promise: task };
    this.syncQueue = task;
    return task;
  }
}
