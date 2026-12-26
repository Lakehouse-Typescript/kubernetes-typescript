import { record, records } from "../api/json.js";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer, type Server as HttpServer } from "node:http";
import { mkdtemp, open, rm, writeFile, type FileHandle } from "node:fs/promises";
import { networkInterfaces, tmpdir } from "node:os";
import { join } from "node:path";
import { KubernetesApiClient, KubernetesApiError } from "./kubernetes-api-client.js";
import { listSnapshot } from "./list-pages.js";
import { ipAddressNumber, ipFamily, type IpFamily } from "./ip-address.js";
import { assertNetfilterRules, hostAddress } from "./host-address.js";
import { conntrackEndpointKey, reconcileUdpConntrack, type UdpConntrackPlan } from "./service-conntrack.js";
import { isKubernetesObject, type KubernetesObject } from "../api/types.js";

export { ipAddressNumber, ipFamily, type IpFamily } from "./ip-address.js";

type JsonRecord = Record<string, unknown>;
type NetfilterTable = "nat" | "filter";

const managedChainPrefix = "KTS-";
const natServiceChain = "KTS-SERVICES";
const natNodePortChain = "KTS-NODEPORTS";
const natPostroutingChain = "KTS-POSTROUTING";
const natMasqueradeChain = "KTS-MARK-MASQ";
const filterServiceChain = "KTS-SERVICES";
const filterExternalServiceChain = "KTS-EXTERNAL-SERVICES";
const masqueradeMark = "0x4000";
const masqueradeMarkMask = `${masqueradeMark}/${masqueradeMark}`;
const servicesPath = "/api/v1/services";
const endpointSlicesPath = "/apis/discovery.k8s.io/v1/endpointslices";

export interface IpCidr {
  family: IpFamily;
  cidr: string;
  prefix: number;
}


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringValues(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : [];
}

function addressCidr(address: string): string {
  return `${address}/${ipFamily(address) === 6 ? 128 : 32}`;
}

export function parseIpCidr(value: string): IpCidr | undefined {
  const match = /^([^/]+)\/(\d+)$/.exec(value.trim());
  if (match === null) return undefined;
  const parsed = hostAddress(match[1]);
  if (parsed === undefined) return undefined;
  const { family, address } = parsed;
  // An IPv4-mapped network counts its prefix from the start of the IPv6 address.
  const prefix = Number(match[2]) - (family === 4 && match[1]!.includes(":") ? 96 : 0);
  if (!Number.isInteger(prefix) || prefix < 0 || prefix > (family === 4 ? 32 : 128)) return undefined;
  return { family, cidr: `${address}/${prefix}`, prefix };
}

function hostAddresses(values: readonly string[]): string[] {
  return [...new Set(values.flatMap((value) => hostAddress(value)?.address ?? []))];
}

function nodePortDestinationMatches(family: IpFamily, addresses: IpCidr[]): string[] {
  if (addresses.length === 0) return ["-m addrtype --dst-type LOCAL"];
  return addresses
    .filter((address) => address.family === family)
    .map((address) => `-m addrtype --dst-type LOCAL -d ${address.cidr}`);
}

export function addressMatchesCidr(address: string, cidr: IpCidr): boolean {
  const parsed = ipAddressNumber(address);
  if (parsed === undefined || parsed.family !== cidr.family) return false;
  const bits = cidr.family === 4 ? 32 : 128;
  const hostBits = BigInt(bits - cidr.prefix);
  const network = ipAddressNumber(cidr.cidr.slice(0, cidr.cidr.lastIndexOf("/")));
  if (network === undefined) return false;
  return (parsed.value >> hostBits) === (network.value >> hostBits);
}

interface HealthCheckListenAddress {
  host: string;
  family: IpFamily;
}

function healthCheckListenAddresses(nodePortAddresses: IpCidr[]): HealthCheckListenAddress[] {
  if (nodePortAddresses.length === 0) {
    return [
      { host: "0.0.0.0", family: 4 },
      { host: "::", family: 6 },
    ];
  }
  const matches = new Map<string, HealthCheckListenAddress>();
  for (const addresses of Object.values(networkInterfaces())) {
    for (const address of addresses ?? []) {
      const family = address.family === "IPv4" ? 4 : address.family === "IPv6" ? 6 : undefined;
      if (family === undefined || !nodePortAddresses.some((cidr) => addressMatchesCidr(address.address, cidr))) continue;
      matches.set(`${family}/${address.address}`, { host: address.address, family });
    }
  }
  return [...matches.values()].sort((left, right) => `${left.family}/${left.host}`.localeCompare(`${right.family}/${right.host}`));
}

function hash(value: string): string {
  return createHash("sha256").update(value).digest("hex").slice(0, 16).toUpperCase();
}

function namedChain(kind: "SVC" | "EXT" | "SEP", identity: string): string {
  return `${managedChainPrefix}${kind}-${hash(identity)}`;
}

function servicePortIdentity(service: KubernetesObject, port: JsonRecord, protocol: string): string {
  return [
    stringValue(service.metadata.namespace) ?? "",
    stringValue(service.metadata.name) ?? "",
    stringValue(port.name) ?? "",
    protocol,
  ].join("/");
}

export function serviceClusterIps(service: KubernetesObject): string[] {
  const spec = record(service.spec) ?? {};
  const values = stringValues(spec.clusterIPs);
  return hostAddresses(values.length > 0 ? values : [stringValue(spec.clusterIP) ?? ""]);
}

export function serviceUsesDefaultProxy(service: KubernetesObject): boolean {
  const labels = record(service.metadata.labels) ?? {};
  return !Object.hasOwn(labels, "service.kubernetes.io/service-proxy-name");
}

export function serviceExternalIps(service: KubernetesObject): string[] {
  const spec = record(service.spec) ?? {};
  return hostAddresses([...stringValues(spec.externalIPs), ...serviceLoadBalancerIps(service)]);
}

export function serviceLoadBalancerIps(service: KubernetesObject): string[] {
  const status = record(service.status) ?? {};
  const loadBalancer = record(status.loadBalancer) ?? {};
  const ingressIps = records(loadBalancer.ingress).flatMap((ingress) => {
    const address = stringValue(ingress.ip);
    return (ingress.ipMode === undefined || ingress.ipMode === null || ingress.ipMode === "VIP") &&
      address !== undefined ? [address] : [];
  });
  return hostAddresses(ingressIps);
}

function serviceProtocol(port: JsonRecord): string | undefined {
  const value = stringValue(port.protocol) ?? "TCP";
  return value === "TCP" || value === "UDP" || value === "SCTP" ? value.toLowerCase() : undefined;
}

export interface EndpointTarget {
  address: string;
  port: number;
  nodeName?: string;
  zone?: string;
  topologyHints?: string[];
  nodeHints?: string[];
}

interface EndpointSets {
  ready: EndpointTarget[];
  serving: EndpointTarget[];
  terminatingServing: EndpointTarget[];
}

export function indexEndpointSlices(slices: KubernetesObject[]): Map<string, KubernetesObject[]> {
  const indexed = new Map<string, KubernetesObject[]>();
  for (const slice of slices) {
    const namespace = stringValue(slice.metadata.namespace);
    const serviceName = stringValue(record(slice.metadata.labels)?.["kubernetes.io/service-name"]);
    if (namespace === undefined || serviceName === undefined) continue;
    const key = `${namespace}/${serviceName}`;
    const entries = indexed.get(key) ?? [];
    entries.push(slice);
    indexed.set(key, entries);
  }
  return indexed;
}

export function endpointSetsForPort(
  servicePort: JsonRecord,
  family: IpFamily,
  slices: KubernetesObject[],
): EndpointSets {
  const portName = stringValue(servicePort.name) ?? "";
  const protocol = stringValue(servicePort.protocol) ?? "TCP";
  const targets = new Map<string, { target: EndpointTarget; ready: boolean; serving: boolean; terminating: boolean }>();
  const hintNames = (value: unknown): string[] | undefined => {
    const names = records(value).flatMap((entry) => {
      const name = stringValue(entry.name);
      return name === undefined || name === "" ? [] : [name];
    });
    return names.length === 0 ? undefined : names;
  };

  for (const slice of slices) {
    const ports = records(slice.ports).flatMap((slicePort) => {
      const number = slicePort.port;
      return (stringValue(slicePort.name) ?? "") === portName && (stringValue(slicePort.protocol) ?? "TCP") === protocol &&
          typeof number === "number" && Number.isInteger(number) && number > 0 && number <= 65_535 ? [number] : [];
    });
    if (ports.length === 0) continue;
    for (const endpoint of records(slice.endpoints)) {
      const parsed = hostAddress(stringValues(endpoint.addresses)[0]);
      if (parsed?.family !== family) continue;
      const address = parsed.address;
      const conditions = record(endpoint.conditions) ?? {};
      const hints = record(endpoint.hints) ?? {};
      const nodeName = stringValue(endpoint.nodeName);
      const zone = stringValue(endpoint.zone);
      const topologyHints = hintNames(hints.forZones);
      const nodeHints = hintNames(hints.forNodes);
      const terminating = conditions.terminating === true;
      for (const port of ports) {
        const key = address + "/" + port;
        if (terminating && targets.has(key)) continue;
        targets.set(key, {
          target: {
            address, port,
            ...(nodeName === undefined ? {} : { nodeName }),
            ...(zone === undefined ? {} : { zone }),
            ...(topologyHints === undefined ? {} : { topologyHints }),
            ...(nodeHints === undefined ? {} : { nodeHints }),
          },
          ready: conditions.ready !== false,
          serving: conditions.serving !== false,
          terminating,
        });
      }
    }
  }

  const ordered = [...targets.values()].sort((left, right) =>
    (left.target.address + "/" + left.target.port).localeCompare(right.target.address + "/" + right.target.port));
  return {
    ready: ordered.filter((endpoint) => endpoint.ready).map((endpoint) => endpoint.target),
    serving: ordered.filter((endpoint) => endpoint.serving).map((endpoint) => endpoint.target),
    terminatingServing: ordered.filter((endpoint) => endpoint.serving && endpoint.terminating).map((endpoint) => endpoint.target),
  };
}

export function topologyPreferredTargets(
  endpoints: EndpointTarget[],
  nodeName: string,
  nodeZone: string | undefined,
): EndpointTarget[] {
  if (endpoints.length === 0) return endpoints;
  if (endpoints.every((endpoint) => (endpoint.nodeHints?.length ?? 0) > 0)) {
    const hinted = endpoints.filter((endpoint) => endpoint.nodeHints?.includes(nodeName));
    if (hinted.length > 0) return hinted;
  }
  if (nodeZone !== undefined && endpoints.every((endpoint) => (endpoint.topologyHints?.length ?? 0) > 0)) {
    const hinted = endpoints.filter((endpoint) => endpoint.topologyHints?.includes(nodeZone));
    if (hinted.length > 0) return hinted;
  }
  return endpoints;
}

export function trafficPolicyTargets(
  endpoints: EndpointSets, nodeName: string, nodeZone: string | undefined,
): { cluster: EndpointTarget[]; local: EndpointTarget[] } {
  const localReady = endpoints.ready.filter((endpoint) => endpoint.nodeName === nodeName);
  return {
    cluster: endpoints.ready.length > 0 ? topologyPreferredTargets(endpoints.ready, nodeName, nodeZone) : endpoints.terminatingServing,
    local: localReady.length > 0 ? localReady : endpoints.terminatingServing.filter((endpoint) => endpoint.nodeName === nodeName),
  };
}

function healthCheckEndpointCounts(
  endpointSlices: KubernetesObject[], nodeName: string, definitions: ReadonlyMap<string, HealthCheckDefinition>,
): Map<string, number> {
  const endpointKeys = new Map<string, Set<string>>();
  for (const slice of endpointSlices) {
    const namespace = stringValue(slice.metadata.namespace);
    const serviceName = stringValue(record(slice.metadata.labels)?.["kubernetes.io/service-name"]);
    if (namespace === undefined || serviceName === undefined) continue;
    const serviceKey = `${namespace}/${serviceName}`;
    if (!definitions.has(serviceKey)) continue;
    const keys = endpointKeys.get(serviceKey) ?? new Set<string>();
    for (const endpoint of records(slice.endpoints)) {
      const conditions = record(endpoint.conditions) ?? {};
      if (stringValue(endpoint.nodeName) !== nodeName || conditions.ready === false) continue;
      const targetRef = record(endpoint.targetRef) ?? {};
      const uid = stringValue(targetRef.uid);
      const addresses = stringValues(endpoint.addresses).sort();
      const endpointKey = uid ?? addresses.join(",");
      if (endpointKey !== "") keys.add(endpointKey);
    }
    if (keys.size > 0) endpointKeys.set(serviceKey, keys);
  }
  return new Map([...endpointKeys].map(([key, keys]) => [key, keys.size]));
}

interface HealthCheckDefinition {
  key: string;
  namespace: string;
  name: string;
  port: number;
}

function healthCheckDefinitions(services: KubernetesObject[]): HealthCheckDefinition[] {
  return services.flatMap((service) => {
    if (!serviceUsesDefaultProxy(service)) return [];
    const spec = record(service.spec) ?? {};
    const port = spec.healthCheckNodePort;
    const namespace = stringValue(service.metadata.namespace);
    const name = stringValue(service.metadata.name);
    if (spec.type !== "LoadBalancer" || spec.externalTrafficPolicy !== "Local" ||
      typeof port !== "number" || !Number.isInteger(port) || port < 1 || port > 65_535 ||
      namespace === undefined || name === undefined) return [];
    return [{ key: `${namespace}/${name}`, namespace, name, port }];
  });
}

interface HealthCheckState extends HealthCheckDefinition {
  localEndpoints: number;
  servers: Map<string, HttpServer>;
}

export class ServiceHealthCheckServer {
  private readonly services = new Map<string, HealthCheckState>();
  private proxyHealthy = false;

  constructor(private nodePortAddresses: IpCidr[]) {}

  setNodePortAddresses(addresses: IpCidr[]): void {
    this.nodePortAddresses = addresses;
  }

  setProxyHealthy(healthy: boolean): void {
    this.proxyHealthy = healthy;
  }

  async sync(services: KubernetesObject[], endpointSlices: KubernetesObject[], nodeName: string): Promise<void> {
    const definitions = new Map(healthCheckDefinitions(services).map((definition) => [definition.key, definition]));
    for (const [key, current] of this.services) {
      const next = definitions.get(key);
      if (next === undefined || next.port !== current.port) {
        await this.closeState(current);
        this.services.delete(key);
      }
    }

    if (definitions.size === 0) return;
    const counts = healthCheckEndpointCounts(endpointSlices, nodeName, definitions);
    const addresses = healthCheckListenAddresses(this.nodePortAddresses);
    for (const definition of definitions.values()) {
      let state = this.services.get(definition.key);
      if (state === undefined) {
        state = { ...definition, localEndpoints: 0, servers: new Map() };
        this.services.set(definition.key, state);
      }
      state.localEndpoints = counts.get(definition.key) ?? 0;
      const desiredAddresses = new Map(addresses.map((address) => [`${address.family}/${address.host}`, address]));
      for (const [addressKey, server] of state.servers) {
        if (desiredAddresses.has(addressKey)) continue;
        await this.closeServer(server);
        state.servers.delete(addressKey);
      }
      for (const [addressKey, address] of desiredAddresses) {
        if (state.servers.has(addressKey)) continue;
        await this.listen(state, addressKey, address);
      }
      if (state.servers.size === 0) {
        console.error(`Service health check for ${definition.key} has no matching local Node addresses`);
      }
    }
  }

  async stop(): Promise<void> {
    await Promise.all([...this.services.values()].map((state) => this.closeState(state)));
    this.services.clear();
  }

  private async listen(state: HealthCheckState, addressKey: string, address: HealthCheckListenAddress): Promise<void> {
    const server = createServer((_request, response) => {
      const healthy = this.proxyHealthy && state.localEndpoints > 0;
      response.statusCode = healthy ? 200 : 503;
      response.setHeader("Content-Type", "application/json");
      response.setHeader("X-Content-Type-Options", "nosniff");
      response.setHeader("X-Load-Balancing-Endpoint-Weight", String(state.localEndpoints));
      response.end(`${JSON.stringify({
        service: { namespace: state.namespace, name: state.name },
        localEndpoints: state.localEndpoints,
        serviceProxyHealthy: this.proxyHealthy,
      }, null, 2)}\n`);
    });
    server.on("error", (error) => {
      state.servers.delete(addressKey);
      console.error(`Service health check server failed for ${state.key} on ${address.host}:${state.port}`, error);
    });
    try {
      await new Promise<void>((resolvePromise, rejectPromise) => {
        const onListenError = (error: Error): void => {
          server.removeListener("listening", onListening);
          rejectPromise(error);
        };
        const onListening = (): void => {
          server.removeListener("error", onListenError);
          resolvePromise();
        };
        server.once("error", onListenError);
        server.once("listening", onListening);
        const options = address.family === 6
          ? { host: address.host, port: state.port, ipv6Only: true }
          : { host: address.host, port: state.port };
        server.listen(options);
      });
      state.servers.set(addressKey, server);
    } catch (error) {
      console.error(`Service health check server failed to listen for ${state.key} on ${address.host}:${state.port}`, error);
    }
  }

  private async closeState(state: HealthCheckState): Promise<void> {
    await Promise.all([...state.servers.values()].map((server) => this.closeServer(server)));
    state.servers.clear();
  }

  private async closeServer(server: HttpServer): Promise<void> {
    server.closeAllConnections();
    await new Promise<void>((resolvePromise) => server.close(() => resolvePromise()));
  }
}

export interface FamilyPlan {
  family: IpFamily;
  active: boolean;
  nat: Map<string, string[]>;
  filter: Map<string, string[]>;
  endpointProtocols: Map<string, string>;
}

function appendRule(chains: Map<string, string[]>, chain: string, rule: string): void {
  const rules = chains.get(chain);
  if (rules === undefined) throw new Error(`service proxy generated a rule for undeclared chain ${chain}`);
  rules.push(rule);
}

function dnatAddress(target: EndpointTarget): string {
  const destination = ipFamily(target.address) === 6 ? `[${target.address}]` : target.address;
  return `${destination}:${target.port}`;
}

function destinationRule(address: string, protocol: string, port: number, target: string): string {
  return `-d ${addressCidr(address)} -p ${protocol} --dport ${port} -j ${target}`;
}

function affinityTimeout(service: KubernetesObject): number | undefined {
  const spec = record(service.spec) ?? {};
  if (spec.sessionAffinity !== "ClientIP") return undefined;
  const config = record(spec.sessionAffinityConfig) ?? {};
  const clientIP = record(config.clientIP) ?? {};
  const timeout = clientIP.timeoutSeconds;
  return typeof timeout === "number" && Number.isInteger(timeout) && timeout > 0 && timeout <= 86_400
    ? timeout
    : 10_800;
}

function buildDispatcher(
  plan: FamilyPlan,
  chain: string,
  targets: EndpointTarget[],
  identity: string,
  timeout: number | undefined,
  protocol: string,
): void {
  if (targets.length === 0) return;
  const endpoints = targets.map((target) => {
    const endpointIdentity = `${identity}/${target.address}/${target.port}`;
    const endpointChain = namedChain("SEP", endpointIdentity);
    plan.endpointProtocols.set(endpointChain, protocol);
    const affinityName = timeout === undefined ? undefined : `KTS${hash(endpointIdentity).slice(0, 13)}`;
    if (affinityName !== undefined) {
      appendRule(plan.nat, chain,
        `-m recent --name ${affinityName} --rcheck --seconds ${timeout} --reap -j ${endpointChain}`);
    }
    if (!plan.nat.has(endpointChain)) {
      plan.nat.set(endpointChain, []);
      if (affinityName !== undefined) appendRule(plan.nat, endpointChain, `-m recent --name ${affinityName} --set`);
      appendRule(plan.nat, endpointChain, `-s ${addressCidr(target.address)} -j ${natMasqueradeChain}`);
      appendRule(plan.nat, endpointChain, `-p ${protocol} -j DNAT --to-destination ${dnatAddress(target)}`);
    }
    return endpointChain;
  });

  for (let index = 0; index < endpoints.length - 1; index += 1) {
    const endpointChain = endpoints[index];
    if (endpointChain === undefined) continue;
    const probability = (1 / (endpoints.length - index)).toFixed(10);
    appendRule(plan.nat, chain,
      `-m statistic --mode random --probability ${probability} -j ${endpointChain}`);
  }
  const finalEndpointChain = endpoints[endpoints.length - 1];
  if (finalEndpointChain !== undefined) appendRule(plan.nat, chain, `-j ${finalEndpointChain}`);
}

function emptyFamilyPlan(family: IpFamily): FamilyPlan {
  return {
    family,
    active: false,
    endpointProtocols: new Map(),
    nat: new Map([
      [natServiceChain, []],
      [natNodePortChain, []],
      [natPostroutingChain, [`-m mark --mark ${masqueradeMarkMask} -j MASQUERADE`]],
      [natMasqueradeChain, [`-j MARK --or-mark ${masqueradeMark}`]],
    ]),
    filter: new Map([
      [filterServiceChain, []],
      [filterExternalServiceChain, []],
    ]),
  };
}

export function buildFamilyPlan(
  family: IpFamily,
  services: KubernetesObject[],
  endpointSlices: KubernetesObject[],
  nodeName: string,
  nodeZone: string | undefined,
  nodePortAddresses: IpCidr[],
  nodePortsDisabled = false,
): FamilyPlan {
  const plan = emptyFamilyPlan(family);
  const slicesByService = indexEndpointSlices(endpointSlices);
  const nodePortMatches = nodePortsDisabled ? [] : nodePortDestinationMatches(family, nodePortAddresses);
  let hasNodePorts = false;

  const orderedServices = [...services].sort((left, right) => {
    const leftKey = `${stringValue(left.metadata.namespace) ?? ""}/${stringValue(left.metadata.name) ?? ""}`;
    const rightKey = `${stringValue(right.metadata.namespace) ?? ""}/${stringValue(right.metadata.name) ?? ""}`;
    return leftKey.localeCompare(rightKey);
  });

  for (const service of orderedServices) {
    const spec = record(service.spec) ?? {};
    if (!serviceUsesDefaultProxy(service) || spec.type === "ExternalName") continue;
    const clusterIps = serviceClusterIps(service);
    const externalIps = serviceExternalIps(service);
    const loadBalancerIps = serviceLoadBalancerIps(service);
    const familyClusterIps = clusterIps.filter((address) => ipFamily(address) === family);
    const familyExternalIps = externalIps.filter((address) => ipFamily(address) === family);
    const familyLoadBalancerIps = loadBalancerIps.filter((address) => ipFamily(address) === family);
    const sourceRangeValues = stringValues(spec.loadBalancerSourceRanges);
    const sourceRanges = sourceRangeValues.flatMap((value) => {
      const parsed = parseIpCidr(value);
      return parsed === undefined ? [] : [parsed];
    });
    const hasLoadBalancerSourceRanges = sourceRangeValues.length > 0;
    const serviceKey = `${stringValue(service.metadata.namespace) ?? ""}/${stringValue(service.metadata.name) ?? ""}`;
    const ports = records(spec.ports);
    const familyNodePorts = ports.some((port) => {
      const nodePort = port.nodePort;
      return (spec.type === "NodePort" || spec.type === "LoadBalancer") &&
        typeof nodePort === "number" && Number.isInteger(nodePort) && nodePort > 0 && nodePort <= 65_535 &&
        nodePortMatches.length > 0 && clusterIps.some((address) => ipFamily(address) === family);
    });
    if (familyClusterIps.length === 0 && familyExternalIps.length === 0 && !familyNodePorts) continue;
    plan.active = true;
    const nodePortFamilies = new Set(clusterIps.flatMap((address) => {
      const addressFamily = ipFamily(address);
      return addressFamily === undefined ? [] : [addressFamily];
    }));
    const serviceSlices = slicesByService.get(serviceKey) ?? [];

    ports.forEach((servicePort) => {
      const protocol = serviceProtocol(servicePort);
      const number = servicePort.port;
      if (protocol === undefined || typeof number !== "number" || !Number.isInteger(number) || number < 1 || number > 65_535) return;
      const identity = servicePortIdentity(service, servicePort, protocol);
      const internalDispatch = namedChain("SVC", `internal/${identity}`);
      const externalDispatch = namedChain("SVC", `external/${identity}`);
      const clusterDispatch = spec.internalTrafficPolicy === "Local"
        ? namedChain("SVC", `cluster/${identity}`) : internalDispatch;
      const externalTraffic = namedChain("EXT", identity);
      plan.nat.set(internalDispatch, []);
      plan.nat.set(externalDispatch, []);
      if (clusterDispatch !== internalDispatch) plan.nat.set(clusterDispatch, []);
      plan.nat.set(externalTraffic, []);

      const endpointSets = endpointSetsForPort(servicePort, family, serviceSlices);
      const targets = trafficPolicyTargets(endpointSets, nodeName, nodeZone);
      const internalTargets = spec.internalTrafficPolicy === "Local" ? targets.local : targets.cluster;
      const externalTargets = spec.externalTrafficPolicy === "Local" ? targets.local : targets.cluster;
      const timeout = affinityTimeout(service);
      buildDispatcher(plan, internalDispatch, internalTargets, identity, timeout, protocol);
      buildDispatcher(plan, externalDispatch, externalTargets, identity, timeout, protocol);
      if (clusterDispatch !== internalDispatch) {
        buildDispatcher(plan, clusterDispatch, targets.cluster, identity, timeout, protocol);
      }

      if (spec.externalTrafficPolicy === "Local") {
        if (targets.cluster.length > 0) {
          appendRule(plan.nat, externalTraffic, `-m addrtype --src-type LOCAL -j ${natMasqueradeChain}`);
          appendRule(plan.nat, externalTraffic, `-m addrtype --src-type LOCAL -j ${clusterDispatch}`);
        }
      } else if (externalTargets.length > 0) {
        appendRule(plan.nat, externalTraffic, `-j ${natMasqueradeChain}`);
      }
      if (externalTargets.length > 0) {
        appendRule(plan.nat, externalTraffic, `-j ${externalDispatch}`);
      }

      const hasEndpoints = targets.cluster.length > 0 || targets.local.length > 0;
      const internalFilter = hasEndpoints ? "DROP" : "REJECT";
      const externalFilter = hasEndpoints ? "DROP" : "REJECT";
      for (const address of familyClusterIps) {
        if (internalTargets.length > 0) {
          appendRule(plan.nat, natServiceChain, destinationRule(address, protocol, number, internalDispatch));
        }
        if (internalTargets.length === 0) {
          appendRule(plan.filter, filterServiceChain,
            destinationRule(address, protocol, number, internalFilter));
        }
      }

      for (const address of familyExternalIps) {
        const isLoadBalancerVip = familyLoadBalancerIps.includes(address);
        if (hasEndpoints && isLoadBalancerVip && hasLoadBalancerSourceRanges) {
          for (const sourceRange of sourceRanges) {
            if (sourceRange.family !== family) continue;
            appendRule(plan.nat, natServiceChain,
              `-s ${sourceRange.cidr} ${destinationRule(address, protocol, number, externalTraffic)}`);
          }
        } else if (hasEndpoints) {
          appendRule(plan.nat, natServiceChain, destinationRule(address, protocol, number, externalTraffic));
        }
        if (hasEndpoints && isLoadBalancerVip && hasLoadBalancerSourceRanges) {
          if (externalTargets.length === 0) {
            for (const sourceRange of sourceRanges) {
              if (sourceRange.family !== family) continue;
              appendRule(plan.filter, filterServiceChain,
                `-s ${sourceRange.cidr} ${destinationRule(address, protocol, number, externalFilter)}`);
            }
          }
          appendRule(plan.filter, filterServiceChain, destinationRule(address, protocol, number, "DROP"));
        } else if (externalTargets.length === 0) {
          appendRule(plan.filter, filterServiceChain,
            destinationRule(address, protocol, number, externalFilter));
        }
      }

      const nodePort = servicePort.nodePort;
      if ((spec.type === "NodePort" || spec.type === "LoadBalancer") &&
        typeof nodePort === "number" && Number.isInteger(nodePort) && nodePort > 0 && nodePort <= 65_535 &&
        nodePortFamilies.has(family) && nodePortMatches.length > 0) {
        appendRule(plan.nat, natNodePortChain, `-p ${protocol} --dport ${nodePort} -j ${externalTraffic}`);
        if (externalTargets.length === 0) {
          for (const destinationMatch of nodePortMatches) {
            appendRule(plan.filter, filterExternalServiceChain,
              `${destinationMatch} -p ${protocol} --dport ${nodePort} -j ${externalFilter}`);
          }
        }
      }
    });

    if (familyNodePorts) hasNodePorts = true;
  }

  // One jump serves every Service. It comes last so that Service addresses
  // assigned to this node win over node ports.
  if (hasNodePorts) {
    for (const destinationMatch of nodePortMatches) {
      appendRule(plan.nat, natServiceChain, `${destinationMatch} -j ${natNodePortChain}`);
    }
  }
  return plan;
}

interface CommandOptions {
  input?: string;
  inputFromFile?: boolean;
  signal?: AbortSignal;
  timeoutMs?: number;
}

class MissingBinaryError extends Error {
  constructor(binary: string, cause: unknown) {
    super(`required host networking command ${JSON.stringify(binary)} is unavailable`, { cause });
    this.name = "MissingBinaryError";
  }
}

// Node connects a child's stdin through a socket, and nft 1.0.x refuses to read
// rules from one. An unlinked private file works with every release. /run is
// preferred because a full disk must not stop rule updates.
async function openInputFile(contents: string): Promise<FileHandle> {
  let directory: string;
  try { directory = await mkdtemp("/run/kubernetes-typescript-"); }
  catch { directory = await mkdtemp(join(tmpdir(), "kubernetes-typescript-")); }
  try {
    const path = join(directory, "input");
    await writeFile(path, contents, { mode: 0o600, flag: "wx" });
    return await open(path, "r");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

export async function runCommand(command: string, args: string[], options: CommandOptions = {}): Promise<string> {
  if (options.inputFromFile !== true) return executeCommand(command, args, options);
  const file = await openInputFile(options.input ?? "");
  try {
    return await executeCommand(command, args, options, file.fd);
  } finally {
    await file.close();
  }
}

async function executeCommand(command: string, args: string[], options: CommandOptions, inputFd?: number): Promise<string> {
  if (options.signal?.aborted) throw new DOMException("service proxy command was aborted", "AbortError");
  const timeoutMs = options.timeoutMs ?? 30_000;
  return new Promise<string>((resolvePromise, rejectPromise) => {
    const child = spawn(command, args, { stdio: [inputFd ?? "pipe", "pipe", "pipe"], windowsHide: true });
    let stdout = "";
    let stderr = "";
    let stdoutBytes = 0;
    let stderrBytes = 0;
    let timedOut = false;
    let outputLimitReached = false;
    let settled = false;
    let killTimer: NodeJS.Timeout | undefined;
    const finish = (error?: Error): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timeoutTimer);
      if (killTimer !== undefined) clearTimeout(killTimer);
      options.signal?.removeEventListener("abort", abort);
      if (error !== undefined) rejectPromise(error);
      else resolvePromise(stdout);
    };
    const abort = (): void => {
      child.kill("SIGTERM");
      killTimer = setTimeout(() => child.kill("SIGKILL"), 1_000);
    };
    const timeoutTimer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGTERM");
      killTimer = setTimeout(() => child.kill("SIGKILL"), 1_000);
    }, timeoutMs);
    const retainOutput = (chunk: Buffer | string, currentBytes: number): { value: string; bytes: number } => {
      const bytes = Buffer.byteLength(chunk);
      if (currentBytes + bytes > 64 * 1024 * 1024) {
        outputLimitReached = true;
        child.kill("SIGKILL");
        return { value: "", bytes: currentBytes };
      }
      return { value: chunk.toString(), bytes };
    };

    // Without free file descriptors the child has no streams, only an error event.
    child.once("error", (error: NodeJS.ErrnoException) => {
      finish(error.code === "ENOENT" ? new MissingBinaryError(command, error) : error);
    });
    child.stdout?.setEncoding("utf8");
    child.stderr?.setEncoding("utf8");
    child.stdout?.on("data", (chunk: string) => {
      const retained = retainOutput(chunk, stdoutBytes);
      stdout += retained.value;
      stdoutBytes += retained.bytes;
    });
    child.stderr?.on("data", (chunk: string) => {
      const retained = retainOutput(chunk, stderrBytes);
      stderr += retained.value;
      stderrBytes += retained.bytes;
    });
    child.stdin?.on("error", () => undefined);
    child.once("close", (code, signal) => {
      if (timedOut) {
        finish(new Error(`${command} timed out after ${timeoutMs} milliseconds`));
      } else if (options.signal?.aborted) {
        finish(new DOMException("service proxy command was aborted", "AbortError"));
      } else if (outputLimitReached) {
        finish(new Error(`${command} exceeded the 64 MiB output limit`));
      } else if (code !== 0) {
        finish(new Error(`${command} exited with ${code ?? signal}: ${stderr.trim()}`));
      } else {
        finish();
      }
    });
    options.signal?.addEventListener("abort", abort, { once: true });
    if (options.signal?.aborted) abort();
    child.stdin?.end(options.input);
  });
}

function savedChainNames(output: string): Set<string> {
  return new Set(output.split("\n").flatMap((line) => {
    const match = /^:([A-Za-z0-9_.+-]+)\s/.exec(line);
    return match === null ? [] : [match[1] as string];
  }));
}

function tableScript(
  table: NetfilterTable,
  desired: Map<string, string[]>,
  existing: Set<string>,
): string {
  const managedExisting = [...existing].filter((chain) => chain.startsWith(managedChainPrefix)).sort();
  const desiredNames = [...desired.keys()].sort();
  const declarations = desiredNames
    .filter((chain) => !existing.has(chain))
    .map((chain) => `:${chain} - [0:0]`);
  const flushes = [...new Set([...managedExisting, ...desiredNames])].sort().map((chain) => `-F ${chain}`);
  const rules = desiredNames.flatMap((chain) => {
    const chainRules = desired.get(chain) ?? [];
    assertNetfilterRules(chain, chainRules);
    return chainRules.map((rule) => `-A ${chain} ${rule}`);
  });
  const deletions = managedExisting
    .filter((chain) => !desired.has(chain) && chain !== natServiceChain && chain !== filterServiceChain)
    .map((chain) => `-X ${chain}`);
  return [`*${table}`, ...declarations, ...flushes, ...rules, ...deletions, "COMMIT", ""].join("\n");
}

interface FamilyBinaries {
  command: string;
  save: string;
  restore: string;
}

export interface LinuxIptablesServiceProxyOptions {
  iptablesBinary?: string;
  iptablesSaveBinary?: string;
  iptablesRestoreBinary?: string;
  ip6tablesBinary?: string;
  ip6tablesSaveBinary?: string;
  ip6tablesRestoreBinary?: string;
  nodePortAddresses?: string[];
}

export class LinuxIptablesServiceProxyBackend {
  private readonly binaries: Record<IpFamily, FamilyBinaries>;
  private readonly nodePortAddresses: IpCidr[];
  private readonly healthChecks: ServiceHealthCheckServer;

  constructor(options: LinuxIptablesServiceProxyOptions = {}) {
    this.nodePortAddresses = (options.nodePortAddresses ?? []).map((value) => {
      const parsed = parseIpCidr(value);
      if (parsed === undefined) throw new Error(`NodePort address ${JSON.stringify(value)} must be a valid IPv4 or IPv6 CIDR`);
      return parsed;
    });
    this.healthChecks = new ServiceHealthCheckServer(this.nodePortAddresses);
    this.binaries = {
      4: {
        command: options.iptablesBinary ?? "iptables",
        save: options.iptablesSaveBinary ?? "iptables-save",
        restore: options.iptablesRestoreBinary ?? "iptables-restore",
      },
      6: {
        command: options.ip6tablesBinary ?? "ip6tables",
        save: options.ip6tablesSaveBinary ?? "ip6tables-save",
        restore: options.ip6tablesRestoreBinary ?? "ip6tables-restore",
      },
    };
  }

  async sync(
    services: KubernetesObject[],
    endpointSlices: KubernetesObject[],
    nodeName: string,
    nodeZone: string | undefined,
    signal: AbortSignal,
  ): Promise<void> {
    const plans = ([4, 6] as const).map((family) =>
      buildFamilyPlan(family, services, endpointSlices, nodeName, nodeZone, this.nodePortAddresses));
    await this.syncPlans(plans, services, endpointSlices, nodeName, signal);
  }

  async syncPlans(
    plans: readonly FamilyPlan[], services: KubernetesObject[], endpointSlices: KubernetesObject[],
    nodeName: string, signal: AbortSignal,
  ): Promise<void> {
    if (process.platform !== "linux") throw new Error("the Linux service proxy requires a Linux node");
    try {
      for (const plan of plans) {
        if (signal.aborted) return;
        await this.syncFamily(plan, signal);
      }
      if (signal.aborted) return;
      await this.healthChecks.sync(services, endpointSlices, nodeName);
      this.healthChecks.setProxyHealthy(true);
    } catch (error) {
      this.healthChecks.setProxyHealthy(false);
      throw error;
    }
  }

  async stop(): Promise<void> {
    this.healthChecks.setProxyHealthy(false);
    await this.healthChecks.stop();
  }

  private async syncFamily(plan: FamilyPlan, signal: AbortSignal): Promise<void> {
    const binaries = this.binaries[plan.family];
    let existingNat: Set<string>;
    let existingFilter: Set<string>;
    try {
      const [natOutput, filterOutput] = await Promise.all([
        runCommand(binaries.save, ["--table", "nat"], { signal }),
        runCommand(binaries.save, ["--table", "filter"], { signal }),
      ]);
      existingNat = savedChainNames(natOutput);
      existingFilter = savedChainNames(filterOutput);
    } catch (error) {
      if (plan.family === 6 && !plan.active && error instanceof MissingBinaryError) return;
      throw error;
    }

    const hasManagedChains = [...existingNat, ...existingFilter].some((chain) => chain.startsWith(managedChainPrefix));
    if (!plan.active && !hasManagedChains) return;

    const natScript = tableScript("nat", plan.nat, existingNat);
    const filterScript = tableScript("filter", plan.filter, existingFilter);
    await Promise.all([
      runCommand(binaries.restore, ["--wait", "5", "--noflush"], { input: natScript, signal }),
      runCommand(binaries.restore, ["--wait", "5", "--noflush"], { input: filterScript, signal }),
    ]);

    await Promise.all([
      this.ensureHook(binaries, "nat", "PREROUTING", natServiceChain, signal),
      this.ensureHook(binaries, "nat", "OUTPUT", natServiceChain, signal),
      this.ensureHook(binaries, "nat", "POSTROUTING", natPostroutingChain, signal),
      this.ensureHook(binaries, "filter", "INPUT", filterServiceChain, signal),
      this.ensureHook(binaries, "filter", "FORWARD", filterServiceChain, signal),
      this.ensureHook(binaries, "filter", "OUTPUT", filterServiceChain, signal),
      this.ensureHook(binaries, "filter", "INPUT", filterExternalServiceChain, signal),
      this.ensureHook(binaries, "filter", "FORWARD", filterExternalServiceChain, signal),
      this.ensureHook(binaries, "filter", "OUTPUT", filterExternalServiceChain, signal),
    ]);
  }

  private async ensureHook(
    binaries: FamilyBinaries,
    table: NetfilterTable,
    parent: string,
    child: string,
    signal: AbortSignal,
  ): Promise<void> {
    const hook = ["-m", "comment", "--comment", `kubernetes-service-proxy-${child.toLowerCase()}`, "-j", child];
    try {
      await runCommand(binaries.command, ["-w", "5", "-t", table, "-C", parent, ...hook], { signal });
    } catch {
      await runCommand(binaries.command, ["-w", "5", "-t", table, "-I", parent, "1", ...hook], { signal });
    }
  }
}

export interface ServiceProxyBackend {
  sync(
    services: KubernetesObject[],
    endpointSlices: KubernetesObject[],
    nodeName: string,
    nodeZone: string | undefined,
    signal: AbortSignal,
    nodeAddresses?: string[],
  ): Promise<void>;
  stop?(): Promise<void>;
}

interface ServiceProxySnapshot {
  services: KubernetesObject[];
  endpointSlices: KubernetesObject[];
  nodeZone?: string;
  nodeAddresses: string[];
}

interface WatchedCollection {
  path: string;
  fieldSelector?: string;
  objects: Map<string, KubernetesObject>;
  resourceVersion?: string;
}

function collectionKey(object: KubernetesObject): string {
  return (stringValue(object.metadata.namespace) ?? "") + "/" + (stringValue(object.metadata.name) ?? "");
}

function indexObjects(objects: KubernetesObject[]): Map<string, KubernetesObject> {
  const index = new Map<string, KubernetesObject>();
  for (const object of objects) index.set(collectionKey(object), object);
  return index;
}

export interface KubernetesServiceProxyOptions {
  nodeName: string;
  syncIntervalMs?: number;
  minSyncPeriodMs?: number;
  udpConntrack?: {
    mode: "iptables" | "nftables" | "ipvs";
    pythonBinary?: string;
    nodePortAddresses?: string[];
  };
  onError?: (error: unknown) => void;
}

function localNodePortAddresses(
  mode: NonNullable<KubernetesServiceProxyOptions["udpConntrack"]>["mode"],
  ranges: IpCidr[] | undefined,
  nodeAddresses: string[],
): string[] {
  const primary = new Set(nodeAddresses.flatMap((address) => {
    const parsed = ipAddressNumber(address);
    return parsed === undefined ? [] : [parsed.family + "/" + parsed.value];
  }));
  const matches = new Set<string>();
  for (const addresses of Object.values(networkInterfaces())) {
    for (const address of addresses ?? []) {
      const parsed = ipAddressNumber(address.address);
      if (parsed === undefined) continue;
      const loopback = parsed.family === 4 ? parsed.value >> 24n === 127n : parsed.value === 1n;
      const linkLocal = parsed.family === 4 ? parsed.value >> 16n === 0xa9fen : parsed.value >> 118n === 0x3fan;
      if (mode === "nftables" && loopback || mode === "ipvs" && (address.internal || loopback || linkLocal)) continue;
      if (mode === "nftables" && ranges === undefined && !primary.has(parsed.family + "/" + parsed.value)) continue;
      if (ranges !== undefined && ranges.length > 0 && !ranges.some((range) => addressMatchesCidr(address.address, range))) continue;
      if (mode === "nftables" && ranges?.length === 0) continue;
      matches.add(address.address.split("%")[0] ?? address.address);
    }
  }
  return [...matches];
}

function udpConntrackPlan(
  services: KubernetesObject[], slices: KubernetesObject[], nodeAddresses: string[],
  mode: NonNullable<KubernetesServiceProxyOptions["udpConntrack"]>["mode"], ranges: IpCidr[] | undefined,
): UdpConntrackPlan {
  const plan: UdpConntrackPlan = new Map([[4, new Map()], [6, new Map()]]);
  const indexed = indexEndpointSlices(slices);
  let localAddresses: string[] | undefined;
  for (const service of services) {
    const spec = record(service.spec) ?? {};
    if (!serviceUsesDefaultProxy(service) || spec.type === "ExternalName") continue;
    const clusterIps = serviceClusterIps(service);
    const frontends = [...new Set([...clusterIps, ...serviceExternalIps(service)])];
    const serviceKey = (stringValue(service.metadata.namespace) ?? "") + "/" + (stringValue(service.metadata.name) ?? "");
    const serviceSlices = indexed.get(serviceKey) ?? [];
    for (const port of records(spec.ports)) {
      const number = port.port;
      if (serviceProtocol(port) !== "udp" || typeof number !== "number" || !Number.isInteger(number) || number < 1 || number > 65535) continue;
      for (const family of [4, 6] as const) {
        const familyFrontends = frontends.filter((address) => ipFamily(address) === family).map((address) => ({ address, port: number }));
        const serving = new Set(endpointSetsForPort(port, family, serviceSlices).serving.flatMap((endpoint) => {
          const key = conntrackEndpointKey(family, endpoint.address, endpoint.port);
          return key === undefined ? [] : [key];
        }));
        const nodePort = port.nodePort;
        if ((spec.type === "NodePort" || spec.type === "LoadBalancer") && serving.size > 0 &&
          typeof nodePort === "number" && Number.isInteger(nodePort) && nodePort > 0 && nodePort <= 65535 &&
          clusterIps.some((address) => ipFamily(address) === family)) {
          localAddresses ??= localNodePortAddresses(mode, ranges, nodeAddresses);
          for (const address of localAddresses) if (ipFamily(address) === family) familyFrontends.push({ address, port: nodePort });
        }
        const familyPlan = plan.get(family);
        if (familyPlan === undefined) continue;
        for (const frontend of familyFrontends) {
          const key = conntrackEndpointKey(family, frontend.address, frontend.port);
          if (key === undefined) continue;
          const endpoints = familyPlan.get(key) ?? new Set<string>();
          for (const endpoint of serving) endpoints.add(endpoint);
          familyPlan.set(key, endpoints);
        }
      }
    }
  }
  return plan;
}

function udpConntrackFingerprint(plan: UdpConntrackPlan): string {
  const entries = [...plan].map(([family, frontends]) => [family, [...frontends]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([frontend, endpoints]) => [frontend, [...endpoints].sort()])]);
  return createHash("sha256").update(JSON.stringify(entries)).digest("hex");
}

function objectResourceVersion(value: KubernetesObject | undefined): string | undefined {
  return stringValue(record(value?.metadata)?.resourceVersion);
}

function objectNodeZone(value: KubernetesObject | undefined): string | undefined {
  return stringValue(record(record(value?.metadata)?.labels)?.["topology.kubernetes.io/zone"]);
}

function objectNodeAddresses(node: KubernetesObject | undefined): string[] {
  const addresses = records(record(node?.status)?.addresses);
  const result: string[] = [];
  for (const family of [4, 6] as const) {
    for (const type of ["InternalIP", "ExternalIP"]) {
      const address = addresses.flatMap((entry) => entry.type === type ? hostAddress(entry.address) ?? [] : [])
        .find((entry) => entry.family === family)?.address;
      if (address !== undefined) { result.push(address); break; }
    }
  }
  return result;
}

function waitForRetry(signal: AbortSignal, delayMs: number): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolvePromise) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", finish);
      resolvePromise();
    };
    const timer = setTimeout(finish, delayMs);
    signal.addEventListener("abort", finish, { once: true });
  });
}

export class KubernetesServiceProxy {
  private readonly syncIntervalMs: number;
  private readonly minSyncPeriodMs: number;
  private readonly onError: (error: unknown) => void;
  private readonly udpRanges: IpCidr[] | undefined;
  private readonly services: WatchedCollection = { path: servicesPath, objects: new Map() };
  private readonly endpointSlices: WatchedCollection = { path: endpointSlicesPath, objects: new Map() };
  private readonly nodes: WatchedCollection;
  private udpFingerprint?: string;
  private dirty = false;
  private reconcilePromise?: Promise<void>;
  private lastSyncAt = 0;

  constructor(
    private readonly api: KubernetesApiClient,
    private readonly backend: ServiceProxyBackend,
    private readonly options: KubernetesServiceProxyOptions,
  ) {
    this.syncIntervalMs = options.syncIntervalMs ?? 30_000;
    this.minSyncPeriodMs = options.minSyncPeriodMs ?? 1_000;
    if (!Number.isSafeInteger(this.syncIntervalMs) || this.syncIntervalMs <= 0) {
      throw new Error("service proxy sync interval must be a positive integer number of milliseconds");
    }
    if (!Number.isSafeInteger(this.minSyncPeriodMs) || this.minSyncPeriodMs <= 0) {
      throw new Error("service proxy minimum sync period must be a positive integer number of milliseconds");
    }
    if (options.nodeName.trim() === "") throw new Error("service proxy node name must not be empty");
    this.nodes = { path: "/api/v1/nodes", fieldSelector: `metadata.name=${options.nodeName}`, objects: new Map() };
    this.onError = options.onError ?? ((error) => console.error("service proxy synchronization failed", error));
    this.udpRanges = options.udpConntrack?.nodePortAddresses?.map((value) => {
      const range = parseIpCidr(value);
      if (range === undefined) throw new Error("Invalid NodePort address range: " + value);
      return range;
    });
  }

  async stop(): Promise<void> {
    await this.backend.stop?.();
  }

  async run(signal: AbortSignal): Promise<void> {
    let retryDelayMs = 250;
    for (;;) {
      if (signal.aborted) return;
      try {
        await this.readCollections(signal);
        await this.syncSnapshot(signal);
        break;
      } catch (error) {
        if (signal.aborted) return;
        this.onError(error);
        await waitForRetry(signal, retryDelayMs);
        retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
      }
    }
    if (signal.aborted) return;
    await Promise.all([
      this.runWatch(this.services, signal),
      this.runWatch(this.endpointSlices, signal),
      this.runWatch(this.nodes, signal),
      this.runPeriodicSync(signal),
    ]);
    await this.reconcilePromise;
  }

  private async readCollection(
    collection: WatchedCollection, signal: AbortSignal,
  ): Promise<{ objects: Map<string, KubernetesObject>; resourceVersion: string }> {
    const { path, fieldSelector } = collection;
    const query = fieldSelector === undefined ? "" : "?" + new URLSearchParams({ fieldSelector });
    const snapshot = await listSnapshot(this.api, path + query, signal);
    const version = stringValue(snapshot.metadata?.resourceVersion);
    if (!version) throw new Error("Service proxy list is missing its resource version");
    return { objects: indexObjects(snapshot.items), resourceVersion: version };
  }

  private async readCollections(signal: AbortSignal): Promise<void> {
    const [services, endpointSlices, node] = await Promise.all([
      this.readCollection(this.services, signal),
      this.readCollection(this.endpointSlices, signal),
      this.readNode(signal),
    ]);
    Object.assign(this.services, services);
    Object.assign(this.endpointSlices, endpointSlices);
    this.nodes.objects = indexObjects(node === undefined ? [] : [node]);
    this.nodes.resourceVersion = objectResourceVersion(node);
  }

  private async syncSnapshot(signal: AbortSignal): Promise<void> {
    const node = this.nodes.objects.values().next().value as KubernetesObject | undefined;
    const nodeZone = objectNodeZone(node);
    const snapshot: ServiceProxySnapshot = {
      services: [...this.services.objects.values()],
      endpointSlices: [...this.endpointSlices.objects.values()],
      nodeAddresses: objectNodeAddresses(node),
      ...(nodeZone === undefined ? {} : { nodeZone }),
    };
    await this.backend.sync(snapshot.services, snapshot.endpointSlices, this.options.nodeName, nodeZone, signal, snapshot.nodeAddresses);
    await this.syncUdpConntrack(snapshot, signal);
    this.lastSyncAt = Date.now();
  }

  private async syncUdpConntrack(snapshot: ServiceProxySnapshot, signal: AbortSignal): Promise<void> {
    const options = this.options.udpConntrack;
    if (options === undefined || signal.aborted) return;
    try {
      const plan = udpConntrackPlan(snapshot.services, snapshot.endpointSlices, snapshot.nodeAddresses, options.mode, this.udpRanges);
      const fingerprint = udpConntrackFingerprint(plan);
      if (fingerprint === this.udpFingerprint) return;
      await reconcileUdpConntrack(plan, options.pythonBinary ?? "python3", signal);
      if (!signal.aborted) this.udpFingerprint = fingerprint;
    } catch (error) {
      // Service rules are already installed. Retry cleanup on the next sync.
      if (!signal.aborted) this.onError(new Error("UDP conntrack cleanup failed", { cause: error }));
    }
  }

  private async readNode(signal: AbortSignal): Promise<KubernetesObject | undefined> {
    try {
      return await this.api.get<KubernetesObject>(`/api/v1/nodes/${encodeURIComponent(this.options.nodeName)}`, signal);
    } catch (error) {
      if (error instanceof KubernetesApiError && error.statusCode === 404) return undefined;
      throw error;
    }
  }

  private requestSync(signal: AbortSignal): Promise<void> {
    this.dirty = true;
    return this.reconcilePromise ??= Promise.resolve().then(() => this.reconcile(signal));
  }

  private async reconcile(signal: AbortSignal): Promise<void> {
    try {
      let retryDelayMs = 250;
      while (this.dirty && !signal.aborted) {
        const waitMs = this.lastSyncAt + this.minSyncPeriodMs - Date.now();
        if (waitMs > 0) await waitForRetry(signal, waitMs);
        if (signal.aborted) return;
        this.dirty = false;
        try {
          await this.syncSnapshot(signal);
          retryDelayMs = 250;
        } catch (error) {
          if (signal.aborted) return;
          this.dirty = true;
          this.onError(error);
          await waitForRetry(signal, retryDelayMs);
          retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
        }
      }
    } finally {
      // Clear the worker in the same turn as the last dirty check. An event
      // between that check and a separate .finally() would lose its wakeup.
      this.reconcilePromise = undefined;
    }
  }

  // Events only update the local copy. Waiting for the rules here would hold
  // back later events, and a burst would run one full synchronization for each.
  private async runWatch(collection: WatchedCollection, signal: AbortSignal): Promise<void> {
    const { path, fieldSelector } = collection;
    const requestSync = (): void => { void this.requestSync(signal).catch(() => undefined); };
    let relist = collection.resourceVersion === undefined;
    let retryDelayMs = 250;
    while (!signal.aborted) {
      try {
        if (relist) {
          Object.assign(collection, await this.readCollection(collection, signal));
          requestSync();
          relist = false;
        }
        const query: Record<string, string> = {};
        if (collection.resourceVersion !== undefined) query.resourceVersion = collection.resourceVersion;
        if (fieldSelector !== undefined) query.fieldSelector = fieldSelector;
        for await (const event of this.api.watch(path, query, signal, { restartOnExpired: true, replayLastRevision: true })) {
          if (signal.aborted) return;
          retryDelayMs = 250;
          if (event.type !== "ADDED" && event.type !== "MODIFIED" && event.type !== "DELETED") continue;
          if (!isKubernetesObject(event.object)) throw new Error("Service proxy watch event is missing a valid object");
          const key = collectionKey(event.object);
          const previous = collection.objects.get(key);
          if (event.type === "DELETED") collection.objects.delete(key);
          else collection.objects.set(key, event.object);
          // Nodes report their status every few seconds.
          if (collection === this.nodes && event.type === "MODIFIED" && objectNodeZone(previous) === objectNodeZone(event.object) &&
            objectNodeAddresses(previous).join() === objectNodeAddresses(event.object).join()) continue;
          requestSync();
        }
        retryDelayMs = 250;
      } catch (error) {
        if (signal.aborted) return;
        // Repeatedly expired watches or list pages must also back off.
        if (!(error instanceof KubernetesApiError && error.statusCode === 410)) this.onError(error);
      }
      relist = true;
      if (!signal.aborted) await waitForRetry(signal, retryDelayMs);
      retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
    }
  }

  private async runPeriodicSync(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      await waitForRetry(signal, this.syncIntervalMs);
      if (signal.aborted) return;
      await this.requestSync(signal);
    }
  }
}
