import { createHash } from "node:crypto";
import { networkInterfaces } from "node:os";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import {
  addressMatchesCidr, endpointSetsForPort, indexEndpointSlices, ipFamily, parseIpCidr,
  serviceClusterIps, serviceExternalIps, serviceLoadBalancerIps, serviceUsesDefaultProxy, ServiceHealthCheckServer,
  trafficPolicyTargets, type EndpointTarget, type ServiceProxyBackend,
} from "./service-proxy.js";
import {
  PowerShellHcnTransport, type HcnInventory, type HcnObject, type HcnOperation, type HcnTransport,
} from "./hcn-bridge.js";

const schema = { Major: 2, Minor: 0 };
const remote = 1;
const dsr = 1;
const ipv6 = 2;
const localRouted = 2;
const useMux = 4;
const preserveDestination = 8;
const externalVip = 16;

function normalizedId(id: string): string {
  return id.replace(/^\{|\}$/g, "").toLowerCase();
}

function objectId(object: HcnObject): string {
  return normalizedId(object.ID ?? object.Id ?? "");
}

function sameAddress(left: string, right: string): boolean {
  const family = ipFamily(left);
  if (family === undefined || family !== ipFamily(right)) return false;
  const cidr = parseIpCidr(`${left}/${family === 4 ? 32 : 128}`);
  return cidr !== undefined && addressMatchesCidr(right, cidr);
}

function guid(value: string): string {
  const bytes = createHash("sha256").update(value).digest().subarray(0, 16);
  bytes[6] = ((bytes[6] ?? 0) & 15) | 0x50;
  bytes[8] = ((bytes[8] ?? 0) & 63) | 0x80;
  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function macForAddress(address: string): string | undefined {
  for (const entries of Object.values(networkInterfaces())) {
    for (const entry of entries ?? []) {
      if (entry.address.toLowerCase() === address.toLowerCase() && entry.mac !== "00:00:00:00:00:00") {
        return entry.mac.replaceAll(":", "-");
      }
    }
  }
  return undefined;
}

function endpointMac(address: string): string {
  if (ipFamily(address) === 4) {
    return `02-11-${address.split(".").map((part) => Number(part).toString(16).padStart(2, "0")).join("-")}`;
  }
  // Match the Windows proxy's last four bytes of the IPv6 address.
  const cidr = parseIpCidr(`${address}/128`);
  if (cidr === undefined) throw new Error(`invalid endpoint address ${address}`);
  const groups = address.toLowerCase().split("::");
  const left = (groups[0] ?? "").split(":").filter(Boolean);
  const right = (groups[1] ?? "").split(":").filter(Boolean);
  const expand = (parts: string[]): string[] => parts.flatMap((part) => {
    if (!part.includes(".")) return [part];
    const octets = part.split(".").map(Number);
    return [(((octets[0] ?? 0) << 8) | (octets[1] ?? 0)).toString(16),
      (((octets[2] ?? 0) << 8) | (octets[3] ?? 0)).toString(16)];
  });
  const first = expand(left);
  const last = expand(right);
  const full = groups.length === 1 ? first : [...first, ...Array<string>(8 - first.length - last.length).fill("0"), ...last];
  const high = Number.parseInt(full[6] ?? "0", 16);
  const low = Number.parseInt(full[7] ?? "0", 16);
  return `02-11-${[low & 255, (low >> 8) & 255, high & 255, (high >> 8) & 255].map((byte) => byte.toString(16).padStart(2, "0")).join("-")}`;
}

function providerAddress(network: HcnObject, address: string): string | undefined {
  for (const policy of network.Policies ?? []) {
    if (policy.Type !== "RemoteSubnetRoute") continue;
    const settings = policy.Settings;
    const provider = settings?.providerAddress ?? settings?.ProviderAddress;
    const prefix = settings?.destinationPrefix ?? settings?.DestinationPrefix;
    if (typeof provider !== "string" || typeof prefix !== "string") continue;
    const cidr = parseIpCidr(prefix);
    if (sameAddress(address, provider) || cidr !== undefined && addressMatchesCidr(address, cidr)) return provider;
  }
  return undefined;
}

export interface WindowsServiceProxyOptions {
  networkName: string;
  sourceVip?: string;
  enableDsr?: boolean;
  hostMac?: string;
  transport?: HcnTransport;
  warn?: (message: string) => void;
}

export interface WindowsHcnPlan {
  endpoints: Map<string, HcnObject>;
  loadBalancers: Map<string, HcnObject>;
  warnings: string[];
}

export function buildWindowsHcnPlan(
  inventory: HcnInventory,
  services: KubernetesObject[],
  slices: KubernetesObject[],
  nodeName: string,
  nodeZone: string | undefined,
  nodeAddresses: string[],
  options: WindowsServiceProxyOptions,
): WindowsHcnPlan {
  const network = inventory.networks.find((item) => item.Name === options.networkName);
  if (network === undefined || objectId(network) === "") throw new Error(`HCN network ${options.networkName} was not found`);
  const networkId = objectId(network);
  const owner = `KubernetesTypeScriptServiceProxy/${nodeName}`;
  const overlay = network.Type?.toLowerCase() === "overlay";
  const nodeIp = nodeAddresses.find((address) => ipFamily(address) === 4) ?? nodeAddresses[0];
  const plan: WindowsHcnPlan = { endpoints: new Map(), loadBalancers: new Map(), warnings: [] };
  if (overlay && (nodeIp === undefined || options.sourceVip === undefined || ipFamily(options.sourceVip) === undefined)) {
    throw new Error("an overlay HCN network requires a node address and a valid source VIP");
  }
  const hostMac = overlay && nodeIp !== undefined ? options.hostMac ?? macForAddress(nodeIp) : undefined;
  if (overlay && hostMac === undefined) throw new Error("the overlay node interface MAC address could not be determined");

  const existing = inventory.endpoints.filter((item) =>
    item.HostComputeNetwork !== undefined && normalizedId(item.HostComputeNetwork) === networkId);
  function endpoint(address: string, local: boolean, source = false): string | undefined {
    const provider = overlay ? (source ? nodeIp : providerAddress(network!, address) ?? nodeIp) : undefined;
    const matching = existing.filter((item) => item.IpConfigurations?.some((ip) =>
      ip.IpAddress !== undefined && sameAddress(ip.IpAddress, address)));
    // Local pod endpoints belong to the CNI. Reuse them without changing them.
    const foreign = matching.find((item) => item.Owner !== owner && objectId(item) !== "");
    if (foreign !== undefined) return objectId(foreign);
    if (local && !source) return undefined;
    const settings: HcnObject = {
      Owner: owner, HostComputeNetwork: networkId, SchemaVersion: schema,
      IpConfigurations: [{ IpAddress: address }],
      MacAddress: source ? hostMac : endpointMac(address),
      ...(source ? {} : { Flags: remote }),
      ...(provider === undefined ? {} : { Policies: [{ Type: "ProviderAddress", Settings: { ProviderAddress: provider } }] }),
    };
    const id = guid(JSON.stringify(["endpoint", owner, settings]));
    plan.endpoints.set(id, { ...settings, ID: id });
    return id;
  }
  if (overlay && options.sourceVip !== undefined) endpoint(options.sourceVip, true, true);

  const indexed = indexEndpointSlices(slices);
  for (const service of services) {
    const spec = record(service.spec) ?? {};
    if (!serviceUsesDefaultProxy(service) || spec.type === "ExternalName") continue;
    const key = `${String(service.metadata.namespace ?? "")}/${String(service.metadata.name ?? "")}`;
    const serviceSlices = indexed.get(key) ?? [];
    const clusterIps = serviceClusterIps(service);
    const externalIps = serviceExternalIps(service);
    const ingressIps = serviceLoadBalancerIps(service);
    for (const port of records(spec.ports)) {
      const protocol = port.protocol ?? "TCP";
      const protocolNumber = protocol === "TCP" ? 6 : protocol === "UDP" ? 17 : protocol === "SCTP" ? 132 : undefined;
      const servicePort = port.port;
      if (protocolNumber === undefined || typeof servicePort !== "number" || !Number.isInteger(servicePort) || servicePort < 1 || servicePort > 65535) continue;
      for (const family of [4, 6] as const) {
        const sets = endpointSetsForPort(port, family, serviceSlices);
        const targets = trafficPolicyTargets(sets, nodeName, nodeZone);
        const local = targets.local;
        const internal = spec.internalTrafficPolicy === "Local" ? local : targets.cluster;
        const external = spec.externalTrafficPolicy === "Local" ? local : targets.cluster;
        const preserve = record(service.metadata.annotations)?.["preserve-destination"] === "true";
        const affinity = spec.sessionAffinity === "ClientIP";
        const sourceRanges = Array.isArray(spec.loadBalancerSourceRanges) && spec.loadBalancerSourceRanges.length > 0;
        function add(frontend: string | undefined, externalPort: number, targets: EndpointTarget[], kind: "cluster" | "external" | "ingress" | "node"): void {
          if (targets.length === 0) return;
          if (kind === "ingress" && sourceRanges) {
            plan.warnings.push(`${key}: HCN cannot enforce loadBalancerSourceRanges; ingress ${frontend ?? ""} is disabled`);
            return;
          }
          const ports = [...new Set(targets.map((target) => target.port))];
          if (ports.length !== 1) {
            plan.warnings.push(`${key}: HCN requires a single backend port for ${String(port.name ?? servicePort)}`);
            return;
          }
          const ids = new Set<string>();
          let useNodeSource = false;
          for (const target of targets) {
            const id = endpoint(target.address, target.nodeName === nodeName);
            if (id !== undefined && id !== "") ids.add(id);
            if (overlay && target.nodeName !== nodeName) {
              const provider = providerAddress(network!, target.address);
              if (provider === undefined || sameAddress(provider, target.address)) useNodeSource = true;
            }
          }
          if (ids.size === 0) return;
          const isLocal = spec.externalTrafficPolicy === "Local";
          const preserveIngress = kind === "ingress" && preserve;
          const flags = (family === 6 ? ipv6 : 0) |
            (kind === "cluster" ? (options.enableDsr ? dsr : 0) : (isLocal || preserveIngress ? dsr : 0));
          const mappingFlags = (kind === "cluster" ? 0 : externalVip) |
            (kind === "node" ? localRouted : 0) | (preserveIngress ? useMux | preserveDestination : 0);
          const settings: HcnObject = {
            Owner: owner, SchemaVersion: schema, Flags: flags,
            HostComputeEndpoints: [...ids].sort(),
            ...(frontend === undefined ? {} : { FrontendVIPs: [frontend] }),
            ...(overlay ? { SourceVIP: useNodeSource ? nodeIp : options.sourceVip } : {}),
            PortMappings: [{ Protocol: protocolNumber, InternalPort: ports[0], ExternalPort: externalPort,
              DistributionType: affinity ? 2 : 0, Flags: mappingFlags }],
          };
          const id = guid(JSON.stringify(["loadBalancer", owner, settings]));
          plan.loadBalancers.set(id, { ...settings, ID: id });
        }
        for (const address of clusterIps.filter((ip) => ipFamily(ip) === family)) add(address, servicePort, internal, "cluster");
        for (const address of externalIps.filter((ip) => ipFamily(ip) === family)) {
          const ingress = ingressIps.includes(address);
          const targets = ingress && preserve ? local : external;
          add(address, servicePort, targets, ingress ? "ingress" : "external");
        }
        const nodePort = port.nodePort;
        if ((spec.type === "NodePort" || spec.type === "LoadBalancer") &&
          clusterIps.some((ip) => ipFamily(ip) === family) &&
          typeof nodePort === "number" && Number.isInteger(nodePort) && nodePort > 0 && nodePort <= 65535) {
          add(undefined, nodePort, preserve ? local : external, "node");
        }
      }
    }
  }
  return plan;
}

export function windowsHcnOperations(inventory: HcnInventory, plan: WindowsHcnPlan, nodeName: string): HcnOperation[] {
  const owner = `KubernetesTypeScriptServiceProxy/${nodeName}`;
  const operations: HcnOperation[] = [];
  const existingEndpoints = new Map(inventory.endpoints.map((item) => [objectId(item), item]));
  const existingBalancers = new Map(inventory.loadBalancers.map((item) => [objectId(item), item]));
  for (const [id, item] of existingBalancers) {
    if (item.Owner === owner && !plan.loadBalancers.has(id)) operations.push({ action: "delete", kind: "loadBalancer", id });
  }
  for (const [id, item] of existingEndpoints) {
    if (item.Owner === owner && !plan.endpoints.has(id)) operations.push({ action: "delete", kind: "endpoint", id });
  }
  for (const [id, settings] of plan.endpoints) {
    const existing = existingEndpoints.get(id);
    if (existing !== undefined && existing.Owner !== owner) throw new Error(`HCN endpoint ID collision ${id}`);
    if (existing === undefined) operations.push({ action: "create", kind: "endpoint", id, networkId: String(settings.HostComputeNetwork), settings });
  }
  for (const [id, settings] of plan.loadBalancers) {
    const existing = existingBalancers.get(id);
    if (existing !== undefined && existing.Owner !== owner) throw new Error(`HCN load balancer ID collision ${id}`);
    if (existing === undefined) operations.push({ action: "create", kind: "loadBalancer", id, settings });
  }
  return operations;
}

export class WindowsKernelServiceProxyBackend implements ServiceProxyBackend {
  private readonly transport: HcnTransport;
  private readonly healthChecks = new ServiceHealthCheckServer([]);
  private lastNodeName?: string;
  private readonly warnings = new Set<string>();

  constructor(private readonly options: WindowsServiceProxyOptions) {
    if (options.networkName.trim() === "") throw new Error("the Windows HCN network name must be set");
    this.transport = options.transport ?? new PowerShellHcnTransport();
  }

  async sync(services: KubernetesObject[], slices: KubernetesObject[], nodeName: string, nodeZone: string | undefined,
    signal: AbortSignal, nodeAddresses: string[] = []): Promise<void> {
    try {
      const inventory = await this.transport.inventory(signal);
      const plan = buildWindowsHcnPlan(inventory, services, slices, nodeName, nodeZone, nodeAddresses, this.options);
      const nextWarnings = new Set(plan.warnings);
      for (const warning of nextWarnings) {
        if (!this.warnings.has(warning)) (this.options.warn ?? console.warn)(warning);
      }
      this.warnings.clear();
      for (const warning of nextWarnings) this.warnings.add(warning);
      this.lastNodeName = nodeName;
      await this.transport.apply(windowsHcnOperations(inventory, plan, nodeName), signal);
      if (signal.aborted) return;
      await this.healthChecks.sync(services, slices, nodeName);
      this.healthChecks.setProxyHealthy(true);
    } catch (error) {
      this.healthChecks.setProxyHealthy(false);
      throw error;
    }
  }

  async stop(): Promise<void> {
    this.healthChecks.setProxyHealthy(false);
    await this.healthChecks.stop();
    if (this.lastNodeName === undefined) return;
    const inventory = await this.transport.inventory();
    const empty: WindowsHcnPlan = { endpoints: new Map(), loadBalancers: new Map(), warnings: [] };
    await this.transport.apply(windowsHcnOperations(inventory, empty, this.lastNodeName));
  }
}
