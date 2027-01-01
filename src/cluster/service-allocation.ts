import { randomBytes, randomUUID } from "node:crypto";
import { isIP } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError, invalid } from "../api/errors.js";
import { containsAddress, formatIpNetwork, type IpNetwork } from "../api/ip-network.js";
import {
  ipAddressManagedByLabel, ipAllocatorName, referencesService, serviceCIDRFinalizer,
  serviceCIDRNetworks, serviceCIDRReady, serviceClusterIPValues, serviceIPAddress,
} from "../api/service-cidr.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { validQualifiedName } from "../api/validation-names.js";
import { serviceExternallyAccessible } from "../api/service-validation.js";
import type { ObjectStore, StoreTransactionOperation } from "../storage/object-store.js";
import { waitForAbort } from "../storage/watch-loop.js";
import { ServiceIPRepair } from "./service-ip-repair.js";

type AddressType = "IPv4" | "IPv6";
type RecordValue = Record<string, unknown>;

interface ParsedAddress {
  family: AddressType;
  canonical: string;
  value: bigint;
}

interface ServiceAddressRange {
  family: AddressType;
  cidr: string;
  first: bigint;
  last: bigint;
  size: bigint;
}

interface AllocationState {
  clusterIPRanges: string[];
  nodePortRange: string;
  reservedClusterIPs: Set<string>;
  allocatedClusterIPs: Set<string>;
  allocatedNodePorts: Set<number>;
}

interface PreparedService {
  object: KubernetesObject;
  state: AllocationState;
}

interface ServiceIPContext {
  ranges: ServiceAddressRange[];
  networks: IpNetwork[];
  addresses: Map<string, KubernetesObject>;
}

export interface ServiceAllocationOptions {
  clusterIPRanges?: string[];
  nodePortRange?: string;
}

const DEFAULT_CLUSTER_IP_RANGES = ["10.96.0.0/12"];
const DEFAULT_NODE_PORT_RANGE = "30000-32767";
const ALLOCATION_ATTEMPTS = 32;
const ALLOCATION_OBJECT_NAME = "cluster";
const ALLOCATION_GROUP = "internal.kubernetes.typescript";
const ALLOCATION_VERSION = "v1";
const ALLOCATION_RESOURCE: ResourceDefinition = {
  apiVersion: `${ALLOCATION_GROUP}/${ALLOCATION_VERSION}`,
  group: ALLOCATION_GROUP,
  version: ALLOCATION_VERSION,
  plural: "serviceallocations",
  singularName: "serviceallocation",
  kind: "ServiceAllocation",
  namespaced: false,
  verbs: ["get", "create", "update", "delete"],
};

function asRecord(value: unknown): RecordValue | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as RecordValue
    : undefined;
}

function asString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function objectName(object: KubernetesObject): string | undefined {
  return asString(object.metadata.name);
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return asString(object.metadata.namespace);
}

function objectKey(object: KubernetesObject): string {
  return `${objectNamespace(object) ?? ""}/${objectName(object) ?? ""}`;
}

function parseIPv6Groups(address: string): number[] {
  let input = address;
  if (input.includes(".")) {
    const separator = input.lastIndexOf(":");
    const ipv4 = input.slice(separator + 1);
    const parts = ipv4.split(".").map(Number);
    if (parts.length !== 4 || parts.some((part) => !Number.isInteger(part) || part < 0 || part > 255)) {
      throw new Error("invalid IPv4 tail in IPv6 address");
    }
    const high = ((parts[0] as number) << 8) | (parts[1] as number);
    const low = ((parts[2] as number) << 8) | (parts[3] as number);
    input = input.slice(0, separator + 1) + high.toString(16) + ":" + low.toString(16);
  }

  const compression = input.indexOf("::");
  let groups: string[];
  if (compression >= 0) {
    const left = input.slice(0, compression);
    const right = input.slice(compression + 2);
    const leftGroups = left === "" ? [] : left.split(":");
    const rightGroups = right === "" ? [] : right.split(":");
    const missing = 8 - leftGroups.length - rightGroups.length;
    if (missing < 1) throw new Error("invalid IPv6 compression");
    groups = [...leftGroups, ...Array.from({ length: missing }, () => "0"), ...rightGroups];
  } else {
    groups = input.split(":");
    if (groups.length !== 8) throw new Error("invalid IPv6 group count");
  }
  if (groups.length !== 8 || groups.some((group) => !/^[\da-f]{1,4}$/i.test(group))) {
    throw new Error("invalid IPv6 group");
  }
  return groups.map((group) => Number.parseInt(group, 16));
}

function ipv6GroupsToString(groups: number[]): string {
  let bestStart = -1;
  let bestLength = 1;
  for (let index = 0; index < groups.length;) {
    if (groups[index] !== 0) {
      index += 1;
      continue;
    }
    let end = index + 1;
    while (end < groups.length && groups[end] === 0) end += 1;
    if (end - index > bestLength) {
      bestStart = index;
      bestLength = end - index;
    }
    index = end;
  }
  if (bestStart < 0) return groups.map((group) => group.toString(16)).join(":");
  const left = groups.slice(0, bestStart).map((group) => group.toString(16)).join(":");
  const right = groups.slice(bestStart + bestLength).map((group) => group.toString(16)).join(":");
  if (left === "" && right === "") return "::";
  if (left === "") return "::" + right;
  if (right === "") return left + "::";
  return left + "::" + right;
}

function parseAddress(address: string): ParsedAddress | undefined {
  const version = isIP(address);
  if (version === 4) {
    const octets = address.split(".").map(Number);
    let value = 0n;
    for (const octet of octets) value = (value << 8n) | BigInt(octet);
    return { family: "IPv4", canonical: octets.join("."), value };
  }
  if (version === 6) {
    const groups = parseIPv6Groups(address);
    let value = 0n;
    for (const group of groups) value = (value << 16n) | BigInt(group);
    return { family: "IPv6", canonical: ipv6GroupsToString(groups), value };
  }
  return undefined;
}

function addressFromValue(family: AddressType, value: bigint): string {
  if (family === "IPv4") {
    const octets: number[] = [];
    for (let index = 3; index >= 0; index -= 1) {
      octets.push(Number((value >> BigInt(index * 8)) & 255n));
    }
    return octets.join(".");
  }
  const groups: number[] = [];
  for (let index = 7; index >= 0; index -= 1) {
    groups.push(Number((value >> BigInt(index * 16)) & 65_535n));
  }
  return ipv6GroupsToString(groups);
}

function parseAddressRange(value: string): ServiceAddressRange {
  const separator = value.lastIndexOf("/");
  if (separator < 1) throw new Error(`service cluster IP range ${value} must use CIDR notation`);
  const address = parseAddress(value.slice(0, separator));
  if (address === undefined) throw new Error(`service cluster IP range ${value} contains an invalid IP address`);
  const prefix = Number(value.slice(separator + 1));
  const bits = address.family === "IPv4" ? 32 : 128;
  if (!Number.isInteger(prefix) || prefix < 0 || prefix > bits) {
    throw new Error(`service cluster IP range ${value} has an invalid prefix length`);
  }
  if (address.family === "IPv6" && prefix < 64) {
    throw new Error("IPv6 Service CIDRs must have a prefix length of at least 64");
  }
  const hostBits = bits - prefix;
  const size = 1n << BigInt(hostBits);
  const network = (address.value >> BigInt(hostBits)) << BigInt(hostBits);
  const first = network + 1n;
  const last = network + size - (address.family === "IPv4" ? 2n : 1n);
  if (first > last) throw new Error(`service cluster IP range ${value} has no allocatable addresses`);
  return {
    family: address.family,
    cidr: `${addressFromValue(address.family, network)}/${prefix}`,
    first,
    last,
    size: last - first + 1n,
  };
}

function rangeContains(range: ServiceAddressRange, address: ParsedAddress): boolean {
  return address.family === range.family && address.value >= range.first && address.value <= range.last;
}

function nextAddress(range: ServiceAddressRange, used: Set<string>): string | undefined {
  const networkSize = range.size + (range.family === "IPv4" ? 2n : 1n);
  const band = networkSize <= 16n ? 0n : networkSize / 16n < 16n ? 16n :
    networkSize / 16n > 256n ? 256n : networkSize / 16n;
  const offset = band < range.size ? band : 0n;
  const search = (first: bigint, size: bigint): string | undefined => {
    if (size === 0n) return undefined;
    const start = randomBytes(8).readBigUInt64BE() % size;
    const attempts = Number(size < BigInt(used.size) + 1n ? size : BigInt(used.size) + 1n);
    for (let index = 0; index < attempts; index += 1) {
      const candidate = first + (start + BigInt(index)) % size;
      const address = addressFromValue(range.family, candidate);
      if (!used.has(address)) return address;
    }
    return undefined;
  };
  return search(range.first + offset, range.size - offset) ?? search(range.first, offset);
}

function parsePortRange(value: string): { base: number; end: number; size: number; canonical: string } {
  const match = /^(\d+)-(\d+)$/.exec(value);
  if (match === null) throw new Error(`NodePort range ${value} must use start-end notation`);
  const base = Number(match[1]);
  const end = Number(match[2]);
  if (!Number.isInteger(base) || !Number.isInteger(end) || base < 1 || end > 65_535 || base > end) {
    throw new Error(`NodePort range ${value} is invalid`);
  }
  return { base, end, size: end - base + 1, canonical: `${base}-${end}` };
}

function cloneState(state: AllocationState): AllocationState {
  return {
    clusterIPRanges: [...state.clusterIPRanges],
    nodePortRange: state.nodePortRange,
    reservedClusterIPs: new Set(state.reservedClusterIPs),
    allocatedClusterIPs: new Set(state.allocatedClusterIPs),
    allocatedNodePorts: new Set(state.allocatedNodePorts),
  };
}

function stateMatches(left: AllocationState, right: AllocationState): boolean {
  return left.clusterIPRanges.length === right.clusterIPRanges.length &&
    left.clusterIPRanges.every((range, index) => range === right.clusterIPRanges[index]) &&
    left.nodePortRange === right.nodePortRange &&
    sameSet(left.reservedClusterIPs, right.reservedClusterIPs) &&
    sameSet(left.allocatedClusterIPs, right.allocatedClusterIPs) &&
    sameSet(left.allocatedNodePorts, right.allocatedNodePorts);
}

function sameSet<T>(left: Set<T>, right: Set<T>): boolean {
  return left.size === right.size && [...left].every((value) => right.has(value));
}

function serviceSpec(service: KubernetesObject): RecordValue {
  return asRecord(service.spec) ?? {};
}

function serviceType(service: KubernetesObject): string {
  return asString(serviceSpec(service).type) ?? "ClusterIP";
}

function serviceNodePorts(service: KubernetesObject): Set<number> {
  const spec = serviceSpec(service);
  const values = new Set<number>();
  if (Array.isArray(spec.ports)) {
    for (const port of spec.ports) {
      const nodePort = asRecord(port)?.nodePort;
      if (typeof nodePort === "number" && Number.isInteger(nodePort) && nodePort > 0) values.add(nodePort);
    }
  }
  const healthCheckNodePort = spec.healthCheckNodePort;
  if (typeof healthCheckNodePort === "number" && Number.isInteger(healthCheckNodePort) && healthCheckNodePort > 0) {
    values.add(healthCheckNodePort);
  }
  return values;
}

function serviceNeedsClusterIP(service: KubernetesObject): boolean {
  return serviceType(service) !== "ExternalName";
}

function serviceNeedsNodePorts(service: KubernetesObject): boolean {
  const spec = serviceSpec(service);
  return serviceType(service) === "NodePort" ||
    serviceType(service) === "LoadBalancer" && spec.allocateLoadBalancerNodePorts !== false;
}

function serviceSupportsNodePorts(service: KubernetesObject): boolean {
  return serviceType(service) === "NodePort" || serviceType(service) === "LoadBalancer";
}

function oldServiceTypeWasLoadBalancer(service: KubernetesObject): boolean {
  return serviceType(service) === "LoadBalancer";
}

function serviceNeedsHealthCheckNodePort(service: KubernetesObject): boolean {
  const spec = serviceSpec(service);
  return serviceType(service) === "LoadBalancer" && spec.externalTrafficPolicy === "Local";
}

function isDefaultKubernetesService(service: KubernetesObject): boolean {
  return objectNamespace(service) === "default" && objectName(service) === "kubernetes";
}

function serviceError(service: KubernetesObject, field: string, message: string): ApiError {
  return invalid("Service", objectName(service), [{ reason: "FieldValueInvalid", message, field }]);
}

function allocationConflictError(service: KubernetesObject, field: string, message: string): ApiError {
  return serviceError(service, field, message);
}

function ledgerOwnerError(name: string): ApiError {
  return new ApiError("InternalError", `service allocation ledger ${name}`, {
    name: ALLOCATION_OBJECT_NAME,
    kind: ALLOCATION_RESOURCE.kind,
  });
}

export class ServiceAllocator {
  private readonly serviceResource: ResourceDefinition;
  private readonly cidrResource: ResourceDefinition;
  private readonly addressResource: ResourceDefinition;
  private readonly ranges: ServiceAddressRange[];
  private readonly rangesByFamily: Map<AddressType, ServiceAddressRange>;
  private readonly nodePortRange: ReturnType<typeof parsePortRange>;
  private readonly ipRepair: ServiceIPRepair;
  private initialized = false;
  private allocationTail: Promise<void> = Promise.resolve();

  constructor(
    private readonly store: ObjectStore,
    registry: ResourceRegistry,
    options: ServiceAllocationOptions = {},
  ) {
    const serviceResource = registry.getByPlural("services");
    const cidrResource = registry.getByPlural("servicecidrs", "networking.k8s.io");
    const addressResource = registry.getByPlural("ipaddresses", "networking.k8s.io");
    if (serviceResource === undefined || cidrResource === undefined || addressResource === undefined) {
      throw new Error("Service, ServiceCIDR and IPAddress APIs are required");
    }
    this.serviceResource = serviceResource;
    this.cidrResource = cidrResource;
    this.addressResource = addressResource;
    const configuredRanges = options.clusterIPRanges ?? DEFAULT_CLUSTER_IP_RANGES;
    if (configuredRanges.length < 1 || configuredRanges.length > 2) {
      throw new Error("one or two service cluster IP ranges are required");
    }
    this.ranges = configuredRanges.map(parseAddressRange);
    const families = new Set<AddressType>();
    for (let index = 0; index < this.ranges.length; index += 1) {
      const range = this.ranges[index] as ServiceAddressRange;
      if (families.has(range.family)) throw new Error("service cluster IP ranges must use different address families");
      families.add(range.family);
    }
    this.rangesByFamily = new Map(this.ranges.map((range) => [range.family, range]));
    this.nodePortRange = parsePortRange(options.nodePortRange ?? DEFAULT_NODE_PORT_RANGE);
    this.ipRepair = new ServiceIPRepair(store, registry);
  }

  kubernetesServiceClusterIP(): string {
    const range = this.ranges[0];
    if (range === undefined) throw new Error("a primary Service CIDR is required");
    return addressFromValue(range.family, range.first);
  }

  async initialize(): Promise<void> {
    await this.initializeLedger();
    this.readLedgerState(await this.requireLedger());
    await this.ensureDefaultCIDR();
    this.initialized = true;
    await this.reconcileStoredServices();
    await this.rebuildLedgerFromServices();
    await this.ipRepair.reconcileAll();
  }

  async runMaintenance(signal: AbortSignal): Promise<void> {
    const maintainDefault = async (): Promise<void> => {
      while (!signal.aborted) {
        await waitForAbort(signal, 10_000);
        if (signal.aborted) return;
        try {
          await this.ensureDefaultCIDR();
        } catch (error) {
          console.error("Default ServiceCIDR reconciliation failed", error);
        }
      }
    };
    await Promise.all([this.ipRepair.run(signal), maintainDefault()]);
  }

  private async initializeLedger(): Promise<void> {
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const existing = await this.store.get(ALLOCATION_RESOURCE, undefined, ALLOCATION_OBJECT_NAME);
      try {
        if (existing === undefined) {
          const services = (await this.store.list(this.serviceResource)).items;
          await this.store.create(ALLOCATION_RESOURCE, this.ledgerObject(this.stateFromExistingServices(services)));
        } else {
          const spec = asRecord(existing.spec);
          const ranges = spec?.clusterIPRanges;
          if (spec?.schemaVersion === 1 && Array.isArray(ranges) && ranges.length === 1 &&
            this.ranges.length === 2 && ranges[0] === this.ranges[0]?.cidr &&
            spec.nodePortRange === this.nodePortRange.canonical && Array.isArray(spec.reservedClusterIPs)) {
            const secondary = this.ranges[1] as ServiceAddressRange;
            const updated = structuredClone(existing);
            updated.spec = {
              ...spec, clusterIPRanges: this.ranges.map((range) => range.cidr),
              reservedClusterIPs: [...spec.reservedClusterIPs, addressFromValue(secondary.family, secondary.first)].sort(),
            };
            await this.store.update(ALLOCATION_RESOURCE, updated, this.requiredResourceVersion(existing));
          }
        }
        return;
      } catch (error) {
        if (error instanceof ApiError && (error.reason === "AlreadyExists" || error.reason === "Conflict")) continue;
        throw error;
      }
    }
    throw ledgerOwnerError("could not be initialized");
  }

  private async ensureDefaultCIDR(): Promise<void> {
    const cidrs = this.ranges.map((range) => range.cidr);
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const current = await this.store.get(this.cidrResource, undefined, "kubernetes");
      try {
        if (current === undefined) {
          await this.store.create(this.cidrResource, {
            apiVersion: this.cidrResource.apiVersion, kind: this.cidrResource.kind,
            metadata: { name: "kubernetes", finalizers: [serviceCIDRFinalizer] },
            spec: { cidrs },
            status: { conditions: [{
              type: "Ready", status: "True", reason: "", message: "Kubernetes Service CIDR is ready",
              lastTransitionTime: new Date().toISOString(),
            }] },
          });
          return;
        }
        if (current.metadata.deletionTimestamp !== undefined) return;
        const existing = serviceCIDRNetworks(current).map(formatIpNetwork);
        const upgrade = cidrs.length === 2 && existing.length === 1 && existing[0] === cidrs[0];
        if (!upgrade && cidrs.some((cidr, index) => existing[index] !== cidr)) {
          throw new Error("default ServiceCIDR does not match the configured Service ranges");
        }
        if (!upgrade && serviceCIDRReady(current)) return;
        const updated = structuredClone(current);
        if (upgrade) updated.spec = { ...updated.spec, cidrs };
        updated.metadata.finalizers = [...new Set([...(updated.metadata.finalizers ?? []), serviceCIDRFinalizer])];
        const conditions = Array.isArray(updated.status?.conditions)
          ? updated.status.conditions.filter((condition) => asRecord(condition)?.type !== "Ready") : [];
        updated.status = { ...updated.status, conditions: [...conditions, {
          type: "Ready", status: "True", reason: "", message: "Kubernetes Service CIDR is ready",
          lastTransitionTime: new Date().toISOString(),
        }] };
        await this.store.update(this.cidrResource, updated, this.requiredResourceVersion(current));
        return;
      } catch (error) {
        if (error instanceof ApiError && ["AlreadyExists", "Conflict", "NotFound"].includes(error.reason)) continue;
        throw error;
      }
    }
    throw new ApiError("Conflict", "default ServiceCIDR is changing concurrently");
  }

  private async serviceIPContext(
    services: (KubernetesObject | undefined)[], allAddresses = false, refresh?: string,
  ): Promise<ServiceIPContext> {
    const requested = new Set(services.flatMap((service) => service === undefined ? [] : this.serviceClusterIPs(service)));
    if (refresh !== undefined) requested.add(refresh);
    const [cidrs, listed, requestedAddresses] = await Promise.all([
      this.store.list(this.cidrResource),
      allAddresses ? this.store.list(this.addressResource) : Promise.resolve(undefined),
      Promise.all([...requested].map(async (ip) => [ip, await this.store.get(this.addressResource, undefined, ip)] as const)),
    ]);
    const addresses = new Map<string, KubernetesObject>();
    for (const address of listed?.items ?? []) {
      const name = objectName(address);
      if (name !== undefined) addresses.set(name, address);
    }
    for (const [ip, address] of requestedAddresses) {
      if (address === undefined) addresses.delete(ip);
      else addresses.set(ip, address);
    }
    const ordered = [...cidrs.items].sort((left, right) => {
      const a = objectName(left) ?? "", b = objectName(right) ?? "";
      return a === "kubernetes" ? (b === a ? 0 : -1) : b === "kubernetes" ? 1 : a.localeCompare(b);
    });
    const ranges = new Map<string, ServiceAddressRange>();
    for (const cidr of ordered.filter(serviceCIDRReady)) {
      for (const network of serviceCIDRNetworks(cidr)) {
        const family = network.family === 4 ? "IPv4" : "IPv6";
        if (!this.rangesByFamily.has(family)) continue;
        try {
          const range = parseAddressRange(formatIpNetwork(network));
          ranges.set(range.cidr, range);
        } catch {
          // The API accepts CIDRs that the Service allocator cannot use.
        }
      }
    }
    return {
      ranges: [...ranges.values()],
      networks: ordered.flatMap(serviceCIDRNetworks),
      addresses,
    };
  }

  private addressOperations(
    previous: KubernetesObject | undefined, current: KubernetesObject | undefined, context: ServiceIPContext,
  ): StoreTransactionOperation[] {
    const oldIPs = previous === undefined ? [] : this.serviceClusterIPs(previous);
    const newIPs = current === undefined ? [] : this.serviceClusterIPs(current);
    const operations: StoreTransactionOperation[] = [];
    if (previous !== undefined) {
      for (const ip of oldIPs) {
        if (newIPs.includes(ip)) continue;
        const address = context.addresses.get(ip);
        if (address !== undefined && address.metadata.labels?.[ipAddressManagedByLabel] === ipAllocatorName &&
          referencesService(address, previous)) {
          const operation = this.releaseAddress(address);
          if (operation !== undefined) operations.push(operation);
        }
      }
    }
    if (current !== undefined) {
      for (const ip of newIPs) {
        if (!context.addresses.has(ip) && context.networks.some((network) => containsAddress(network, ip))) {
          operations.push({ type: "create", resource: this.addressResource, object: serviceIPAddress(ip, current) });
        }
      }
    }
    return operations;
  }

  private releaseAddress(address: KubernetesObject): StoreTransactionOperation | undefined {
    const expectedResourceVersion = this.requiredResourceVersion(address);
    if ((address.metadata.finalizers?.length ?? 0) === 0) {
      return { type: "delete", resource: this.addressResource, object: address, expectedResourceVersion };
    }
    if (address.metadata.deletionTimestamp !== undefined) return undefined;
    const updated = structuredClone(address);
    updated.metadata.deletionTimestamp = new Date().toISOString();
    updated.metadata.deletionGracePeriodSeconds = 0;
    return { type: "update", resource: this.addressResource, object: updated, expectedResourceVersion };
  }

  async previewCreate(service: KubernetesObject): Promise<KubernetesObject> {
    const [ledger, context] = await Promise.all([this.requireLedger(), this.serviceIPContext([service], true)]);
    return this.prepare(service, undefined, this.readLedgerState(ledger), context).object;
  }

  create(service: KubernetesObject): Promise<KubernetesObject> {
    return this.withAllocationLock(() => this.createWithAllocation(service));
  }

  private async createWithAllocation(service: KubernetesObject): Promise<KubernetesObject> {
    this.requireInitialized();
    let allAddresses = false, refresh: string | undefined;
    for (let attempt = 0; attempt < ALLOCATION_ATTEMPTS; attempt += 1) {
      const [ledger, context] = await Promise.all([
        this.requireLedger(), this.serviceIPContext([service], allAddresses, refresh),
      ]);
      const previous = this.readLedgerState(ledger);
      const prepared = this.prepare(service, undefined, previous, context);
      const operations: StoreTransactionOperation[] = [{
        type: "create",
        resource: this.serviceResource,
        object: prepared.object,
      }];
      if (!stateMatches(previous, prepared.state)) {
        operations.push({
          type: "update",
          resource: ALLOCATION_RESOURCE,
          object: this.ledgerObject(prepared.state, ledger),
          expectedResourceVersion: this.requiredResourceVersion(ledger),
        });
      }
      operations.push(...this.addressOperations(undefined, prepared.object, context));
      try {
        const results = await this.store.transact(operations);
        return results[0] as KubernetesObject;
      } catch (error) {
        if (this.isAllocationConflict(error)) {
          if (error instanceof ApiError && error.details.kind === this.addressResource.kind) {
            allAddresses = true;
            refresh = error.details.name;
          }
          await this.waitForAllocationRetry(attempt);
          continue;
        }
        throw error;
      }
    }
    throw new ApiError("Conflict", "service allocations are changing concurrently; retry the request", {
      name: objectName(service),
      kind: "Service",
    });
  }

  async previewUpdate(service: KubernetesObject, current: KubernetesObject): Promise<KubernetesObject> {
    const [ledger, context] = await Promise.all([this.requireLedger(), this.serviceIPContext([service, current], true)]);
    return this.prepare(service, current, this.readLedgerState(ledger), context).object;
  }

  update(service: KubernetesObject, current: KubernetesObject): Promise<KubernetesObject> {
    return this.withAllocationLock(() => this.updateWithAllocation(service, current));
  }

  private async updateWithAllocation(service: KubernetesObject, current: KubernetesObject): Promise<KubernetesObject> {
    this.requireInitialized();
    let allAddresses = false, refresh: string | undefined;
    for (let attempt = 0; attempt < ALLOCATION_ATTEMPTS; attempt += 1) {
      const [ledger, context] = await Promise.all([
        this.requireLedger(), this.serviceIPContext([service, current], allAddresses, refresh),
      ]);
      const previous = this.readLedgerState(ledger);
      const prepared = this.prepare(service, current, previous, context);
      const addressOperations = this.addressOperations(current, prepared.object, context);
      if (isDeepStrictEqual(current, prepared.object) && stateMatches(previous, prepared.state) && addressOperations.length === 0) return current;
      const operations: StoreTransactionOperation[] = [{
        type: "update",
        resource: this.serviceResource,
        object: prepared.object,
        expectedResourceVersion: this.requiredResourceVersion(current),
      }];
      if (!stateMatches(previous, prepared.state)) {
        operations.push({
          type: "update",
          resource: ALLOCATION_RESOURCE,
          object: this.ledgerObject(prepared.state, ledger),
          expectedResourceVersion: this.requiredResourceVersion(ledger),
        });
      }
      operations.push(...addressOperations);
      try {
        const results = await this.store.transact(operations);
        return results[0] as KubernetesObject;
      } catch (error) {
        if (this.isAllocationConflict(error)) {
          if (error instanceof ApiError && error.details.kind === this.addressResource.kind) {
            allAddresses = true;
            refresh = error.details.name;
          }
          await this.waitForAllocationRetry(attempt);
          continue;
        }
        throw error;
      }
    }
    throw new ApiError("Conflict", "service allocations are changing concurrently; retry the request", {
      name: objectName(service),
      kind: "Service",
    });
  }

  delete(current: KubernetesObject): Promise<KubernetesObject> {
    return this.withAllocationLock(() => this.deleteWithAllocation(current));
  }

  private async deleteWithAllocation(current: KubernetesObject): Promise<KubernetesObject> {
    this.requireInitialized();
    let refresh: string | undefined;
    for (let attempt = 0; attempt < ALLOCATION_ATTEMPTS; attempt += 1) {
      const [ledger, context] = await Promise.all([this.requireLedger(), this.serviceIPContext([current], false, refresh)]);
      const previous = this.readLedgerState(ledger);
      const next = cloneState(previous);
      for (const ip of this.serviceClusterIPs(current)) {
        if (!next.reservedClusterIPs.has(ip)) next.allocatedClusterIPs.delete(ip);
      }
      for (const port of serviceNodePorts(current)) next.allocatedNodePorts.delete(port);
      const operations: StoreTransactionOperation[] = [{
        type: "delete",
        resource: this.serviceResource,
        object: current,
        expectedResourceVersion: this.requiredResourceVersion(current),
      }];
      if (!stateMatches(previous, next)) {
        operations.push({
          type: "update",
          resource: ALLOCATION_RESOURCE,
          object: this.ledgerObject(next, ledger),
          expectedResourceVersion: this.requiredResourceVersion(ledger),
        });
      }
      operations.push(...this.addressOperations(current, undefined, context));
      try {
        const results = await this.store.transact(operations);
        return results[0] as KubernetesObject;
      } catch (error) {
        if (this.isAllocationConflict(error)) {
          if (error instanceof ApiError && error.details.kind === this.addressResource.kind) refresh = error.details.name;
          await this.waitForAllocationRetry(attempt);
          continue;
        }
        throw error;
      }
    }
    throw new ApiError("Conflict", "service allocations are changing concurrently; retry the request", {
      name: objectName(current),
      kind: "Service",
    });
  }

  private async reconcileStoredServices(): Promise<void> {
    const services = (await this.store.list(this.serviceResource)).items;
    for (const listed of services) {
      if (!this.serviceNeedsReconciliation(listed)) continue;
      const name = objectName(listed);
      if (name === undefined) continue;
      let current = await this.store.get(this.serviceResource, objectNamespace(listed), name);
      for (let attempt = 0; current !== undefined && attempt < 4; attempt += 1) {
        try {
          const updated = await this.update(current, current);
          current = isDeepStrictEqual(updated, current) ? undefined : updated;
        } catch (error) {
          if (!(error instanceof ApiError) || error.reason !== "Conflict") throw error;
          current = await this.store.get(this.serviceResource, objectNamespace(listed), name);
          if (current !== undefined && !this.serviceNeedsReconciliation(current)) current = undefined;
        }
      }
    }
  }

  private async rebuildLedgerFromServices(): Promise<void> {
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const ledger = await this.requireLedger();
      const current = this.readLedgerState(ledger);
      const services = (await this.store.list(this.serviceResource)).items;
      const reconciled = this.stateFromExistingServices(services);
      if (stateMatches(current, reconciled)) return;
      try {
        await this.store.transact([{
          type: "update",
          resource: ALLOCATION_RESOURCE,
          object: this.ledgerObject(reconciled, ledger),
          expectedResourceVersion: this.requiredResourceVersion(ledger),
        }]);
        return;
      } catch (error) {
        if (this.isLedgerConflict(error)) continue;
        throw error;
      }
    }
    throw new ApiError("Conflict", "service allocations are changing concurrently; restart the API server", {
      name: ALLOCATION_OBJECT_NAME,
      kind: ALLOCATION_RESOURCE.kind,
    });
  }

  private serviceNeedsReconciliation(service: KubernetesObject): boolean {
    const spec = serviceSpec(service);
    const type = serviceType(service);
    if (type === "ExternalName") return false;
    if (spec.type === undefined || !Array.isArray(spec.clusterIPs)) return true;
    if (type === "LoadBalancer" && spec.allocateLoadBalancerNodePorts === undefined) return true;
    if (serviceExternallyAccessible(spec) && (spec.externalTrafficPolicy === undefined || spec.externalTrafficPolicy === "")) return true;
    if (typeof spec.ipFamilyPolicy !== "string") return true;
    if (!Array.isArray(spec.ipFamilies)) return true;
    const ips = serviceClusterIPValues(service);
    if (ips.length === 0 && spec.clusterIP !== "None") return true;
    if (spec.clusterIP !== ips[0] || !isDeepStrictEqual(spec.clusterIPs, ips)) return true;
    if (ips.some((ip) => ip === "") && spec.clusterIP !== "None") return true;
    if (serviceNeedsNodePorts(service) && Array.isArray(spec.ports)) {
      return spec.ports.some((port) => {
        const value = asRecord(port)?.nodePort;
        return value === undefined || value === 0;
      });
    }
    return serviceNeedsHealthCheckNodePort(service) && (spec.healthCheckNodePort === undefined || spec.healthCheckNodePort === 0);
  }

  private stateFromExistingServices(services: KubernetesObject[]): AllocationState {
    const state: AllocationState = {
      clusterIPRanges: this.ranges.map((range) => range.cidr),
      nodePortRange: this.nodePortRange.canonical,
      reservedClusterIPs: new Set(this.ranges.map((range) => addressFromValue(range.family, range.first))),
      allocatedClusterIPs: new Set(),
      allocatedNodePorts: new Set(),
    };
    const ipOwners = new Map<string, string>();
    const portOwners = new Map<number, string>();
    for (const service of services) {
      const owner = objectKey(service);
      const serviceIPs = serviceClusterIPValues(service);
      if (serviceType(service) === "ExternalName") {
        const spec = serviceSpec(service);
        if (
          serviceIPs.some((ip) => ip !== "") ||
          asString(spec.clusterIP) !== undefined && asString(spec.clusterIP) !== "" ||
          Array.isArray(spec.ipFamilies) && spec.ipFamilies.length > 0 ||
          spec.ipFamilyPolicy !== undefined ||
          spec.allocateLoadBalancerNodePorts !== undefined ||
          spec.loadBalancerClass !== undefined ||
          spec.externalTrafficPolicy !== undefined && spec.externalTrafficPolicy !== "" ||
          serviceNodePorts(service).size > 0
        ) {
          throw new Error(`stored ExternalName Service ${owner} contains fields that require allocation`);
        }
      } else {
        const serviceIPSet = new Set<string>();
        for (const rawIP of serviceIPs) {
          if (rawIP === "None" || rawIP === "") continue;
          const parsed = parseAddress(rawIP);
          if (parsed === undefined) throw new Error(`stored Service ${owner} has invalid cluster IP ${rawIP}`);
          if (!this.rangesByFamily.has(parsed.family)) {
            throw new Error(`stored Service ${owner} has ClusterIP ${parsed.canonical} in an unconfigured family`);
          }
          if (serviceIPSet.has(parsed.canonical)) throw new Error(`stored Service ${owner} repeats ClusterIP ${parsed.canonical}`);
          serviceIPSet.add(parsed.canonical);
          const existingOwner = ipOwners.get(parsed.canonical);
          if (existingOwner !== undefined && existingOwner !== owner) {
            throw new Error(`stored Services ${existingOwner} and ${owner} share ClusterIP ${parsed.canonical}`);
          }
          ipOwners.set(parsed.canonical, owner);
          if (state.reservedClusterIPs.has(parsed.canonical)) {
            if (!isDefaultKubernetesService(service)) {
              throw new Error(`stored Service ${owner} uses reserved ClusterIP ${parsed.canonical}`);
            }
          } else {
            state.allocatedClusterIPs.add(parsed.canonical);
          }
        }
      }
      const servicePorts = new Set<number>();
      const spec = serviceSpec(service);
      if (Array.isArray(spec.ports)) {
        for (const entry of spec.ports) {
          const value = asRecord(entry)?.nodePort;
          if (typeof value === "number" && Number.isInteger(value) && value > 0) servicePorts.add(value);
        }
      }
      const healthCheckNodePort = spec.healthCheckNodePort;
      if (typeof healthCheckNodePort === "number" && healthCheckNodePort > 0 && servicePorts.has(healthCheckNodePort)) {
        throw new Error(`stored Service ${owner} uses NodePort ${healthCheckNodePort} for both a Service port and health check`);
      }
      for (const port of serviceNodePorts(service)) {
        if (port < this.nodePortRange.base || port > this.nodePortRange.end) {
          throw new Error(`stored Service ${owner} has NodePort ${port} outside the configured NodePort range`);
        }
        const existingOwner = portOwners.get(port);
        if (existingOwner !== undefined && existingOwner !== owner) {
          throw new Error(`stored Services ${existingOwner} and ${owner} share NodePort ${port}`);
        }
        portOwners.set(port, owner);
        state.allocatedNodePorts.add(port);
      }
    }
    return state;
  }

  private prepare(service: KubernetesObject, oldService: KubernetesObject | undefined, state: AllocationState,
    context: ServiceIPContext): PreparedService {
    const object = structuredClone(service);
    const spec = { ...serviceSpec(object) };
    object.spec = spec;
    spec.type = asString(spec.type) ?? "ClusterIP";
    const oldSpec = oldService === undefined ? {} : serviceSpec(oldService);
    if (spec.loadBalancerClass === null) delete spec.loadBalancerClass;
    if (spec.type !== "LoadBalancer") {
      if (oldService !== undefined && oldServiceTypeWasLoadBalancer(oldService)) {
        if (isDeepStrictEqual(spec.allocateLoadBalancerNodePorts, oldSpec.allocateLoadBalancerNodePorts)) {
          delete spec.allocateLoadBalancerNodePorts;
        }
        if (isDeepStrictEqual(spec.loadBalancerClass, oldSpec.loadBalancerClass)) delete spec.loadBalancerClass;
      }
      if (spec.allocateLoadBalancerNodePorts !== undefined) {
        throw serviceError(object, "spec.allocateLoadBalancerNodePorts", "this field only applies to LoadBalancer Services");
      }
      if (spec.loadBalancerClass !== undefined) {
        throw serviceError(object, "spec.loadBalancerClass", "this field only applies to LoadBalancer Services");
      }
    } else {
      if (spec.loadBalancerClass !== undefined && !validQualifiedName(spec.loadBalancerClass)) {
        throw serviceError(object, "spec.loadBalancerClass", "must be a valid qualified name");
      }
      if (oldService !== undefined && oldServiceTypeWasLoadBalancer(oldService) &&
        !isDeepStrictEqual(spec.loadBalancerClass, oldSpec.loadBalancerClass ?? undefined)) {
        throw serviceError(object, "spec.loadBalancerClass", "loadBalancerClass is immutable");
      }
    }
    if (serviceExternallyAccessible(spec)) {
      if (spec.externalTrafficPolicy === undefined || spec.externalTrafficPolicy === "") {
        spec.externalTrafficPolicy = "Cluster";
      }
    } else {
      if (
        oldService !== undefined && serviceExternallyAccessible(oldSpec) &&
        isDeepStrictEqual(spec.externalTrafficPolicy, oldSpec.externalTrafficPolicy)
      ) delete spec.externalTrafficPolicy;
      else if (spec.externalTrafficPolicy !== undefined && spec.externalTrafficPolicy !== "") {
        throw serviceError(object, "spec.externalTrafficPolicy", "this field requires an externally accessible Service");
      }
      if (spec.externalTrafficPolicy === "") delete spec.externalTrafficPolicy;
    }
    if (spec.type !== "LoadBalancer") {
      const status = asRecord(object.status);
      if (status?.loadBalancer !== undefined) object.status = { ...status, loadBalancer: {} };
    }
    const oldIPs = oldService === undefined ? [] : this.serviceClusterIPs(oldService);
    const oldNodePorts = oldService === undefined ? new Set<number>() : serviceNodePorts(oldService);
    const next = cloneState(state);
    for (const ip of oldIPs) {
      if (!next.reservedClusterIPs.has(ip)) next.allocatedClusterIPs.delete(ip);
    }
    for (const port of oldNodePorts) next.allocatedNodePorts.delete(port);

    if (spec.type === "LoadBalancer" && spec.allocateLoadBalancerNodePorts === undefined) {
      spec.allocateLoadBalancerNodePorts = true;
    }
    if (spec.type === "ExternalName") {
      if (oldService !== undefined && serviceNeedsClusterIP(oldService)) {
        const oldClusterIP = asString(oldSpec.clusterIP) ?? "";
        const oldClusterIPs = Array.isArray(oldSpec.clusterIPs)
          ? oldSpec.clusterIPs.filter((value): value is string => typeof value === "string")
          : oldClusterIP === "" ? [] : [oldClusterIP];
        const requestedClusterIP = asString(spec.clusterIP) ?? "";
        const requestedClusterIPs = Array.isArray(spec.clusterIPs)
          ? spec.clusterIPs.filter((value): value is string => typeof value === "string")
          : requestedClusterIP === "" ? [] : [requestedClusterIP];
        if (requestedClusterIP === oldClusterIP && isDeepStrictEqual(requestedClusterIPs, oldClusterIPs)) {
          delete spec.clusterIP;
          delete spec.clusterIPs;
        }
        if (isDeepStrictEqual(spec.ipFamilies, oldSpec.ipFamilies)) delete spec.ipFamilies;
        if (isDeepStrictEqual(spec.ipFamilyPolicy, oldSpec.ipFamilyPolicy)) delete spec.ipFamilyPolicy;
        if (
          oldServiceTypeWasLoadBalancer(oldService) &&
          isDeepStrictEqual(spec.allocateLoadBalancerNodePorts, oldSpec.allocateLoadBalancerNodePorts)
        ) delete spec.allocateLoadBalancerNodePorts;
      }
      const requestedClusterIP = asString(spec.clusterIP);
      const requestedClusterIPs = Array.isArray(spec.clusterIPs) ? spec.clusterIPs : [];
      if ((requestedClusterIP !== undefined && requestedClusterIP !== "") || requestedClusterIPs.some((ip) => ip !== "")) {
        throw serviceError(object, "spec.clusterIP", "ExternalName Services do not allocate a ClusterIP");
      }
      if (Array.isArray(spec.ipFamilies) && spec.ipFamilies.length > 0) {
        throw serviceError(object, "spec.ipFamilies", "ExternalName Services do not use IP families");
      }
      if (spec.ipFamilyPolicy !== undefined) {
        throw serviceError(object, "spec.ipFamilyPolicy", "ExternalName Services do not use an IP family policy");
      }
      if (spec.allocateLoadBalancerNodePorts !== undefined) {
        throw serviceError(object, "spec.allocateLoadBalancerNodePorts", "this field only applies to LoadBalancer Services");
      }
      delete spec.clusterIP;
      delete spec.clusterIPs;
      delete spec.ipFamilies;
      delete spec.ipFamilyPolicy;
      this.prepareNodePorts(object, spec, oldService, next, false);
      return { object, state: next };
    }

    const addressPlan = this.prepareClusterIPs(object, spec, oldService, oldSpec, oldIPs, next, context);
    this.prepareNodePorts(object, spec, oldService, next, true);
    if (addressPlan !== undefined) {
      spec.clusterIP = addressPlan.clusterIP;
      spec.clusterIPs = addressPlan.clusterIPs;
      spec.ipFamilies = addressPlan.ipFamilies;
      spec.ipFamilyPolicy = addressPlan.ipFamilyPolicy;
    }
    return { object, state: next };
  }

  private prepareClusterIPs(
    service: KubernetesObject,
    spec: RecordValue,
    oldService: KubernetesObject | undefined,
    oldSpec: RecordValue,
    oldIPs: string[],
    next: AllocationState,
    context: ServiceIPContext,
  ): { clusterIP: string; clusterIPs: string[]; ipFamilies: AddressType[]; ipFamilyPolicy: string } | undefined {
    let clusterIP = asString(spec.clusterIP) ?? "";
    let clusterIPs = Array.isArray(spec.clusterIPs)
      ? spec.clusterIPs.filter((value): value is string => typeof value === "string")
      : [];
    if (oldService !== undefined && serviceNeedsClusterIP(oldService)) {
      if (clusterIP === "" && clusterIPs.length === 0) {
        clusterIP = asString(oldSpec.clusterIP) ?? "";
        clusterIPs = Array.isArray(oldSpec.clusterIPs)
          ? oldSpec.clusterIPs.filter((value): value is string => typeof value === "string")
          : [];
      } else if (clusterIPs.length === 0 && clusterIP === asString(oldSpec.clusterIP)) {
        clusterIPs = Array.isArray(oldSpec.clusterIPs)
          ? oldSpec.clusterIPs.filter((value): value is string => typeof value === "string")
          : [];
      }
    }
    if (clusterIP === "" && clusterIPs.length > 0) clusterIP = clusterIPs[0] ?? "";
    if (clusterIPs.length === 0 && clusterIP !== "") clusterIPs = [clusterIP];
    if (clusterIP !== "" && clusterIPs.length > 0 && clusterIPs[0] !== clusterIP) {
      throw serviceError(service, "spec.clusterIPs", "clusterIP must match the first entry in clusterIPs");
    }
    if (oldService !== undefined && serviceNeedsClusterIP(oldService) &&
      oldSpec.clusterIP === "None" && clusterIP !== "None") {
      throw serviceError(service, "spec.clusterIP", "clusterIP is immutable");
    }
    if (clusterIP === "None" || clusterIPs[0] === "None") {
      if (clusterIP !== "" && clusterIP !== "None" || clusterIPs.some((ip, index) => index > 0 && ip !== "")) {
        throw serviceError(service, "spec.clusterIPs", "headless Services use only the ClusterIP value None");
      }
      if (oldService !== undefined && oldIPs.some((ip) => ip !== "None")) {
        throw serviceError(service, "spec.clusterIP", "clusterIP is immutable");
      }
      clusterIP = "None";
      clusterIPs = ["None"];
      const policy = this.defaultIPFamilyPolicy(spec, oldSpec, service, true);
      const families = this.readIPFamilies(spec, service);
      const oldFamilies = oldService === undefined ? [] : this.readIPFamilies(oldSpec, oldService);
      if (policy === "SingleStack" && families.length > 1 && isDeepStrictEqual(families, oldFamilies)) {
        families.splice(1);
      }
      if (policy === "SingleStack" && families.length > 1) {
        throw serviceError(service, "spec.ipFamilyPolicy", "multiple IP families require a dual-stack policy");
      }
      if (policy !== "SingleStack" && oldFamilies.length > families.length && families.length > 0) {
        throw serviceError(service, "spec.ipFamilyPolicy", "must be SingleStack to release the secondary IP family");
      }
      if (families.length === 0) families.push(this.ranges[0]?.family ?? "IPv4");
      if (families.length > 2) throw serviceError(service, "spec.ipFamilies", "at most two IP families can be specified");
      const selector = asRecord(spec.selector);
      const selectorless = selector === undefined || Object.keys(selector).length === 0;
      if (!selectorless && policy === "RequireDualStack" && this.rangesByFamily.size < 2) {
        throw serviceError(service, "spec.ipFamilyPolicy", "the cluster is not configured for dual-stack Services");
      }
      if (!selectorless && families.some((family) => !this.rangesByFamily.has(family))) {
        throw serviceError(service, "spec.ipFamilies", "the requested IP family is not configured on this cluster");
      }
      if (policy !== "SingleStack" && families.length === 1 && (selectorless || this.rangesByFamily.size === 2)) {
        const alternate = families[0] === "IPv4" ? "IPv6" : "IPv4";
        if (!families.includes(alternate)) families.push(alternate);
      }
      return { clusterIP, clusterIPs, ipFamilies: families, ipFamilyPolicy: policy };
    }

    const policy = this.defaultIPFamilyPolicy(spec, oldSpec, service, false);
    let families = this.readIPFamilies(spec, service);
    if (oldService !== undefined && serviceNeedsClusterIP(oldService)) {
      const oldFamilies = this.readIPFamilies(oldSpec, oldService);
      const oldClusterIPs = serviceClusterIPValues(oldService);
      if (policy === "SingleStack") {
        if (clusterIPs.length > 1 && isDeepStrictEqual(clusterIPs, oldClusterIPs)) clusterIPs = clusterIPs.slice(0, 1);
        if (families.length > 1 && isDeepStrictEqual(families, oldFamilies)) families = families.slice(0, 1);
      } else {
        if (oldClusterIPs.length > clusterIPs.length) {
          throw serviceError(service, "spec.ipFamilyPolicy", "must be SingleStack to release the secondary ClusterIP");
        }
        if (families.length > 0 && oldFamilies.length > families.length) {
          throw serviceError(service, "spec.ipFamilyPolicy", "must be SingleStack to release the secondary IP family");
        }
      }
    }
    const requestedAddresses: ParsedAddress[] = [];
    for (let index = 0; index < clusterIPs.length; index += 1) {
      const raw = clusterIPs[index] as string;
      if (raw === "") {
        requestedAddresses.push({ family: "IPv4", canonical: "", value: 0n });
        continue;
      }
      const parsed = parseAddress(raw);
      if (parsed === undefined) {
        throw serviceError(service, `spec.clusterIPs[${index}]`, "must be a valid IPv4 or IPv6 address");
      }
      requestedAddresses.push(parsed);
    }
    if (families.length === 0 && requestedAddresses.length > 0) {
      families = requestedAddresses.map((address) => address.family);
    }
    if (families.length === 0) families = [this.ranges[0]?.family ?? "IPv4"];
    if (families.length > 2) throw serviceError(service, "spec.ipFamilies", "at most two IP families can be specified");

    const configuredFamilies = this.ranges.map((range) => range.family);
    if (policy === "RequireDualStack" && configuredFamilies.length < 2) {
      throw serviceError(service, "spec.ipFamilyPolicy", "the cluster is not configured for dual-stack Services");
    }
    if (policy !== "SingleStack" && families.length === 1 && configuredFamilies.length === 2) {
      const alternate = families[0] === "IPv4" ? "IPv6" : "IPv4";
      if (!families.includes(alternate)) families.push(alternate);
    }
    if (policy === "SingleStack" && (families.length > 1 || requestedAddresses.length > 1)) {
      throw serviceError(service, "spec.ipFamilyPolicy", "must be PreferDualStack or RequireDualStack for multiple ClusterIPs");
    }
    if (policy === "RequireDualStack" && families.length < 2) {
      const alternate = families[0] === "IPv4" ? "IPv6" : "IPv4";
      families.push(alternate);
    }
    if (families.some((family) => !this.rangesByFamily.has(family))) {
      throw serviceError(service, "spec.ipFamilies", "the requested IP family is not configured on this cluster");
    }
    if (requestedAddresses.length > families.length) {
      throw serviceError(service, "spec.clusterIPs", "clusterIPs has more addresses than ipFamilies");
    }
    for (let index = 0; index < requestedAddresses.length; index += 1) {
      const address = requestedAddresses[index] as ParsedAddress;
      const family = families[index];
      if (address.canonical !== "" && address.family !== family) {
        throw serviceError(service, `spec.clusterIPs[${index}]`, "the address family must match ipFamilies");
      }
    }
    if (oldService !== undefined && serviceNeedsClusterIP(oldService)) {
      const oldRawFirst = serviceClusterIPValues(oldService)[0];
      const oldFirst = oldRawFirst === undefined || oldRawFirst === "None"
        ? oldRawFirst
        : parseAddress(oldRawFirst)?.canonical ?? oldRawFirst;
      const newFirst = clusterIPs[0] === "" ? undefined : requestedAddresses[0]?.canonical;
      if (oldFirst !== undefined && oldFirst !== "None" && newFirst !== undefined && newFirst !== oldFirst) {
        throw serviceError(service, "spec.clusterIP", "clusterIP is immutable");
      }
      const oldFamilies = this.readIPFamilies(oldSpec, oldService);
      if (oldFamilies.length > 0 && families[0] !== oldFamilies[0]) {
        throw serviceError(service, "spec.ipFamilies[0]", "the primary IP family is immutable");
      }
      for (let index = 0; index < Math.min(oldIPs.length, families.length); index += 1) {
        const oldIP = oldIPs[index];
        const requested = requestedAddresses[index];
        if (oldIP !== undefined && (requested === undefined || requested.canonical === "" || requested.canonical !== oldIP)) {
          throw serviceError(service, `spec.clusterIPs[${index}]`, "allocated ClusterIP values are immutable");
        }
      }
      if (oldIPs.length > families.length && policy !== "SingleStack") {
        throw serviceError(service, "spec.ipFamilyPolicy", "must be SingleStack to release the secondary ClusterIP");
      }
    }

    const used = new Set([...next.reservedClusterIPs, ...next.allocatedClusterIPs, ...context.addresses.keys()]);
    const newIPs: string[] = [];
    for (let index = 0; index < families.length; index += 1) {
      const family = families[index] as AddressType;
      const requested = requestedAddresses[index];
      const ranges = context.ranges.filter((range) => range.family === family);
      let ip: string;
      if (requested === undefined || requested.canonical === "") {
        let available: string | undefined;
        for (const range of ranges) {
          available = nextAddress(range, used);
          if (available !== undefined) break;
        }
        if (available === undefined) {
          throw new ApiError("InternalError", `failed to allocate a ClusterIP for Service ${objectName(service) ?? ""}`, {
            name: objectName(service),
            kind: "Service",
          });
        }
        ip = available;
      } else {
        ip = requested.canonical;
        const isOldAllocation = oldIPs.includes(ip);
        const isReservedSystemAllocation = isDefaultKubernetesService(service) && next.reservedClusterIPs.has(ip);
        const existing = context.addresses.get(ip);
        if (!ranges.some((range) => rangeContains(range, requested)) && !isOldAllocation) {
          throw serviceError(service, `spec.clusterIPs[${index}]`, "must be inside a ready ServiceCIDR for the requested family");
        }
        if (used.has(ip) && !isOldAllocation &&
          (!isReservedSystemAllocation || existing !== undefined && !referencesService(existing, service))) {
          throw allocationConflictError(service, `spec.clusterIPs[${index}]`, `ClusterIP ${ip} is already allocated`);
        }
      }
      if (newIPs.includes(ip)) throw serviceError(service, "spec.clusterIPs", "ClusterIP values must be unique");
      newIPs.push(ip);
      used.add(ip);
    }

    for (const ip of newIPs) if (!next.reservedClusterIPs.has(ip)) next.allocatedClusterIPs.add(ip);
    return {
      clusterIP: newIPs[0] as string,
      clusterIPs: newIPs,
      ipFamilies: families,
      ipFamilyPolicy: policy,
    };
  }

  private prepareNodePorts(
    service: KubernetesObject,
    spec: RecordValue,
    oldService: KubernetesObject | undefined,
    next: AllocationState,
    clusterIPService: boolean,
  ): void {
    const supportsNodePorts = clusterIPService && serviceSupportsNodePorts(service);
    const needsAutomaticPorts = supportsNodePorts && serviceNeedsNodePorts(service);
    const needsHealthCheck = clusterIPService && serviceNeedsHealthCheckNodePort(service);
    const ports = Array.isArray(spec.ports) ? spec.ports.map((entry) => asRecord(entry) === undefined ? entry : { ...asRecord(entry) }) : [];
    spec.ports = ports;
    const oldSpec = oldService === undefined ? {} : serviceSpec(oldService);
    const oldPorts = Array.isArray(oldSpec.ports) ? oldSpec.ports : [];
    const oldPortValues = new Set<number>();
    const oldByName = new Map<string, number>();
    for (const entry of oldPorts) {
      const oldPort = asRecord(entry);
      const nodePort = oldPort?.nodePort;
      if (typeof nodePort !== "number" || !Number.isInteger(nodePort) || nodePort < 1) continue;
      oldPortValues.add(nodePort);
      const name = asString(oldPort?.name) ?? "";
      if (!oldByName.has(name)) oldByName.set(name, nodePort);
    }

    const explicitValues = new Set<number>();
    for (let index = 0; index < ports.length; index += 1) {
      const port = asRecord(ports[index]);
      if (port === undefined || port.nodePort === undefined || port.nodePort === null) continue;
      if (typeof port.nodePort !== "number" || !Number.isInteger(port.nodePort) || port.nodePort < 0 || port.nodePort > 65_535) {
        throw serviceError(service, `spec.ports[${index}].nodePort`, "must be an integer between 0 and 65535");
      }
      if (port.nodePort > 0) explicitValues.add(port.nodePort);
    }

    if (!supportsNodePorts) {
      for (let index = 0; index < ports.length; index += 1) {
        const port = asRecord(ports[index]);
        if (port === undefined) continue;
        const nodePort = typeof port.nodePort === "number" ? port.nodePort : 0;
        if (nodePort > 0 && !oldPortValues.has(nodePort)) {
          throw serviceError(service, `spec.ports[${index}].nodePort`, "nodePort is only supported for NodePort and LoadBalancer Services");
        }
        delete port.nodePort;
      }
    } else {
      // Keep this Service's reservations separate from ports owned by other Services.
      const reserved = new Set(explicitValues);
      if (needsAutomaticPorts && oldService !== undefined && serviceSupportsNodePorts(oldService)) {
        for (const entry of ports) {
          const port = asRecord(entry);
          if (port === undefined || typeof port.nodePort === "number" && port.nodePort > 0) continue;
          const prior = oldByName.get(asString(port.name) ?? "");
          if (prior !== undefined && !explicitValues.has(prior)) {
            port.nodePort = prior;
            reserved.add(prior);
          }
        }
      }

      if (needsHealthCheck && typeof spec.healthCheckNodePort === "number") reserved.add(spec.healthCheckNodePort);
      const used = new Set(next.allocatedNodePorts);
      const oldHealthCheckNodePort = oldService !== undefined && serviceNeedsHealthCheckNodePort(oldService)
        ? serviceSpec(oldService).healthCheckNodePort
        : undefined;
      if (typeof oldHealthCheckNodePort === "number" && oldHealthCheckNodePort > 0) {
        used.add(oldHealthCheckNodePort);
      }
      const assignedByServicePort = new Map<number, number>();
      const protocolsByNodePort = new Map<number, Set<string>>();
      for (let index = 0; index < ports.length; index += 1) {
        const port = asRecord(ports[index]);
        if (port === undefined) continue;
        const servicePort = port.port;
        if (typeof servicePort !== "number" || !Number.isInteger(servicePort) || servicePort < 1 || servicePort > 65_535) {
          throw serviceError(service, `spec.ports[${index}].port`, "must be an integer between 1 and 65535");
        }
        const requested = typeof port.nodePort === "number" ? port.nodePort : 0;
        if (requested === 0 && !needsAutomaticPorts) {
          delete port.nodePort;
          continue;
        }
        const protocol = asString(port.protocol) ?? "TCP";
        const existingForServicePort = assignedByServicePort.get(servicePort);
        let allocated = requested;
        if (allocated === 0 && existingForServicePort !== undefined) {
          allocated = existingForServicePort;
        } else if (allocated === 0) {
          allocated = this.allocateNodePort(used, reserved);
          if (allocated === 0) {
            throw new ApiError("InternalError", `failed to allocate a NodePort for Service ${objectName(service) ?? ""}`, {
              name: objectName(service),
              kind: "Service",
            });
          }
        } else if (allocated < this.nodePortRange.base || allocated > this.nodePortRange.end) {
          throw serviceError(service, `spec.ports[${index}].nodePort`, `must be in the ${this.nodePortRange.canonical} range`);
        }

        const protocols = protocolsByNodePort.get(allocated) ?? new Set<string>();
        if (protocols.has(protocol)) {
          throw serviceError(service, `spec.ports[${index}].nodePort`, `NodePort ${allocated} is duplicated for protocol ${protocol}`);
        }
        if (used.has(allocated) && protocols.size === 0 && !oldPortValues.has(allocated)) {
          throw allocationConflictError(service, `spec.ports[${index}].nodePort`, `NodePort ${allocated} is already allocated`);
        }
        protocols.add(protocol);
        protocolsByNodePort.set(allocated, protocols);
        used.add(allocated);
        assignedByServicePort.set(servicePort, allocated);
        port.nodePort = allocated;
      }
      next.allocatedNodePorts = used;
    }

    const suppliedHealthCheckNodePort = spec.healthCheckNodePort;
    if (
      suppliedHealthCheckNodePort !== undefined &&
      suppliedHealthCheckNodePort !== null &&
      (typeof suppliedHealthCheckNodePort !== "number" || !Number.isInteger(suppliedHealthCheckNodePort) || suppliedHealthCheckNodePort < 0 || suppliedHealthCheckNodePort > 65_535)
    ) {
      throw serviceError(service, "spec.healthCheckNodePort", "must be an integer between 0 and 65535");
    }
    const requestedHealthCheckNodePort = typeof suppliedHealthCheckNodePort === "number"
      ? suppliedHealthCheckNodePort
      : 0;
    const oldNeedsHealthCheck = oldService !== undefined && serviceNeedsHealthCheckNodePort(oldService);
    const oldHealthCheckNodePort = oldNeedsHealthCheck ? serviceSpec(oldService as KubernetesObject).healthCheckNodePort : undefined;

    if (needsHealthCheck) {
      let healthCheckNodePort = requestedHealthCheckNodePort;
      if (oldNeedsHealthCheck && typeof oldHealthCheckNodePort === "number" && oldHealthCheckNodePort > 0) {
        if (healthCheckNodePort > 0 && healthCheckNodePort !== oldHealthCheckNodePort) {
          throw serviceError(service, "spec.healthCheckNodePort", "healthCheckNodePort is immutable");
        }
        healthCheckNodePort = oldHealthCheckNodePort;
      }
      if (healthCheckNodePort === 0) healthCheckNodePort = this.allocateNodePort(next.allocatedNodePorts);
      if (healthCheckNodePort === 0) {
        throw new ApiError("InternalError", `failed to allocate a health check NodePort for Service ${objectName(service) ?? ""}`, {
          name: objectName(service),
          kind: "Service",
        });
      }
      if (healthCheckNodePort < this.nodePortRange.base || healthCheckNodePort > this.nodePortRange.end) {
        throw serviceError(service, "spec.healthCheckNodePort", `must be in the ${this.nodePortRange.canonical} range`);
      }
      const alreadyAllocated = next.allocatedNodePorts.has(healthCheckNodePort);
      const isOldHealthPort = oldNeedsHealthCheck && oldHealthCheckNodePort === healthCheckNodePort;
      if (alreadyAllocated && !isOldHealthPort) {
        throw allocationConflictError(service, "spec.healthCheckNodePort", `NodePort ${healthCheckNodePort} is already allocated`);
      }
      next.allocatedNodePorts.add(healthCheckNodePort);
      spec.healthCheckNodePort = healthCheckNodePort;
    } else {
      if (requestedHealthCheckNodePort > 0 && (!oldNeedsHealthCheck || oldHealthCheckNodePort !== requestedHealthCheckNodePort)) {
        throw serviceError(service, "spec.healthCheckNodePort", "healthCheckNodePort only applies to LoadBalancer Services with externalTrafficPolicy Local");
      }
      for (const entry of ports) {
        const port = asRecord(entry);
        if (port !== undefined && !supportsNodePorts) delete port.nodePort;
      }
      if (oldNeedsHealthCheck && typeof oldHealthCheckNodePort === "number") {
        next.allocatedNodePorts.delete(oldHealthCheckNodePort);
      }
      delete spec.healthCheckNodePort;
    }
  }

  private allocateNodePort(used: Set<number>, reserved?: ReadonlySet<number>): number {
    const staticBandSize = this.nodePortRange.size <= 16
      ? 0
      : Math.min(Math.max(16, Math.floor(this.nodePortRange.size / 32)), 128);
    const dynamicStart = this.nodePortRange.base + staticBandSize;
    for (let port = dynamicStart; port <= this.nodePortRange.end; port += 1) {
      if (!used.has(port) && !reserved?.has(port)) return port;
    }
    for (let port = this.nodePortRange.base; port < dynamicStart; port += 1) {
      if (!used.has(port) && !reserved?.has(port)) return port;
    }
    return 0;
  }

  private readIPFamilies(spec: RecordValue, service: KubernetesObject): AddressType[] {
    if (!Array.isArray(spec.ipFamilies)) return [];
    const families: AddressType[] = [];
    for (const value of spec.ipFamilies) {
      if (value !== "IPv4" && value !== "IPv6") {
        throw serviceError(service, "spec.ipFamilies", "values must be IPv4 or IPv6");
      }
      if (families.includes(value)) throw serviceError(service, "spec.ipFamilies", "IP families must be unique");
      families.push(value);
    }
    return families;
  }

  private defaultIPFamilyPolicy(
    spec: RecordValue,
    oldSpec: RecordValue,
    service: KubernetesObject,
    headless: boolean,
  ): string {
    const supplied = asString(spec.ipFamilyPolicy);
    const old = asString(oldSpec.ipFamilyPolicy);
    const selector = asRecord(spec.selector);
    const defaultPolicy = headless && (selector === undefined || Object.keys(selector).length === 0)
      ? "RequireDualStack"
      : "SingleStack";
    const policy = supplied ?? old ?? defaultPolicy;
    if (policy !== "SingleStack" && policy !== "PreferDualStack" && policy !== "RequireDualStack") {
      throw serviceError(service, "spec.ipFamilyPolicy", "must be SingleStack, PreferDualStack, or RequireDualStack");
    }
    return policy;
  }

  private serviceClusterIPs(service: KubernetesObject): string[] {
    return serviceClusterIPValues(service).flatMap((rawIP) => {
      if (rawIP === "None") return [];
      const parsed = parseAddress(rawIP);
      return parsed === undefined ? [] : [parsed.canonical];
    });
  }

  private readLedgerState(ledger: KubernetesObject): AllocationState {
    const spec = asRecord(ledger.spec);
    if (spec === undefined || spec.schemaVersion !== 1) throw ledgerOwnerError("has an unsupported format");
    const ranges = Array.isArray(spec.clusterIPRanges) ? spec.clusterIPRanges : [];
    const nodePortRange = asString(spec.nodePortRange);
    if (
      ranges.length !== this.ranges.length ||
      ranges.some((range, index) => range !== this.ranges[index]?.cidr) ||
      nodePortRange !== this.nodePortRange.canonical
    ) {
      throw new Error("configured Service IP or NodePort ranges do not match the persisted allocation ledger");
    }
    const reserved = Array.isArray(spec.reservedClusterIPs)
      ? spec.reservedClusterIPs.filter((value): value is string => typeof value === "string")
      : [];
    const allocatedIPs = Array.isArray(spec.allocatedClusterIPs)
      ? spec.allocatedClusterIPs.filter((value): value is string => typeof value === "string")
      : [];
    const allocatedNodePorts = Array.isArray(spec.allocatedNodePorts)
      ? spec.allocatedNodePorts.filter((value): value is number => typeof value === "number" && Number.isInteger(value))
      : [];
    const expectedReserved = new Set(this.ranges.map((range) => addressFromValue(range.family, range.first)));
    const actualReserved = new Set(reserved);
    if (actualReserved.size !== reserved.length || !sameSet(actualReserved, expectedReserved)) {
      throw ledgerOwnerError("has invalid reserved ClusterIPs");
    }
    for (const ip of allocatedIPs) {
      const parsed = parseAddress(ip);
      if (parsed === undefined || parsed.canonical !== ip || !this.rangesByFamily.has(parsed.family) || expectedReserved.has(ip)) {
        throw ledgerOwnerError("has an invalid allocated ClusterIP");
      }
    }
    for (const port of allocatedNodePorts) {
      if (port < this.nodePortRange.base || port > this.nodePortRange.end) {
        throw ledgerOwnerError("has an invalid allocated NodePort");
      }
    }
    return {
      clusterIPRanges: this.ranges.map((range) => range.cidr),
      nodePortRange: this.nodePortRange.canonical,
      reservedClusterIPs: new Set(reserved),
      allocatedClusterIPs: new Set(allocatedIPs),
      allocatedNodePorts: new Set(allocatedNodePorts),
    };
  }

  private ledgerObject(state: AllocationState, current?: KubernetesObject): KubernetesObject {
    const metadata = current === undefined
      ? {
        name: ALLOCATION_OBJECT_NAME,
        uid: randomUUID(),
        creationTimestamp: new Date().toISOString(),
      }
      : structuredClone(current.metadata);
    return {
      apiVersion: ALLOCATION_RESOURCE.apiVersion,
      kind: ALLOCATION_RESOURCE.kind,
      metadata,
      spec: {
        schemaVersion: 1,
        clusterIPRanges: [...state.clusterIPRanges],
        nodePortRange: state.nodePortRange,
        reservedClusterIPs: [...state.reservedClusterIPs].sort(),
        allocatedClusterIPs: [...state.allocatedClusterIPs].sort(),
        allocatedNodePorts: [...state.allocatedNodePorts].sort((left, right) => left - right),
      },
    };
  }

  private async requireLedger(): Promise<KubernetesObject> {
    const ledger = await this.store.get(ALLOCATION_RESOURCE, undefined, ALLOCATION_OBJECT_NAME);
    if (ledger === undefined) throw ledgerOwnerError("does not exist");
    return ledger;
  }

  private async withAllocationLock<T>(operation: () => Promise<T>): Promise<T> {
    const previous = this.allocationTail;
    let release!: () => void;
    this.allocationTail = new Promise<void>((resolve) => { release = resolve; });
    await previous;
    try {
      return await operation();
    } finally {
      release();
    }
  }

  private async waitForAllocationRetry(attempt: number): Promise<void> {
    if (attempt + 1 >= ALLOCATION_ATTEMPTS) return;
    const backoff = Math.min(5 * 2 ** Math.min(attempt, 5), 100);
    await delay(backoff + Math.random() * backoff);
  }

  private requiredResourceVersion(object: KubernetesObject): string {
    const resourceVersion = asString(object.metadata.resourceVersion);
    if (resourceVersion === undefined) throw new ApiError("Conflict", "metadata.resourceVersion is required for a storage transaction");
    return resourceVersion;
  }

  private requireInitialized(): void {
    if (!this.initialized) throw ledgerOwnerError("has not been initialized");
  }

  private isLedgerConflict(error: unknown): boolean {
    return error instanceof ApiError && error.reason === "Conflict" && error.details.kind === ALLOCATION_RESOURCE.kind;
  }

  private isAllocationConflict(error: unknown): boolean {
    return this.isLedgerConflict(error) || error instanceof ApiError && error.details.kind === this.addressResource.kind &&
      (error.reason === "Conflict" || error.reason === "AlreadyExists" || error.reason === "NotFound");
  }
}
