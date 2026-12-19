import { isIP } from "node:net";
import { formatIpNetwork, parseIpNetwork, type IpNetwork } from "./ip-network.js";
import { ipAddressNumber } from "../node/ip-address.js";
import { records } from "./json.js";
import { validateDnsSubdomain } from "./validation-names.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

export const serviceCIDRFinalizer = "networking.k8s.io/service-cidr-finalizer";
export const ipAddressFamilyLabel = "ipaddress.kubernetes.io/ip-family";
export const ipAddressManagedByLabel = "ipaddress.kubernetes.io/managed-by";
export const ipAllocatorName = "ipallocator.k8s.io";

export function serviceCIDRNetworks(object: KubernetesObject): IpNetwork[] {
  const cidrs = object.spec?.cidrs;
  return Array.isArray(cidrs) ? cidrs.flatMap((cidr) => {
    const network = typeof cidr === "string" ? parseIpNetwork(cidr) : undefined;
    return network === undefined ? [] : [network];
  }) : [];
}

export function serviceCIDRReady(object: KubernetesObject): boolean {
  return object.metadata.deletionTimestamp === undefined &&
    (object.metadata.finalizers ?? []).includes(serviceCIDRFinalizer) &&
    records(object.status?.conditions).some((condition) => condition.type === "Ready" && condition.status === "True");
}

export function canonicalIPAddress(address: string): string | undefined {
  if (address.includes("%")) return undefined;
  const parsed = ipAddressNumber(address);
  if (parsed === undefined) return undefined;
  const bits = parsed.family === 4 ? 32 : 128;
  return formatIpNetwork({ family: parsed.family, bits, prefix: bits, network: parsed.value }).split("/")[0];
}

function cause(field: string, message: string, required = false): StatusCause {
  return { field, message, reason: required ? "FieldValueRequired" : "FieldValueInvalid" };
}

export function serviceCIDRCauses(object: KubernetesObject): StatusCause[] {
  const cidrs = object.spec?.cidrs;
  if (!Array.isArray(cidrs) || cidrs.length === 0) return [cause("spec.cidrs", "at least one CIDR is required", true)];
  if (cidrs.length > 2) return [cause("spec.cidrs", "may contain at most two CIDRs")];
  const causes: StatusCause[] = [];
  const families = new Set<number>();
  for (const [index, cidr] of cidrs.entries()) {
    const network = typeof cidr === "string" ? parseIpNetwork(cidr) : undefined;
    if (network === undefined) causes.push(cause("spec.cidrs[" + index + "]", "must be a valid CIDR"));
    else if (families.has(network.family)) causes.push(cause("spec.cidrs", "may contain only one CIDR per IP family"));
    else families.add(network.family);
  }
  return causes;
}

function pathSegment(value: string): boolean {
  return value !== "." && value !== ".." && !/[/%]/.test(value);
}

export function ipAddressCauses(object: KubernetesObject): StatusCause[] {
  const causes: StatusCause[] = [];
  const name = object.metadata.name;
  if (typeof name !== "string" || canonicalIPAddress(name) !== name) {
    causes.push(cause("metadata.name", "must be a canonical IP address"));
  }
  const parent = object.spec?.parentRef;
  if (!isRecord(parent)) return [...causes, cause("spec.parentRef", "is required", true)];
  if (parent.group !== undefined && parent.group !== "" &&
    (typeof parent.group !== "string" || !validateDnsSubdomain(parent.group))) {
    causes.push(cause("spec.parentRef.group", "must be a valid DNS subdomain"));
  }
  for (const field of ["resource", "name"] as const) {
    const value = parent[field];
    if (typeof value !== "string" || value === "") causes.push(cause("spec.parentRef." + field, "is required", true));
    else if (!pathSegment(value)) causes.push(cause("spec.parentRef." + field, "must be a valid path segment"));
  }
  if (parent.namespace !== undefined && parent.namespace !== "" &&
    (typeof parent.namespace !== "string" || !pathSegment(parent.namespace))) {
    causes.push(cause("spec.parentRef.namespace", "must be a valid path segment"));
  }
  return causes;
}

export function serviceIPAddress(ip: string, service: KubernetesObject): KubernetesObject {
  const family = isIP(ip);
  if (family !== 4 && family !== 6) throw new Error("invalid Service IP address");
  return {
    apiVersion: "networking.k8s.io/v1", kind: "IPAddress",
    metadata: { name: ip, labels: { [ipAddressFamilyLabel]: "IPv" + family, [ipAddressManagedByLabel]: ipAllocatorName } },
    spec: { parentRef: { resource: "services", namespace: service.metadata.namespace, name: service.metadata.name } },
  };
}

export function serviceClusterIPValues(service: KubernetesObject): string[] {
  const values = Array.isArray(service.spec?.clusterIPs)
    ? service.spec.clusterIPs.filter((value): value is string => typeof value === "string") : [];
  if (values.length > 0) return values;
  const single = service.spec?.clusterIP;
  return typeof single === "string" && single !== "" ? [single] : [];
}

export function referencesService(address: KubernetesObject, service: KubernetesObject): boolean {
  const parent = address.spec?.parentRef;
  return isRecord(parent) && (parent.group ?? "") === "" && parent.resource === "services" &&
    parent.namespace === service.metadata.namespace && parent.name === service.metadata.name;
}
