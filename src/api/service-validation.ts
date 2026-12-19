import { isIP } from "node:net";
import { isDeepStrictEqual } from "node:util";
import { formatIpNetwork, parseLegacyIpNetwork, strictIpNetworkError, type IpNetwork } from "./ip-network.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validQualifiedName, validateDnsSubdomain } from "./validation-names.js";

const topologyHints = "service.kubernetes.io/topology-aware-hints";
const topologyMode = "service.kubernetes.io/topology-mode";
const sourceRangesAnnotation = "service.beta.kubernetes.io/load-balancer-source-ranges";

function add(causes: StatusCause[], field: string, message: string, reason = "FieldValueInvalid"): void {
  causes.push({ reason, field, message });
}

function list(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function serviceType(spec: Record<string, unknown>): unknown {
  return spec.type == null || spec.type === "" ? "ClusterIP" : spec.type;
}

export function serviceExternallyAccessible(spec: Record<string, unknown>): boolean {
  const type = serviceType(spec);
  return type === "NodePort" || type === "LoadBalancer" || type === "ClusterIP" && list(spec.externalIPs).length > 0;
}

function needsNodePorts(spec: Record<string, unknown>): boolean {
  return serviceType(spec) === "NodePort" || serviceType(spec) === "LoadBalancer";
}

function needsHealthCheck(spec: Record<string, unknown>): boolean {
  return serviceType(spec) === "LoadBalancer" && spec.externalTrafficPolicy === "Local";
}

function headless(spec: Record<string, unknown>): boolean {
  return spec.clusterIP === "None" || list(spec.clusterIPs)[0] === "None";
}

function portNumber(value: unknown): boolean {
  return typeof value === "number" && Number.isInteger(value) && value >= 1 && value <= 65535;
}

function portName(value: unknown): boolean {
  return typeof value === "string" && value.length <= 15 &&
    /^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(value) && /[a-z]/.test(value);
}

function dnsLabel(value: unknown): boolean {
  return typeof value === "string" && value.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
}

function labelValue(value: unknown): boolean {
  return typeof value === "string" && (value === "" ||
    value.length <= 63 && /^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(value));
}

function address(value: unknown): IpNetwork | undefined {
  if (typeof value !== "string") return undefined;
  return parseLegacyIpNetwork(value + (value.includes(":") ? "/128" : "/32"));
}

function ipError(value: unknown, strict: boolean): string | undefined {
  const parsed = address(value);
  if (parsed === undefined || typeof value !== "string") return "must be a valid IP address";
  if (strict && isIP(value) === 0) return "must not have leading 0s";
  if (strict && value.includes(":") && parsed.family === 4) return "must not be an IPv4-mapped IPv6 address";
  return undefined;
}

function ipWarning(value: unknown, field: string): string | undefined {
  const parsed = address(value);
  if (parsed === undefined || typeof value !== "string") return undefined;
  const canonical = formatIpNetwork(parsed).split("/")[0] ?? "";
  if (value === canonical) return undefined;
  if (isIP(value) === 0 || value.includes(":") && parsed.family === 4) {
    return field + ": non-standard IP address " + JSON.stringify(value) + " is invalid: use " + JSON.stringify(canonical);
  }
  return field + ": IPv6 address " + JSON.stringify(value) + " should be in RFC 5952 canonical format (" + JSON.stringify(canonical) + ")";
}

function cidrWarnings(value: unknown, field: string): string[] {
  if (typeof value !== "string") return [];
  const parsed = parseLegacyIpNetwork(value), raw = value.split("/")[0];
  const host = address(raw);
  if (parsed === undefined || host === undefined || raw === undefined) return [];
  const warnings: string[] = [], canonical = formatIpNetwork(parsed);
  const hostIP = formatIpNetwork(host).split("/")[0] ?? "";
  if (host.network !== parsed.network) {
    warnings.push(field + ": CIDR value " + JSON.stringify(value) + " is ambiguous in this context (should be " +
      JSON.stringify(canonical) + " or " + JSON.stringify(hostIP + "/" + host.bits) + "?)");
  }
  if (isIP(raw) === 0 || raw.includes(":") && host.family === 4 || String(Number(value.split("/")[1])) !== value.split("/")[1]) {
    warnings.push(field + ": non-standard CIDR value " + JSON.stringify(value) + " is invalid: use " + JSON.stringify(canonical));
  } else if (parsed.family === 6 && warnings.length === 0 && value !== canonical) {
    warnings.push(field + ": IPv6 CIDR value " + JSON.stringify(value) + " should be in RFC 5952 canonical format (" + JSON.stringify(canonical) + ")");
  }
  return warnings;
}

function endpointIpError(value: IpNetwork): string | undefined {
  const n = value.network;
  if (n === 0n) return "may not be unspecified";
  if (value.family === 4) {
    if (n >> 24n === 127n) return "may not be in the loopback range";
    if (n >> 16n === 0xa9fen) return "may not be in the link-local range";
    if (n >> 8n === 0xe00000n) return "may not be in the link-local multicast range";
  } else {
    if (n === 1n) return "may not be in the loopback range";
    if (n >> 118n === 0x3fan) return "may not be in the link-local range";
    if (n >> 120n === 0xffn && (n >> 112n & 0xfn) === 2n) return "may not be in the link-local multicast range";
  }
  return undefined;
}

export function defaultService(object: KubernetesObject): void {
  if (object.spec != null && !isRecord(object.spec)) return;
  object.spec ??= {};
  const spec = object.spec;
  if (spec.sessionAffinity == null || spec.sessionAffinity === "") spec.sessionAffinity = "None";
  if (spec.sessionAffinity === "None") delete spec.sessionAffinityConfig;
  if (spec.sessionAffinity === "ClientIP") {
    const config = isRecord(spec.sessionAffinityConfig) ? spec.sessionAffinityConfig : undefined;
    const clientIP = isRecord(config?.clientIP) ? config.clientIP : undefined;
    if (clientIP?.timeoutSeconds == null) spec.sessionAffinityConfig = { clientIP: { timeoutSeconds: 10800 } };
  }
  if (spec.type == null || spec.type === "") spec.type = "ClusterIP";
  for (const entry of list(spec.ports)) {
    if (!isRecord(entry)) continue;
    if (entry.protocol == null || entry.protocol === "") entry.protocol = "TCP";
    if (entry.targetPort == null || entry.targetPort === "" || entry.targetPort === 0) entry.targetPort = entry.port;
  }
  if (serviceExternallyAccessible(spec) && (spec.externalTrafficPolicy == null || spec.externalTrafficPolicy === "")) {
    spec.externalTrafficPolicy = "Cluster";
  }
  if (spec.internalTrafficPolicy == null && ["ClusterIP", "NodePort", "LoadBalancer"].includes(String(spec.type))) {
    spec.internalTrafficPolicy = "Cluster";
  }
  if (spec.type === "LoadBalancer") {
    spec.allocateLoadBalancerNodePorts ??= true;
    const lb = isRecord(object.status?.loadBalancer) ? object.status.loadBalancer : undefined;
    for (const entry of list(lb?.ingress)) {
      if (isRecord(entry) && typeof entry.ip === "string" && entry.ip !== "" && entry.ipMode == null) entry.ipMode = "VIP";
    }
  }
}

export function prepareServiceStatusConditions(object: KubernetesObject): void {
  for (const condition of list(object.status?.conditions)) {
    if (!isRecord(condition)) continue;
    for (const field of ["type", "status", "reason", "message"]) condition[field] ??= "";
    condition.lastTransitionTime ??= null;
  }
}

export function prepareServiceTransition(object: KubernetesObject, previous: KubernetesObject | undefined): void {
  const spec = object.spec, old = previous?.spec;
  if (spec === undefined || old === undefined) return;
  const same = (key: string): boolean => isDeepStrictEqual(spec[key] ?? undefined, old[key] ?? undefined);
  if (serviceType(old) !== "ExternalName" && serviceType(spec) === "ExternalName") {
    if ((spec.clusterIP ?? "") === (old.clusterIP ?? "") && isDeepStrictEqual(list(spec.clusterIPs), list(old.clusterIPs))) {
      delete spec.clusterIP;
      delete spec.clusterIPs;
    }
    for (const key of ["ipFamilies", "ipFamilyPolicy"]) if (same(key)) delete spec[key];
  }
  if (needsNodePorts(old) && !needsNodePorts(spec)) {
    const oldPorts = new Set(list(old.ports).flatMap((entry) => isRecord(entry) && entry.nodePort ? [entry.nodePort] : []));
    const ports = list(spec.ports);
    if (ports.every((entry) => !isRecord(entry) || !entry.nodePort || oldPorts.has(entry.nodePort))) {
      for (const entry of ports) if (isRecord(entry)) delete entry.nodePort;
    }
  }
  if (needsHealthCheck(old) && needsHealthCheck(spec) && (spec.healthCheckNodePort ?? 0) === 0) {
    spec.healthCheckNodePort = old.healthCheckNodePort;
  }
  if (needsHealthCheck(old) && !needsHealthCheck(spec) && same("healthCheckNodePort")) delete spec.healthCheckNodePort;
  if (serviceType(old) === "LoadBalancer" && serviceType(spec) !== "LoadBalancer") {
    for (const key of ["allocateLoadBalancerNodePorts", "loadBalancerClass"]) if (same(key)) delete spec[key];
  }
  if (serviceExternallyAccessible(old) && !serviceExternallyAccessible(spec) && same("externalTrafficPolicy")) {
    delete spec.externalTrafficPolicy;
  }
  if (serviceType(spec) !== "LoadBalancer" && isRecord(object.status)) object.status.loadBalancer = {};
}

export function serviceCauses(object: KubernetesObject, previous?: KubernetesObject, strict = true): StatusCause[] {
  const causes: StatusCause[] = [], spec = object.spec;
  if (spec === undefined) return [{ reason: "FieldValueRequired", field: "spec", message: "is required" }];
  const type = serviceType(spec), ports = list(spec.ports), old = previous?.spec ?? {};
  const annotations = object.metadata.annotations ?? {};
  if (annotations[topologyHints] !== undefined && annotations[topologyMode] !== undefined &&
    annotations[topologyHints] !== annotations[topologyMode]) {
    add(causes, "metadata.annotations[" + topologyMode + "]", "must match " + topologyHints);
  }
  if (!["ClusterIP", "NodePort", "LoadBalancer", "ExternalName"].includes(String(type))) {
    add(causes, "spec.type", "must be ClusterIP, NodePort, LoadBalancer or ExternalName", "FieldValueNotSupported");
  }
  if (ports.length === 0 && !headless(spec) && type !== "ExternalName") add(causes, "spec.ports", "is required", "FieldValueRequired");
  if (headless(spec) && (type === "NodePort" || type === "LoadBalancer")) {
    add(causes, "spec.clusterIPs[0]", "may not be None for " + type + " Services");
  }
  if (type === "ExternalName") {
    if (list(spec.clusterIPs).length > 0 || typeof spec.clusterIP === "string" && spec.clusterIP !== "") {
      add(causes, "spec.clusterIPs", "may not be set for ExternalName Services", "FieldValueForbidden");
    }
    if (list(spec.ipFamilies).length > 0) add(causes, "spec.ipFamilies", "may not be set for ExternalName Services", "FieldValueForbidden");
    if (spec.ipFamilyPolicy != null) add(causes, "spec.ipFamilyPolicy", "may not be set for ExternalName Services", "FieldValueForbidden");
    const name = typeof spec.externalName === "string" ? spec.externalName.replace(/\.$/, "") : "";
    if (name === "") add(causes, "spec.externalName", "is required", "FieldValueRequired");
    else if (!validateDnsSubdomain(name)) add(causes, "spec.externalName", "must be a valid DNS subdomain");
  }
  const names = new Set<string>(), portKeys = new Set<string>(), nodeKeys = new Set<string>();
  for (const [index, entry] of ports.entries()) {
    const field = "spec.ports[" + index + "]";
    if (!isRecord(entry)) { add(causes, field, "must be an object"); continue; }
    if (entry.name == null || entry.name === "") {
      if (ports.length > 1) add(causes, field + ".name", "is required for multiple ports", "FieldValueRequired");
    } else if (!dnsLabel(entry.name)) add(causes, field + ".name", "must be a valid DNS label");
    else if (typeof entry.name === "string") {
      if (names.has(entry.name)) add(causes, field + ".name", "duplicate port name", "FieldValueDuplicate");
      names.add(entry.name);
    }
    if (!portNumber(entry.port)) add(causes, field + ".port", "must be between 1 and 65535");
    if (!["TCP", "UDP", "SCTP"].includes(String(entry.protocol))) {
      add(causes, field + ".protocol", "must be TCP, UDP or SCTP", "FieldValueNotSupported");
    }
    if (!portNumber(entry.targetPort) && !portName(entry.targetPort)) {
      add(causes, field + ".targetPort", "must be a valid port number or name");
    }
    if (entry.appProtocol != null && !validQualifiedName(entry.appProtocol)) {
      add(causes, field + ".appProtocol", "must be a valid qualified name");
    }
    if (entry.nodePort != null && entry.nodePort !== 0 && !portNumber(entry.nodePort)) {
      add(causes, field + ".nodePort", "must be between 1 and 65535");
    }
    if (type === "ClusterIP" && entry.nodePort != null && entry.nodePort !== 0) {
      add(causes, field + ".nodePort", "may not be used with ClusterIP", "FieldValueForbidden");
    }
    const portKey = JSON.stringify([entry.protocol, entry.port]);
    if (portKeys.has(portKey)) add(causes, field, "duplicate protocol and port", "FieldValueDuplicate");
    portKeys.add(portKey);
    if (entry.nodePort != null && entry.nodePort !== 0) {
      const nodeKey = JSON.stringify([entry.protocol, entry.nodePort]);
      if (nodeKeys.has(nodeKey)) add(causes, field + ".nodePort", "duplicate protocol and nodePort", "FieldValueDuplicate");
      nodeKeys.add(nodeKey);
    }
  }
  if (spec.selector != null) {
    if (!isRecord(spec.selector)) add(causes, "spec.selector", "must be an object");
    else for (const [key, value] of Object.entries(spec.selector)) {
      if (!validQualifiedName(key) || !labelValue(value)) add(causes, "spec.selector[" + key + "]", "must be a valid label");
    }
  }
  if (spec.sessionAffinity !== "None" && spec.sessionAffinity !== "ClientIP") {
    add(causes, "spec.sessionAffinity", "must be None or ClientIP", "FieldValueNotSupported");
  }
  if (spec.sessionAffinity === "ClientIP") {
    const config = isRecord(spec.sessionAffinityConfig) ? spec.sessionAffinityConfig : undefined;
    const clientIP = isRecord(config?.clientIP) ? config.clientIP : undefined;
    const timeout = clientIP?.timeoutSeconds;
    if (typeof timeout !== "number" || !Number.isInteger(timeout) || timeout < 1 || timeout > 86400) {
      add(causes, "spec.sessionAffinityConfig.clientIP.timeoutSeconds", "must be between 1 and 86400");
    }
  }
  for (const [index, ip] of list(spec.externalIPs).entries()) {
    const field = "spec.externalIPs[" + index + "]";
    const error = list(old.externalIPs).includes(ip) ? undefined : ipError(ip, strict);
    const parsed = address(ip);
    const endpointError = parsed === undefined ? "must be a valid IP address" : endpointIpError(parsed);
    if (error !== undefined || endpointError !== undefined) add(causes, field, error ?? endpointError ?? "");
  }
  const ranges = list(spec.loadBalancerSourceRanges);
  if (ranges.length > 0) {
    if (type !== "LoadBalancer") add(causes, "spec.loadBalancerSourceRanges", "may only be used with LoadBalancer", "FieldValueForbidden");
    const oldRanges = list(old.loadBalancerSourceRanges).filter((value): value is string => typeof value === "string").map((value) => value.trim());
    for (const [index, range] of ranges.entries()) {
      const value = typeof range === "string" ? range.trim() : "";
      if (oldRanges.includes(value)) continue;
      const error = strict ? strictIpNetworkError(value) : parseLegacyIpNetwork(value) === undefined ? "must be a valid CIDR" : undefined;
      if (error !== undefined) add(causes, "spec.loadBalancerSourceRanges[" + index + "]", error);
    }
  } else if (annotations[sourceRangesAnnotation] !== undefined) {
    const field = "metadata.annotations[" + sourceRangesAnnotation + "]", value = annotations[sourceRangesAnnotation] ?? "";
    if (type !== "LoadBalancer") add(causes, field, "may only be used with LoadBalancer", "FieldValueForbidden");
    if (value !== previous?.metadata.annotations?.[sourceRangesAnnotation] && value.trim() !== "") {
      for (const range of value.split(",")) {
        const cidr = range.trim();
        const error = strict ? strictIpNetworkError(cidr) : parseLegacyIpNetwork(cidr) === undefined ? "must be a valid CIDR" : undefined;
        if (error !== undefined) add(causes, field, error);
      }
    }
  }
  if (type !== "LoadBalancer" && spec.allocateLoadBalancerNodePorts != null) {
    add(causes, "spec.allocateLoadBalancerNodePorts", "may only be used with LoadBalancer", "FieldValueForbidden");
  }
  if (type !== "LoadBalancer" && spec.loadBalancerClass != null) {
    add(causes, "spec.loadBalancerClass", "may only be used with LoadBalancer", "FieldValueForbidden");
  } else if (spec.loadBalancerClass != null && !validQualifiedName(spec.loadBalancerClass)) {
    add(causes, "spec.loadBalancerClass", "must be a valid qualified name");
  }
  if (type === "LoadBalancer" && serviceType(old) === "LoadBalancer" &&
    !isDeepStrictEqual(spec.loadBalancerClass ?? undefined, old.loadBalancerClass ?? undefined)) {
    add(causes, "spec.loadBalancerClass", "may not change once set");
  }
  if (serviceExternallyAccessible(spec)) {
    if (!["Cluster", "Local"].includes(String(spec.externalTrafficPolicy))) {
      add(causes, "spec.externalTrafficPolicy", "must be Cluster or Local", "FieldValueNotSupported");
    }
  } else if (spec.externalTrafficPolicy != null && spec.externalTrafficPolicy !== "") {
    add(causes, "spec.externalTrafficPolicy", "may only be set for externally accessible Services");
  }
  const healthPort = spec.healthCheckNodePort ?? 0;
  if (healthPort !== 0 && (!needsHealthCheck(spec) || !portNumber(healthPort))) {
    add(causes, "spec.healthCheckNodePort", "must be a valid port for a LoadBalancer with Local external traffic policy");
  }
  if (needsHealthCheck(old) && needsHealthCheck(spec) && healthPort !== (old.healthCheckNodePort ?? 0)) {
    add(causes, "spec.healthCheckNodePort", "field is immutable", "FieldValueForbidden");
  }
  if (spec.internalTrafficPolicy != null && !["Cluster", "Local"].includes(String(spec.internalTrafficPolicy))) {
    add(causes, "spec.internalTrafficPolicy", "must be Cluster or Local", "FieldValueNotSupported");
  }
  if (spec.trafficDistribution != null && !["PreferClose", "PreferSameZone", "PreferSameNode"].includes(String(spec.trafficDistribution))) {
    add(causes, "spec.trafficDistribution", "must be PreferClose, PreferSameZone or PreferSameNode", "FieldValueNotSupported");
  }
  return causes;
}

export function serviceStatusCauses(object: KubernetesObject, previous?: KubernetesObject, strict = true): StatusCause[] {
  const causes: StatusCause[] = [];
  const lb = isRecord(object.status?.loadBalancer) ? object.status.loadBalancer : {};
  const ingress = list(lb.ingress);
  const oldLB = isRecord(previous?.status?.loadBalancer) ? previous.status.loadBalancer : {};
  const oldIPs = list(oldLB.ingress).flatMap((entry) => isRecord(entry) ? [entry.ip] : []);
  if (serviceType(object.spec ?? {}) !== "LoadBalancer" && ingress.length > 0) {
    add(causes, "status.loadBalancer.ingress", "may only be used with LoadBalancer", "FieldValueForbidden");
    return causes;
  }
  for (const [index, entry] of ingress.entries()) {
    const field = "status.loadBalancer.ingress[" + index + "]";
    if (!isRecord(entry)) { add(causes, field, "must be an object"); continue; }
    const hasIP = typeof entry.ip === "string" && entry.ip !== "";
    if (hasIP && !oldIPs.includes(entry.ip)) {
      const error = ipError(entry.ip, strict);
      if (error !== undefined) add(causes, field + ".ip", error);
    }
    if (hasIP && entry.ipMode == null) add(causes, field + ".ipMode", "is required when ip is set", "FieldValueRequired");
    else if (!hasIP && entry.ipMode != null) add(causes, field + ".ipMode", "may not be set without ip", "FieldValueForbidden");
    else if (entry.ipMode != null && !["VIP", "Proxy"].includes(String(entry.ipMode))) {
      add(causes, field + ".ipMode", "must be VIP or Proxy", "FieldValueNotSupported");
    }
    if (typeof entry.hostname === "string" && entry.hostname !== "" &&
      (!validateDnsSubdomain(entry.hostname) || address(entry.hostname) !== undefined)) {
      add(causes, field + ".hostname", "must be a DNS subdomain and not an IP address");
    }
  }
  return causes;
}

export function serviceWarnings(object: KubernetesObject): string[] {
  const spec = object.spec ?? {}, warnings: string[] = [];
  if (object.metadata.annotations?.[topologyHints] !== undefined) {
    warnings.push("annotation " + topologyHints + " is deprecated, please use " + topologyMode + " instead");
  }
  if (headless(spec) && serviceType(spec) === "ClusterIP") {
    if (spec.loadBalancerIP) warnings.push("spec.loadBalancerIP is ignored for headless services");
    if (list(spec.externalIPs).length) warnings.push("spec.externalIPs is ignored for headless services");
    if (spec.sessionAffinity !== "None") warnings.push("spec.SessionAffinity is ignored for headless services");
  }
  for (const key of ["clusterIPs", "externalIPs"] as const) {
    for (const [index, value] of list(spec[key]).entries()) {
      const warning = ipWarning(value, "spec." + key + "[" + index + "]");
      if (warning !== undefined) warnings.push(warning);
    }
  }
  const loadBalancerIP = ipWarning(spec.loadBalancerIP, "spec.loadBalancerIP");
  if (loadBalancerIP !== undefined) warnings.push(loadBalancerIP);
  for (const [index, range] of list(spec.loadBalancerSourceRanges).entries()) {
    warnings.push(...cidrWarnings(typeof range === "string" ? range.trim() : range, "spec.loadBalancerSourceRanges[" + index + "]"));
  }
  if (list(spec.externalIPs).length && !headless(spec) && serviceType(spec) !== "ExternalName") {
    warnings.push("spec.externalIPs is deprecated and may no longer be implemented in some clusters");
  }
  if (serviceType(spec) === "ExternalName" && list(spec.externalIPs).length) warnings.push('spec.externalIPs is ignored when spec.type is "ExternalName"');
  if (serviceType(spec) !== "ExternalName" && spec.externalName) warnings.push('spec.externalName is ignored when spec.type is not "ExternalName"');
  if (spec.trafficDistribution === "PreferClose") warnings.push('spec.trafficDistribution: "PreferClose" is deprecated; use "PreferSameZone"');
  return warnings;
}

export function serviceStatusWarnings(object: KubernetesObject): string[] {
  const lb = isRecord(object.status?.loadBalancer) ? object.status.loadBalancer : {};
  return list(lb.ingress).flatMap((entry, index) => {
    const warning = isRecord(entry) ? ipWarning(entry.ip, "status.loadBalancer.ingress[" + index + "]") : undefined;
    return warning === undefined ? [] : [warning];
  });
}
