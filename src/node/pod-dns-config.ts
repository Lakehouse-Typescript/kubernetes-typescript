import { record, records } from "../api/json.js";
import { isIP } from "node:net";

export interface PodDnsSettings {
  servers: string[];
  searches: string[];
  options: string[];
}

export interface PodDnsWarning {
  reason: "MissingClusterDNS" | "DNSConfigForming";
  message: string;
}

export function clusterDnsAddresses(value: unknown, field = "clusterDNS"): string[] | undefined {
  if (value === undefined || value === null) return undefined;
  if (!Array.isArray(value) || value.some((address) => typeof address !== "string" || isIP(address) === 0)) {
    throw new Error(`${field} must be an array of IP addresses`);
  }
  return value as string[];
}

function unique(values: string[]): string[] {
  return [...new Set(values)];
}

function mergeOptions(values: string[]): string[] {
  const options = new Map<string, string>();
  for (const value of values) options.set(value.split(":", 1)[0] ?? value, value);
  return [...options.values()];
}

export function parseNodeResolverConfig(contents: string): PodDnsSettings {
  if (Buffer.byteLength(contents) > 10 * 1024 * 1024) throw new Error("node resolver configuration exceeds 10 MiB");
  const result: PodDnsSettings = { servers: [], searches: [], options: [] };
  for (const rawLine of contents.split(/\r?\n/)) {
    const line = rawLine.split("#", 1)[0]?.trim() ?? "";
    if (!line) continue;
    const [directive, ...values] = line.split(/\s+/);
    if (directive === "nameserver") {
      if (values[0] === undefined) throw new Error("node resolver configuration contains an empty nameserver");
      result.servers.push(values[0]);
    }
    else if (directive === "search") result.searches = values.filter((value) => value !== ".").map((value) => value.replace(/\.$/, ""));
    else if (directive === "options") result.options = mergeOptions([...result.options, ...values]);
  }
  return result;
}

export function formPodDnsConfig(
  spec: Record<string, unknown>, namespace: string, clusterDomain: string,
  clusterDns: string[], host: PodDnsSettings, disabledResolverNodeIps?: readonly string[],
): { config: PodDnsSettings; warnings: PodDnsWarning[] } {
  const warnings: PodDnsWarning[] = [];
  const policy = typeof spec.dnsPolicy === "string" ? spec.dnsPolicy : "ClusterFirst";
  const clusterFirst = policy === "ClusterFirstWithHostNet" ||
    (policy !== "None" && policy !== "Default" && !(policy === "ClusterFirst" && spec.hostNetwork === true));
  let base: PodDnsSettings = { servers: [...host.servers], searches: [...host.searches], options: [...host.options] };
  if (policy === "None") base = { servers: [], searches: [], options: [] };
  else if (clusterFirst && clusterDns.length > 0) {
    const searches = clusterDomain ? [namespace + ".svc." + clusterDomain, "svc." + clusterDomain, clusterDomain] : [];
    base = { servers: [...clusterDns], searches: [...searches, ...host.searches], options: ["ndots:5"] };
  } else {
    if (clusterFirst) {
      warnings.push({ reason: "MissingClusterDNS", message: "Cluster DNS is not configured. Using the node resolver for this Pod." });
    }
    if (disabledResolverNodeIps !== undefined) {
      const servers = disabledResolverNodeIps.map((address) => isIP(address) === 6 ? "::1" : "127.0.0.1");
      base = { servers: servers.length === 0 ? ["127.0.0.1"] : servers, searches: ["."], options: [] };
    }
  }
  const explicit = record(spec.dnsConfig) ?? {};
  const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : [];
  const options = records(explicit.options).flatMap((option) => {
    if (typeof option.name !== "string" || option.name === "") return [];
    return [typeof option.value === "string" && option.value !== "" ? option.name + ":" + option.value : option.name];
  });
  const config: PodDnsSettings = {
    servers: unique([...base.servers, ...strings(explicit.nameservers)]),
    searches: unique([...base.searches, ...strings(explicit.searches)]),
    options: mergeOptions([...base.options, ...options]),
  };
  let limited = false;
  if (config.servers.length > 3) { config.servers = config.servers.slice(0, 3); limited = true; }
  if (config.searches.length > 32) { config.searches = config.searches.slice(0, 32); limited = true; }
  const validSearches = config.searches.filter((search) => Buffer.byteLength(search) <= 253);
  if (validSearches.length !== config.searches.length) limited = true;
  config.searches = validSearches;
  while (Buffer.byteLength(config.searches.join(" ")) > 2048) { config.searches.pop(); limited = true; }
  if (limited) warnings.push({ reason: "DNSConfigForming",
    message: "DNS configuration limits were reached. Applied nameservers: " + config.servers.join(" ") +
      "; searches: " + config.searches.join(" ") });
  return { config, warnings };
}
