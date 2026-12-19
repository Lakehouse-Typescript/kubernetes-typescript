import { isIP } from "node:net";
import { record } from "../api/json.js";

export interface ResolverAddress {
  address: string;
  family: 4 | 6;
  port?: number;
}

export interface DnsForwardConfig {
  stubDomains: { domain: string; resolvers: ResolverAddress[] }[];
  upstreams?: ResolverAddress[];
}

function parseResolvers(value: unknown, label: string): ResolverAddress[] {
  if (!Array.isArray(value) || value.length === 0) throw new Error(`${label} must be a nonempty array of IP addresses`);
  const result: ResolverAddress[] = [];
  for (const item of value) {
    if (typeof item !== "string") throw new Error(`${label} must contain IP addresses`);
    const address = item.replace(/^\[|\]$/g, "");
    const family = isIP(address);
    if (family !== 4 && family !== 6) throw new Error(`${label} must contain IP addresses`);
    if (!result.some((entry) => entry.address === address)) result.push({ address, family });
  }
  return result;
}

export function parseDnsForwardConfig(data: unknown): DnsForwardConfig {
  const values = record(data) ?? {};
  const parse = (key: string): unknown => {
    const value = values[key];
    if (value === undefined || value === "") return undefined;
    if (typeof value !== "string") throw new Error(`${key} must contain JSON`);
    try { return JSON.parse(value) as unknown; }
    catch { throw new Error(`${key} must contain JSON`); }
  };
  const stubs = parse("stubDomains");
  const upstream = parse("upstreamNameservers");
  const config: DnsForwardConfig = { stubDomains: [] };
  if (stubs !== undefined) {
    const domains = record(stubs);
    if (domains === undefined) throw new Error("stubDomains must contain a JSON object");
    const seen = new Set<string>();
    for (const [name, addresses] of Object.entries(domains)) {
      const domain = name.toLowerCase().replace(/\.$/, "");
      if (domain.length > 253 || !/^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)(?:\.(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?))*$/.test(domain) || seen.has(domain)) {
        throw new Error(`invalid or duplicate stub domain ${name}`);
      }
      seen.add(domain);
      config.stubDomains.push({ domain, resolvers: parseResolvers(addresses, `stubDomains.${name}`) });
    }
    config.stubDomains.sort((left, right) => right.domain.length - left.domain.length);
  }
  if (upstream !== undefined) {
    if (!Array.isArray(upstream)) throw new Error("upstreamNameservers must contain a JSON array");
    if (upstream.length > 3) throw new Error("upstreamNameservers supports up to three addresses");
    if (upstream.length > 0) config.upstreams = parseResolvers(upstream, "upstreamNameservers");
  }
  return config;
}

export function matchingStubDomain(config: DnsForwardConfig, name: string): DnsForwardConfig["stubDomains"][number] | undefined {
  const normalized = name.toLowerCase().replace(/\.$/, "");
  return config.stubDomains.find(({ domain }) => normalized === domain || normalized.endsWith(`.${domain}`));
}

export function dnsConfigMapPath(value: string): string {
  const parts = value.split("/");
  const [namespace, name] = parts;
  const label = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
  const subdomain = /^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)(?:\.(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?))*$/;
  if (parts.length !== 2 || namespace === undefined || !label.test(namespace) || name === undefined || name.length > 253 || !subdomain.test(name)) {
    throw new Error("DNS ConfigMap must use namespace/name");
  }
  return `/api/v1/namespaces/${namespace}/configmaps/${name}`;
}
