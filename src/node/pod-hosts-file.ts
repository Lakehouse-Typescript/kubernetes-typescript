import { isIP } from "node:net";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

export function podIpsFromStatus(status: Record<string, unknown>): string[] {
  return records(status.podIPs).flatMap(({ ip }) => typeof ip === "string" && isIP(ip) !== 0 ? [ip] : []);
}

export function podHostnameAndDomain(pod: KubernetesObject, clusterDomain: string): { hostname: string; domain: string } {
  const spec = record(pod.spec) ?? {};
  const override = typeof spec.hostnameOverride === "string" ? spec.hostnameOverride : undefined;
  const name = override ?? (typeof spec.hostname === "string" && spec.hostname ? spec.hostname : pod.metadata.name ?? "");
  const hostname = name.length > 63 ? name.slice(0, 63).replace(/[-.]+$/, "") : name;
  const subdomain = typeof spec.subdomain === "string" ? spec.subdomain : "";
  const domain = override === undefined && subdomain ? `${subdomain}.${pod.metadata.namespace ?? "default"}.svc.${clusterDomain}` : "";
  return { hostname, domain };
}

export function podKernelHostname(pod: KubernetesObject, clusterDomain: string): string | undefined {
  const spec = record(pod.spec) ?? {};
  if (spec.hostNetwork === true) return undefined;
  const { hostname, domain } = podHostnameAndDomain(pod, clusterDomain);
  const result = spec.setHostnameAsFQDN === true && domain ? `${hostname}.${domain}` : hostname;
  if (Buffer.byteLength(result) > 64) throw new Error("Pod FQDN exceeds the Linux nodename limit of 64 characters");
  return result;
}

export function managedPodHosts(
  pod: KubernetesObject, podIPs: string[], clusterDomain: string, nodeHosts?: string,
): string {
  const spec = record(pod.spec) ?? {};
  let content: string;
  if (spec.hostNetwork === true) {
    if (nodeHosts === undefined) throw new Error("Node hosts file is required for host network Pods");
    content = "# Kubernetes-managed hosts file (host network).\n" + nodeHosts;
  } else {
    const { hostname, domain } = podHostnameAndDomain(pod, clusterDomain);
    content = "# Kubernetes-managed hosts file.\n" +
      "127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\n" +
      "fe00::0\tip6-localnet\nfe00::0\tip6-mcastprefix\nfe00::1\tip6-allnodes\nfe00::2\tip6-allrouters\n";
    for (const ip of podIPs) {
      if (isIP(ip) === 0) continue;
      content += domain ? `${ip}\t${hostname}.${domain}\t${hostname}\n` : `${ip}\t${hostname}\n`;
    }
  }
  const aliases = records(spec.hostAliases);
  if (aliases.length > 0) {
    content += "\n# Entries added by HostAliases.\n";
    for (const alias of aliases) {
      if (typeof alias.ip !== "string" || isIP(alias.ip) === 0 || !Array.isArray(alias.hostnames)) continue;
      const names = alias.hostnames.filter((name): name is string => typeof name === "string" && /^[a-zA-Z0-9_.-]+$/.test(name));
      if (names.length > 0) content += `${alias.ip}\t${names.join("\t")}\n`;
    }
  }
  return content;
}
