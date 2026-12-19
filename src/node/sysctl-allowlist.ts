import { platform, release } from "node:os";
import { normalizeSysctlName, sysctlNamespace } from "../api/pod-sysctl.js";
import { isRecord } from "../api/types.js";

const segment = "[a-z0-9](?:[-_a-z0-9]*[a-z0-9])?";
const pattern = new RegExp(`^(?:${segment}[./])*(?:[a-z0-9][-_a-z0-9]*)?[a-z0-9*]$`);
const safeSysctls: Array<[string, number, number]> = [
  ["kernel.shm_rmid_forced", 0, 0], ["net.ipv4.ip_local_port_range", 0, 0],
  ["net.ipv4.tcp_syncookies", 0, 0], ["net.ipv4.ping_group_range", 0, 0],
  ["net.ipv4.ip_unprivileged_port_start", 0, 0], ["net.ipv4.ip_local_reserved_ports", 3, 16],
  ["net.ipv4.tcp_keepalive_time", 4, 5], ["net.ipv4.tcp_keepalive_intvl", 4, 5],
  ["net.ipv4.tcp_keepalive_probes", 4, 5], ["net.ipv4.tcp_fin_timeout", 4, 6],
  ["net.ipv4.tcp_rmem", 4, 15], ["net.ipv4.tcp_wmem", 4, 15],
  ["net.ipv4.tcp_slow_start_after_idle", 4, 15], ["net.ipv4.tcp_notsent_lowat", 4, 6],
];

export class SysctlAllowlist {
  private readonly exact = new Map<string, ReturnType<typeof sysctlNamespace>>();
  private readonly prefixes = new Map<string, ReturnType<typeof sysctlNamespace>>();

  constructor(unsafe: readonly string[] = [], kernel = release(), operatingSystem = platform()) {
    const version = /^(\d+)\.(\d+)/.exec(kernel);
    const major = Number(version?.[1] ?? -1);
    const minor = Number(version?.[2] ?? -1);
    if (operatingSystem === "linux") {
      for (const [name, requiredMajor, requiredMinor] of safeSysctls) {
        if (requiredMajor === 0 || major > requiredMajor || major === requiredMajor && minor >= requiredMinor) {
          this.exact.set(name, sysctlNamespace(name));
        }
      }
    }
    for (const entry of unsafe) {
      if (typeof entry !== "string" || entry.length > 253 || !pattern.test(entry)) {
        throw new Error(`allowedUnsafeSysctls contains an invalid pattern ${JSON.stringify(entry)}`);
      }
      const normalized = normalizeSysctlName(entry);
      const wildcard = normalized.indexOf("*");
      const namespace = sysctlNamespace(normalized);
      if (namespace === undefined) {
        throw new Error(`allowedUnsafeSysctls contains a sysctl outside a known namespace ${JSON.stringify(entry)}`);
      }
      if (wildcard < 0) this.exact.set(normalized, namespace);
      else this.prefixes.set(normalized.slice(0, wildcard), namespace);
    }
  }

  forbidden(spec: Record<string, unknown>): string | undefined {
    const security = isRecord(spec.securityContext) ? spec.securityContext : {};
    if (!Array.isArray(security.sysctls)) return undefined;
    for (const entry of security.sysctls) {
      if (!isRecord(entry) || typeof entry.name !== "string") continue;
      const name = normalizeSysctlName(entry.name);
      const namespace = this.exact.get(name) ?? [...this.prefixes].find(([prefix]) => name.startsWith(prefix))?.[1];
      const host = namespace === "IPC" && spec.hostIPC === true ? "IPC"
        : namespace === "Net" && spec.hostNetwork === true ? "Net"
          : namespace === "User" && spec.hostUsers !== false ? "User" : undefined;
      if (namespace !== undefined && host !== undefined) return `forbidden sysctl: ${JSON.stringify(name)} not allowed with host ${host} enabled`;
      if (namespace === undefined) return `forbidden sysctl: ${JSON.stringify(name)} not allowlisted`;
    }
    return undefined;
  }
}
