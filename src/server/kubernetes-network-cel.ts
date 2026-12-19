import { isIP } from "node:net";
import type { Environment } from "@marcbachmann/cel-js";
import { ipv4Bytes, ipv6Bytes } from "../node/ip-address.js";

export class KubernetesIP {
  private constructor(readonly bytes: Buffer) {}

  static parse(input: string): KubernetesIP | undefined {
    if (input.includes("%")) return undefined;
    const family = isIP(input);
    const bytes = family === 4 ? ipv4Bytes(input) : family === 6 ? ipv6Bytes(input) : undefined;
    if (bytes === undefined || (bytes.length === 16 && bytes.subarray(0, 10).every((v) => v === 0) &&
      bytes[10] === 255 && bytes[11] === 255)) return undefined;
    return new KubernetesIP(bytes);
  }

  static fromBytes(bytes: Buffer): KubernetesIP { return new KubernetesIP(bytes); }

  toString(): string {
    if (this.bytes.length === 4) return [...this.bytes].join(".");
    const groups = Array.from({ length: 8 }, (_, index) => this.bytes.readUInt16BE(index * 2).toString(16));
    let bestStart = -1;
    let bestLength = 1;
    for (let index = 0; index < groups.length;) {
      if (groups[index] !== "0") { index++; continue; }
      const start = index;
      while (groups[index] === "0") index++;
      if (index - start > bestLength) { bestStart = start; bestLength = index - start; }
    }
    if (bestStart < 0) return groups.join(":");
    return groups.slice(0, bestStart).join(":") + "::" + groups.slice(bestStart + bestLength).join(":");
  }

  masked(prefix: number): KubernetesIP {
    const bytes = Buffer.from(this.bytes);
    for (let index = 0; index < bytes.length; index++) {
      const bits = Math.max(0, Math.min(8, prefix - index * 8));
      bytes[index] = (bytes[index] ?? 0) & (bits === 0 ? 0 : (255 << (8 - bits)) & 255);
    }
    return KubernetesIP.fromBytes(bytes);
  }

  isUnspecified(): boolean { return this.bytes.every((v) => v === 0); }
  isLoopback(): boolean {
    return this.bytes.length === 4 ? this.bytes[0] === 127 :
      this.bytes.subarray(0, 15).every((v) => v === 0) && this.bytes[15] === 1;
  }
  isLinkLocalMulticast(): boolean {
    return this.bytes.length === 4 ? this.bytes[0] === 224 && this.bytes[1] === 0 && this.bytes[2] === 0 :
      this.bytes[0] === 255 && ((this.bytes[1] ?? 0) & 15) === 2;
  }
  isLinkLocalUnicast(): boolean {
    return this.bytes.length === 4 ? this.bytes[0] === 169 && this.bytes[1] === 254 :
      this.bytes[0] === 254 && ((this.bytes[1] ?? 0) & 192) === 128;
  }
  isGlobalUnicast(): boolean {
    const first = this.bytes[0] ?? 0;
    const multicast = this.bytes.length === 4 ? first >= 224 && first <= 239 : first === 255;
    const broadcast = this.bytes.length === 4 && this.bytes.every((v) => v === 255);
    return !this.isUnspecified() && !this.isLoopback() && !this.isLinkLocalUnicast() && !multicast && !broadcast;
  }
}

export class KubernetesCIDR {
  private constructor(readonly address: KubernetesIP, readonly prefix: number) {}

  static parse(input: string): KubernetesCIDR | undefined {
    const parts = input.split("/");
    if (parts.length !== 2 || !/^(0|[1-9][0-9]*)$/.test(parts[1] ?? "")) return undefined;
    const address = KubernetesIP.parse(parts[0] ?? "");
    const prefix = Number(parts[1]);
    if (address === undefined || !Number.isSafeInteger(prefix) || prefix > address.bytes.length * 8) return undefined;
    return new KubernetesCIDR(address, prefix);
  }

  toString(): string { return this.address.toString() + "/" + this.prefix; }
  masked(): KubernetesCIDR { return new KubernetesCIDR(this.address.masked(this.prefix), this.prefix); }
  contains(address: KubernetesIP): boolean {
    return this.address.bytes.length === address.bytes.length &&
      this.address.masked(this.prefix).bytes.equals(address.masked(this.prefix).bytes);
  }
  containsCIDR(other: KubernetesCIDR): boolean { return this.prefix <= other.prefix && this.contains(other.address); }
}

class IPNamespace {}

export function registerKubernetesNetworkCel(environment: Environment): void {
  const parseIP = (value: string): KubernetesIP => {
    const address = KubernetesIP.parse(value);
    if (address === undefined) throw new Error("invalid IP address");
    return address;
  };
  const parseCIDR = (value: string): KubernetesCIDR => {
    const cidr = KubernetesCIDR.parse(value);
    if (cidr === undefined) throw new Error("invalid CIDR");
    return cidr;
  };
  environment.registerType("KubernetesIP", { ctor: KubernetesIP, fields: {} })
    .registerType("KubernetesCIDR", { ctor: KubernetesCIDR, fields: {} })
    .registerType("KubernetesIPNamespace", { ctor: IPNamespace, fields: {} })
    .registerConstant("ip", "KubernetesIPNamespace", new IPNamespace())
    .registerFunction("ip(string): KubernetesIP", parseIP)
    .registerFunction("isIP(string): bool", (value) => KubernetesIP.parse(value) !== undefined)
    .registerFunction("KubernetesIPNamespace.isCanonical(string): bool", (_namespace, value) => parseIP(value).toString() === value)
    .registerFunction("KubernetesIP.family(): int", (value) => value.bytes.length === 4 ? 4n : 6n)
    .registerFunction("KubernetesIP.isUnspecified(): bool", (value) => value.isUnspecified())
    .registerFunction("KubernetesIP.isLoopback(): bool", (value) => value.isLoopback())
    .registerFunction("KubernetesIP.isLinkLocalMulticast(): bool", (value) => value.isLinkLocalMulticast())
    .registerFunction("KubernetesIP.isLinkLocalUnicast(): bool", (value) => value.isLinkLocalUnicast())
    .registerFunction("KubernetesIP.isGlobalUnicast(): bool", (value) => value.isGlobalUnicast())
    .registerFunction("cidr(string): KubernetesCIDR", parseCIDR)
    .registerFunction("isCIDR(string): bool", (value) => KubernetesCIDR.parse(value) !== undefined)
    .registerFunction("KubernetesCIDR.containsIP(string): bool", (value, address) => value.contains(parseIP(address)))
    .registerFunction("KubernetesCIDR.containsIP(KubernetesIP): bool", (value, address) => value.contains(address))
    .registerFunction("KubernetesCIDR.containsCIDR(string): bool", (value, cidr) => value.containsCIDR(parseCIDR(cidr)))
    .registerFunction("KubernetesCIDR.containsCIDR(KubernetesCIDR): bool", (value, cidr) => value.containsCIDR(cidr))
    .registerFunction("KubernetesCIDR.ip(): KubernetesIP", (value) => value.address)
    .registerFunction("KubernetesCIDR.masked(): KubernetesCIDR", (value) => value.masked())
    .registerFunction("KubernetesCIDR.prefixLength(): int", (value) => BigInt(value.prefix))
    .registerFunction("string(KubernetesIP): string", (value) => value.toString())
    .registerFunction("string(KubernetesCIDR): string", (value) => value.toString())
    .registerOperator("KubernetesIP == KubernetesIP: bool", (a, b) => a.bytes.equals(b.bytes))
    .registerOperator("KubernetesCIDR == KubernetesCIDR: bool", (a, b) => a.toString() === b.toString());
}
