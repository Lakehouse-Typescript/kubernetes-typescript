import { isIP } from "node:net";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { ipv4Bytes, ipv6Bytes } from "./ip-address.js";

interface Address {
  family: 4 | 6;
  bytes: Buffer;
}

interface Network {
  address: Address;
  prefix: number;
}

function addressBytes(value: string): Address | undefined {
  const address = value.split("%")[0] ?? value;
  const family = isIP(address);
  const bytes = family === 4 ? ipv4Bytes(address) : family === 6 ? ipv6Bytes(address) : undefined;
  if (bytes === undefined) return undefined;
  if (family === 6 && bytes.subarray(0, 10).every((byte) => byte === 0) && bytes.readUInt16BE(10) === 0xffff) {
    return { family: 4, bytes: bytes.subarray(12) };
  }
  return { family: family as 4 | 6, bytes };
}

function parseNetwork(value: string): Network {
  const parts = value.split("/");
  const source = parts[0] ?? "";
  const prefixText = parts[1] ?? "";
  const family = isIP(source);
  const address = addressBytes(source);
  if (parts.length !== 2 || source.includes("%") || !/^\d+$/.test(prefixText) || address === undefined ||
      (family !== 4 && family !== 6)) throw new Error(`Invalid DNS client CIDR ${JSON.stringify(value)}`);
  let prefix = Number(prefixText);
  const max = family === 4 ? 32 : 128;
  if (!Number.isSafeInteger(prefix) || prefix > max || (family === 6 && address.family === 4 && prefix < 96)) {
    throw new Error(`Invalid DNS client CIDR ${JSON.stringify(value)}`);
  }
  if (family === 6 && address.family === 4) prefix -= 96;
  return { address, prefix };
}

function contains(network: Network, address: Address): boolean {
  if (network.address.family !== address.family) return false;
  const fullBytes = Math.floor(network.prefix / 8);
  if (!network.address.bytes.subarray(0, fullBytes).equals(address.bytes.subarray(0, fullBytes))) return false;
  const remaining = network.prefix % 8;
  if (remaining === 0) return true;
  const mask = (0xff << (8 - remaining)) & 0xff;
  return ((network.address.bytes[fullBytes] ?? 0) & mask) === ((address.bytes[fullBytes] ?? 0) & mask);
}

function addressKey(address: Address): string {
  return `${address.family}/${address.bytes.toString("hex")}`;
}

function podKey(pod: KubernetesObject): string | undefined {
  const { namespace, name } = pod.metadata;
  return typeof namespace === "string" && typeof name === "string" ? `${namespace}/${name}` : undefined;
}

export class DnsClientAccess {
  private readonly networks: Network[];
  private readonly podAddresses = new Map<string, Set<string>>();
  private readonly addressCounts = new Map<string, number>();

  constructor(allowedCidrs: string[] = []) {
    this.networks = allowedCidrs.map(parseNetwork);
  }

  replacePods(pods: Iterable<KubernetesObject>): void {
    this.podAddresses.clear();
    this.addressCounts.clear();
    for (const pod of pods) this.updatePod(pod);
  }

  removePod(key: string): void {
    for (const address of this.podAddresses.get(key) ?? []) {
      const count = this.addressCounts.get(address) ?? 0;
      if (count <= 1) this.addressCounts.delete(address);
      else this.addressCounts.set(address, count - 1);
    }
    this.podAddresses.delete(key);
  }

  updatePod(pod: KubernetesObject): void {
    const key = podKey(pod);
    if (key === undefined) return;
    this.removePod(key);
    if (record(pod.spec)?.hostNetwork === true) return;
    const status = record(pod.status) ?? {};
    const values = [status.podIP, ...records(status.podIPs).map((entry) => entry.ip)];
    const addresses = new Set<string>();
    for (const value of values) {
      const address = typeof value === "string" ? addressBytes(value) : undefined;
      if (address !== undefined) addresses.add(addressKey(address));
    }
    this.podAddresses.set(key, addresses);
    for (const address of addresses) this.addressCounts.set(address, (this.addressCounts.get(address) ?? 0) + 1);
  }

  allows(remoteAddress: string | undefined): boolean {
    const address = remoteAddress === undefined ? undefined : addressBytes(remoteAddress);
    if (address === undefined) return false;
    return this.addressCounts.has(addressKey(address)) || this.networks.some((network) => contains(network, address));
  }
}
