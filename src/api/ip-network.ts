import { isIP } from "node:net";
import { ipAddressNumber, ipv4Bytes, ipv6Bytes } from "../node/ip-address.js";

export interface IpNetwork {
  family: 4 | 6;
  bits: number;
  prefix: number;
  network: bigint;
}

export function parseIpNetwork(value: string): IpNetwork | undefined {
  const [address, prefixText, extra] = value.split("/");
  if (address === undefined || prefixText === undefined || extra !== undefined || !/^\d+$/.test(prefixText) || address.includes("%")) return undefined;
  const family = isIP(address);
  if (family !== 4 && family !== 6) return undefined;
  const bits = family === 4 ? 32 : 128, prefix = Number(prefixText);
  if (!Number.isSafeInteger(prefix) || prefix > bits) return undefined;
  const bytes = family === 4 ? ipv4Bytes(address) : ipv6Bytes(address);
  if (bytes === undefined) return undefined;
  const shift = BigInt(bits - prefix);
  return { family, bits, prefix, network: BigInt("0x" + bytes.toString("hex")) >> shift << shift };
}

export function parseLegacyIpNetwork(value: string): IpNetwork | undefined {
  const [address, prefix, extra] = value.split("/");
  if (address === undefined || prefix === undefined || extra !== undefined || !/^\d+$/.test(prefix)) return undefined;
  let normalized = address;
  const tailStart = address.lastIndexOf(":") + 1;
  const tail = address.slice(tailStart);
  if (tail.includes(".")) {
    const parts = tail.split(".");
    if (parts.length !== 4 || parts.some((part) => !/^\d{1,3}$/.test(part) || Number(part) > 255)) return undefined;
    normalized = address.slice(0, tailStart) + parts.map(Number).join(".");
  }
  const length = Number(prefix);
  if (!Number.isSafeInteger(length)) return undefined;
  const network = parseIpNetwork(normalized + "/" + length);
  const parsed = ipAddressNumber(normalized);
  if (network === undefined || parsed === undefined) return undefined;
  if (parsed.family === 6 && parsed.value >> 32n === 65535n && network.prefix >= 96) {
    return { family: 4, bits: 32, prefix: network.prefix - 96, network: network.network & 0xffffffffn };
  }
  return network;
}

export function strictIpNetworkError(value: string): string | undefined {
  if (parseLegacyIpNetwork(value) === undefined) return "must be a valid CIDR";
  const [address, prefix] = value.split("/");
  const parsed = address === undefined ? undefined : ipAddressNumber(address);
  const network = parseIpNetwork(value);
  if (parsed === undefined || network === undefined || prefix === undefined || String(Number(prefix)) !== prefix) {
    return "must not have leading 0s in IP or prefix length";
  }
  if (parsed.family === 6 && parsed.value >> 32n === 65535n) return "must not have an IPv4-mapped IPv6 address";
  if (parsed.value !== network.network) return "must not have bits set beyond the prefix length";
  return undefined;
}

export function containsNetwork(parent: IpNetwork, child: IpNetwork): boolean {
  if (parent.family !== child.family || child.prefix < parent.prefix) return false;
  const shift = BigInt(parent.bits - parent.prefix);
  return child.network >> shift === parent.network >> shift;
}

export function containsAddress(network: IpNetwork, address: string): boolean {
  const parsed = ipAddressNumber(address);
  if (parsed === undefined || parsed.family !== network.family) return false;
  const shift = BigInt(network.bits - network.prefix);
  return parsed.value >> shift === network.network >> shift;
}

export function formatIpNetwork(network: IpNetwork): string {
  const { family, bits, prefix } = network;
  const value = network.network;
  let address: string;
  if (family === 4) {
    address = [24n, 16n, 8n, 0n].map((shift) => String(value >> shift & 255n)).join(".");
  } else {
    const groups = Array.from({ length: 8 }, (_, index) => (value >> BigInt(112 - index * 16) & 65535n).toString(16));
    let start = -1, length = 1;
    for (let index = 0; index < groups.length;) {
      if (groups[index] !== "0") { index++; continue; }
      let end = index;
      while (groups[end] === "0") end++;
      if (end - index > length) { start = index; length = end - index; }
      index = end;
    }
    address = start < 0 ? groups.join(":") : groups.slice(0, start).join(":") + "::" + groups.slice(start + length).join(":");
  }
  if (value < 0n || value >= 1n << BigInt(bits) || prefix < 0 || prefix > bits) throw new Error("invalid IP network");
  return address + "/" + prefix;
}
