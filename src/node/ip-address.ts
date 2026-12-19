import { isIP } from "node:net";

export type IpFamily = 4 | 6;

export function ipFamily(address: string): IpFamily | undefined {
  const version = isIP(address);
  return version === 4 || version === 6 ? version : undefined;
}

export function ipAddressNumber(address: string): { family: IpFamily; value: bigint } | undefined {
  const plainAddress = address.split("%")[0] ?? address;
  const family = ipFamily(plainAddress);
  if (family === undefined) return undefined;
  if (family === 4) {
    const octets = plainAddress.split(".").map(Number);
    let value = 0n;
    for (const octet of octets) value = (value << 8n) | BigInt(octet);
    return { family, value };
  }

  let normalized = plainAddress.toLowerCase();
  const lastColon = normalized.lastIndexOf(":");
  const tail = normalized.slice(lastColon + 1);
  if (tail.includes(".")) {
    const octets = tail.split(".").map(Number);
    const high = ((octets[0] ?? 0) << 8) | (octets[1] ?? 0);
    const low = ((octets[2] ?? 0) << 8) | (octets[3] ?? 0);
    normalized = `${normalized.slice(0, lastColon + 1)}${high.toString(16)}:${low.toString(16)}`;
  }
  const compression = normalized.indexOf("::");
  const left = (compression < 0 ? normalized : normalized.slice(0, compression)).split(":").filter(Boolean);
  const right = compression < 0 ? [] : normalized.slice(compression + 2).split(":").filter(Boolean);
  const zeroCount = compression < 0 ? 0 : 8 - left.length - right.length;
  const groups = compression < 0
    ? left.map((group) => Number.parseInt(group, 16))
    : [...left.map((group) => Number.parseInt(group, 16)), ...Array.from({ length: zeroCount }, () => 0), ...right.map((group) => Number.parseInt(group, 16))];
  let value = 0n;
  for (const group of groups) value = (value << 16n) | BigInt(group);
  return { family, value };
}

export function ipAddressBytes(address: string, family: IpFamily): Buffer | undefined {
  const parsed = ipAddressNumber(address);
  if (parsed === undefined || parsed.family !== family) return undefined;
  const length = family === 4 ? 4 : 16;
  const bytes = Buffer.alloc(length);
  let value = parsed.value;
  for (let index = length - 1; index >= 0; index--) {
    bytes[index] = Number(value & 255n);
    value >>= 8n;
  }
  return bytes;
}

export function ipv4Bytes(address: string): Buffer | undefined {
  return ipFamily(address) === 4 ? ipAddressBytes(address, 4) : undefined;
}

export function ipv6Bytes(address: string): Buffer | undefined {
  return ipAddressBytes(address, 6);
}
