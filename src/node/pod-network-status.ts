import { isIP } from "node:net";
import { canonicalIPAddress } from "../api/service-cidr.js";
import { ipAddressNumber } from "./ip-address.js";
import { records } from "../api/json.js";

function canonicalAddress(value: unknown): string | undefined {
  if (typeof value !== "string" || value.includes("%")) return undefined;
  const address = ipAddressNumber(value);
  if (address === undefined) return undefined;
  if (address.family === 6 && address.value >> 32n === 65535n) {
    return [24n, 16n, 8n, 0n].map((shift) => String(address.value >> shift & 255n)).join(".");
  }
  return canonicalIPAddress(value);
}

export function orderedNodeIps(addresses: readonly string[]): string[] {
  const result: string[] = [];
  for (const address of addresses) {
    const canonical = canonicalAddress(address);
    if (canonical !== undefined && !result.some((entry) => isIP(entry) === isIP(canonical))) result.push(canonical);
    if (result.length === 2) break;
  }
  return result;
}

export function nodeStatusHostIps(addresses: unknown): string[] {
  const entries = records(addresses);
  return orderedNodeIps(["InternalIP", "ExternalIP"].flatMap((type) => entries.flatMap((entry) =>
    entry.type === type && typeof entry.address === "string" ? [entry.address] : [])));
}

export function orderedPodIps(addresses: readonly string[], nodeIp: string): string[] {
  const normalized = addresses.flatMap((address) => {
    const canonical = canonicalAddress(address);
    return canonical === undefined ? [] : [canonical];
  });
  const preferred = isIP(nodeIp) === 6 ? 6 : 4;
  return [normalized.find((address) => isIP(address) === preferred),
    normalized.find((address) => isIP(address) !== preferred)]
    .filter((address): address is string => address !== undefined);
}

export function hostNetworkPodIps(status: Record<string, unknown>, nodeIps: readonly string[]): string[] {
  const primary = canonicalAddress(status.podIP) ?? canonicalAddress(records(status.podIPs)[0]?.ip);
  if (primary === undefined) return [...nodeIps];
  const previous = orderedPodIps(records(status.podIPs).flatMap((entry) => typeof entry.ip === "string" ? [entry.ip] : []), primary);
  const result = [primary, ...previous.filter((address) => isIP(address) !== isIP(primary))];
  const secondary = nodeIps[1];
  if (result.length === 1 && secondary !== undefined && isIP(secondary) !== isIP(primary)) result.push(secondary);
  return result.slice(0, 2);
}
