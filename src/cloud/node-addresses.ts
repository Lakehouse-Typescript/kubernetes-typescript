import { records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { ipAddressNumber } from "../node/ip-address.js";

export const providedNodeIPAnnotation = "alpha.kubernetes.io/provided-node-ip";

export interface CloudNodeAddress {
  type: string;
  address: string;
}

function ipKey(address: string): { family: 4 | 6; value: bigint } | undefined {
  if (address.includes("%") || address.trim() !== address) return undefined;
  const parsed = ipAddressNumber(address);
  if (parsed?.family === 6 && parsed.value >> 32n === 65535n) {
    return { family: 4, value: parsed.value & 0xffffffffn };
  }
  return parsed;
}

export function cloudNodeAddresses(node: KubernetesObject, supplied: CloudNodeAddress[] | undefined): CloudNodeAddress[] | undefined {
  if (supplied !== undefined && (!Array.isArray(supplied) || supplied.some((entry) =>
    entry === null || typeof entry !== "object" || typeof entry.type !== "string" ||
    typeof entry.address !== "string" || entry.address === ""))) {
    throw new Error("cloud provider returned invalid node addresses");
  }
  const addresses = supplied ?? [];
  const annotation = node.metadata.annotations?.[providedNodeIPAnnotation];
  let selected = [...addresses];
  if (annotation !== undefined) {
    const ips = annotation.split(",").map(ipKey);
    if (ips.length > 2 || ips.some((ip) => ip === undefined) ||
      (ips.length === 2 && (ips[0]?.family === ips[1]?.family || ips.some((ip) => ip?.value === 0n)))) {
      throw new Error("provided node IP must be one address or a dual-stack pair");
    }
    const preferred: CloudNodeAddress[] = [];
    const types = new Set<string>();
    for (const ip of ips) {
      const matches = addresses.filter((address) => {
        const parsed = ipKey(address.address);
        return parsed !== undefined && parsed.family === ip?.family && parsed.value === ip?.value;
      });
      if (matches.length === 0) throw new Error("cloud provider has no node address matching the provided node IP");
      for (const match of matches) { preferred.push(match); types.add(match.type); }
    }
    selected = [...preferred, ...addresses.filter((address) => !types.has(address.type))];
  }
  if (selected.length === 0) return undefined;
  if (!selected.some((address) => address.type === "Hostname")) {
    for (const address of records(node.status?.addresses)) {
      if (address.type === "Hostname" && typeof address.address === "string") {
        selected.push({ type: "Hostname", address: address.address });
      }
    }
  }
  return selected;
}
