import { canonicalIPAddress } from "../api/service-cidr.js";
import { ipAddressNumber, type IpFamily } from "./ip-address.js";

export interface HostAddress {
  family: IpFamily;
  address: string;
}

// Addresses in API objects end up in commands and rule files that run as root.
// Only text rebuilt from a parsed address may get there. Zones are refused, as
// they hold free text and name a link that only exists on one host.
export function hostAddress(value: unknown): HostAddress | undefined {
  if (typeof value !== "string" || value.includes("%")) return undefined;
  const parsed = ipAddressNumber(value);
  if (parsed === undefined) return undefined;
  const mapped = parsed.family === 6 && parsed.value >> 32n === 65_535n;
  if (parsed.family === 4 || mapped) {
    return { family: 4, address: [24n, 16n, 8n, 0n].map((shift) => String(parsed.value >> shift & 255n)).join(".") };
  }
  const address = canonicalIPAddress(value);
  return address === undefined ? undefined : { family: 6, address };
}

// Every netfilter rule is built from validated parts, so this only fails when
// a new caller forgets that. A line break would let one rule carry another.
export function assertNetfilterRules(chain: string, rules: readonly string[]): void {
  if (!/^[A-Za-z0-9_.+-]{1,28}$/.test(chain)) throw new Error(`invalid netfilter chain ${JSON.stringify(chain)}`);
  for (const rule of rules) {
    if (!/^[\w .,:/[\]-]+$/.test(rule)) throw new Error(`invalid netfilter rule ${JSON.stringify(rule)}`);
  }
}
