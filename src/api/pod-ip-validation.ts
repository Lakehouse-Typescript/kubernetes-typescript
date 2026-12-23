import { isIP } from "node:net";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

function addresses(object: KubernetesObject, field: "podIPs" | "hostIPs"): unknown[] {
  const entries: unknown = object.status?.[field];
  return Array.isArray(entries) ? entries.map((entry) => isRecord(entry) ? entry.ip : undefined) : [];
}

function validAddress(value: unknown): value is string {
  // Node accepts a zone such as "fe80::1%eth0", which is not an address that other nodes can use.
  return typeof value === "string" && isIP(value) !== 0 && !value.includes("%");
}

/** Every node programs firewall rules from these addresses, so a kubelet may only report real ones. */
export function podNetworkStatusCauses(object: KubernetesObject, previous?: KubernetesObject): StatusCause[] {
  if (object.apiVersion !== "v1" || object.kind !== "Pod") return [];
  const causes: StatusCause[] = [];
  const add = (field: string, message: string): void => { causes.push({ reason: "FieldValueInvalid", message, field }); };
  for (const field of ["podIPs", "hostIPs"] as const) {
    const current = addresses(object, field);
    if (current.length === 0) continue;
    const known = new Set(previous === undefined ? [] : addresses(previous, field));
    current.forEach((address, index) => {
      if (!validAddress(address) && !known.has(address)) {
        add(`status.${field}[${index}]`, "must be a valid IP address, (e.g. 10.9.8.7 or 2001:db8::ffff)");
      }
    });
    const families = current.filter(validAddress).map((address) => isIP(address));
    if (new Set(families).size !== families.length || current.length > 2) {
      add(`status.${field}`, "may specify no more than one IP for each IP family");
    }
    if (field === "hostIPs" && (object.status?.hostIP ?? "") !== current[0]) add("status.hostIPs[0].ip", "must be equal to `hostIP`");
  }
  const hostIP: unknown = object.status?.hostIP;
  if (hostIP != null && hostIP !== "" && !validAddress(hostIP) && hostIP !== previous?.status?.hostIP) {
    add("status.hostIP", "must be a valid IP address, (e.g. 10.9.8.7 or 2001:db8::ffff)");
  }
  return causes;
}
