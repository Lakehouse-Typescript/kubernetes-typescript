import { record, records } from "../api/json.js";

type Value = Record<string, unknown>;
interface Address { value: Value; ready: boolean }
interface PortGroup { port?: Value; addresses: Map<string, Address> }
export interface Subset { ports: Value[]; addresses: Address[] }
export interface EndpointSubset { addresses: Value[]; notReadyAddresses: Value[]; ports: Value[] }

export function portKey(port: Value): string {
  return JSON.stringify([port.name ?? "", port.protocol ?? "TCP", port.port ?? null, port.appProtocol ?? null]);
}

export function portsKey(ports: Value[]): string {
  return JSON.stringify(ports.map(portKey).sort());
}

function addressUid(address: Value): string {
  return String(record(address.targetRef)?.uid ?? "");
}

function addressKey(address: Value): string {
  return JSON.stringify([address.ip ?? "", addressUid(address)]);
}

function compareText(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function compareAddresses(a: Value, b: Value): number {
  return compareText(String(a.ip ?? ""), String(b.ip ?? "")) || compareText(addressUid(a), addressUid(b));
}

function endpointPort(port: Value): Value {
  return {
    name: typeof port.name === "string" ? port.name : "",
    protocol: typeof port.protocol === "string" && port.protocol !== "" ? port.protocol : "TCP",
    ...(typeof port.port === "number" ? { port: port.port } : {}),
    ...(typeof port.appProtocol === "string" ? { appProtocol: port.appProtocol } : {}),
  };
}

// Repack ports that offer the same set of addresses, preserving readiness.
export function repackSubsets(raw: unknown): Subset[] {
  const ports = new Map<string, PortGroup>();
  const addresses = new Map<string, Value>();
  for (const subset of records(raw)) {
    const subsetPorts = records(subset.ports).map(endpointPort);
    const entries: Array<Value | undefined> = subsetPorts.length === 0 ? [undefined] : subsetPorts;
    for (const port of entries) {
      const key = port === undefined ? "" : portKey(port);
      const group = ports.get(key) ?? { ...(port === undefined ? {} : { port }), addresses: new Map<string, Address>() };
      ports.set(key, group);
      for (const [field, ready] of [["addresses", true], ["notReadyAddresses", false]] as const) {
        for (const address of records(subset[field])) {
          const id = addressKey(address);
          const value = addresses.get(id) ?? address;
          addresses.set(id, value);
          const previous = group.addresses.get(id);
          if (previous === undefined || previous.ready) group.addresses.set(id, { value, ready });
        }
      }
    }
  }
  const subsets = new Map<string, Subset>();
  for (const group of ports.values()) {
    if (group.addresses.size === 0) continue;
    const ordered = [...group.addresses.entries()].sort(([a], [b]) => compareText(a, b));
    const key = JSON.stringify(ordered.map(([id, address]) => [id, address.ready]));
    const subset = subsets.get(key) ?? { ports: [], addresses: ordered.map(([, address]) => address) };
    if (group.port !== undefined && typeof group.port.port === "number" && group.port.port > 0) subset.ports.push(group.port);
    subsets.set(key, subset);
  }
  return [...subsets.entries()].sort(([a], [b]) => compareText(a, b)).map(([, subset]) => {
    subset.ports.sort((a, b) => compareText(portKey(a), portKey(b)));
    subset.addresses.sort((a, b) => Number(b.ready) - Number(a.ready) || compareAddresses(a.value, b.value));
    return subset;
  });
}

// Drop addresses beyond the capacity, not ready ones first, in proportion to each subset's size.
export function truncateSubsets(subsets: EndpointSubset[], capacity: number): boolean {
  let ready = 0, notReady = 0;
  for (const subset of subsets) {
    ready += subset.addresses.length;
    notReady += subset.notReadyAddresses.length;
  }
  if (ready + notReady <= capacity) return false;
  const truncateReady = ready > capacity;
  const field = truncateReady ? "addresses" : "notReadyAddresses";
  const total = truncateReady ? ready : notReady;
  const available = truncateReady ? capacity : capacity - ready;
  let remaining = available;
  for (const subset of subsets) {
    const share = Math.ceil(subset[field].length / total * available);
    subset[field] = subset[field].slice(0, Math.min(share, remaining));
    remaining -= subset[field].length;
    if (truncateReady) subset.notReadyAddresses = [];
  }
  return true;
}
