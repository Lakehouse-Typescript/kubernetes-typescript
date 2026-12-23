import { isRecord, type KubernetesObject } from "./types.js";

function portRecords(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.filter(isRecord) : [];
}

export function defaultEndpointPorts(object: KubernetesObject, group: string, kind: string): void {
  if (group === "" && kind === "Endpoints") {
    for (const subset of Array.isArray(object.subsets) ? object.subsets : []) {
      if (isRecord(subset)) for (const port of portRecords(subset.ports)) port.protocol ||= "TCP";
    }
  } else if (group === "discovery.k8s.io" && kind === "EndpointSlice") {
    for (const port of portRecords(object.ports)) {
      port.name ??= "";
      port.protocol ??= "TCP";
    }
  }
}
