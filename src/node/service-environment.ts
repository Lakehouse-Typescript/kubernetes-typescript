import { isIP } from "node:net";
import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

function variableName(name: string): string {
  return name.replaceAll("-", "_").toUpperCase();
}

export function serviceEnvironment(
  services: readonly KubernetesObject[], namespace: string, enableServiceLinks: boolean,
): Map<string, string> {
  const selected = new Map<string, KubernetesObject>();
  for (const service of services) {
    const name = service.metadata.name;
    const spec = record(service.spec) ?? {};
    const address = spec.clusterIP;
    if (!name || typeof address !== "string" || isIP(address) === 0 || records(spec.ports).length === 0) continue;
    if (service.metadata.namespace === "default" && name === "kubernetes") {
      if (!selected.has(name)) selected.set(name, service);
    } else if (enableServiceLinks && service.metadata.namespace === namespace) {
      selected.set(name, service);
    }
  }
  const result = new Map<string, string>();
  for (const [name, service] of selected) {
    const spec = record(service.spec)!;
    const address = String(spec.clusterIP);
    const prefix = variableName(name);
    const ports = records(spec.ports);
    result.set(prefix + "_SERVICE_HOST", address);
    result.set(prefix + "_SERVICE_PORT", String(ports[0]!.port));
    for (const [index, port] of ports.entries()) {
      if (typeof port.port !== "number" || !Number.isInteger(port.port) || port.port < 1 || port.port > 65535) continue;
      if (typeof port.name === "string" && port.name !== "") {
        result.set(prefix + "_SERVICE_PORT_" + variableName(port.name), String(port.port));
      }
      const protocol = typeof port.protocol === "string" && port.protocol !== "" ? port.protocol.toLowerCase() : "tcp";
      const hostPort = (isIP(address) === 6 ? `[${address}]` : address) + ":" + port.port;
      const url = protocol + "://" + hostPort;
      if (index === 0) result.set(prefix + "_PORT", url);
      const portPrefix = `${prefix}_PORT_${port.port}_${protocol.toUpperCase()}`;
      result.set(portPrefix, url);
      result.set(portPrefix + "_PROTO", protocol);
      result.set(portPrefix + "_PORT", String(port.port));
      result.set(portPrefix + "_ADDR", address);
    }
  }
  return result;
}
