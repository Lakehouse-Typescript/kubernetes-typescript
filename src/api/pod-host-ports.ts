import { record } from "./json.js";
import type { KubernetesObject } from "./types.js";

export interface HostPortReservation {
  hostIP: string;
  protocol: string;
  port: number;
}

export function hostPortsForPod(pod: KubernetesObject): HostPortReservation[] {
  const spec = record(pod.spec) ?? {};
  const hostNetwork = spec.hostNetwork === true;
  const result: HostPortReservation[] = [];
  const addContainerPorts = (rawContainer: unknown): void => {
    const ports = record(rawContainer)?.ports;
    if (!Array.isArray(ports)) return;
    for (const rawPort of ports) {
      const port = record(rawPort);
      if (port === undefined) continue;
      const configuredHostPort = typeof port.hostPort === "number" ? port.hostPort : 0;
      const containerPort = typeof port.containerPort === "number" ? port.containerPort : 0;
      const hostPort = configuredHostPort > 0 ? configuredHostPort : hostNetwork ? containerPort : 0;
      if (!Number.isInteger(hostPort) || hostPort < 1 || hostPort > 65_535) continue;
      result.push({
        hostIP: typeof port.hostIP === "string" ? port.hostIP : "",
        protocol: typeof port.protocol === "string" && port.protocol !== "" ? port.protocol : "TCP",
        port: hostPort,
      });
    }
  };
  const initContainers = Array.isArray(spec.initContainers) ? spec.initContainers : [];
  for (const container of initContainers) {
    if (record(container)?.restartPolicy === "Always") addContainerPorts(container);
  }
  const containers = Array.isArray(spec.containers) ? spec.containers : [];
  for (const container of containers) addContainerPorts(container);
  return result;
}

export function hostPortReservationsConflict(
  requested: readonly HostPortReservation[], used: readonly HostPortReservation[],
): boolean {
  const bindAll = "0.0.0.0";
  return requested.some((port) => {
    const hostIP = port.hostIP || bindAll;
    return used.some((reserved) => {
      const reservedHostIP = reserved.hostIP || bindAll;
      return port.port === reserved.port && port.protocol === reserved.protocol &&
        (hostIP === bindAll || reservedHostIP === bindAll || hostIP === reservedHostIP);
    });
  });
}
