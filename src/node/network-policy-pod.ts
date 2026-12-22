import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function containers(value: unknown): Record<string, unknown>[] | undefined {
  if (!Array.isArray(value)) return undefined;
  const result: Record<string, unknown>[] = [];
  for (const container of records(value)) {
    const ports = records(container.ports).map((port) => ({
      name: stringValue(port.name), protocol: stringValue(port.protocol),
      containerPort: typeof port.containerPort === "number" ? port.containerPort : undefined,
    }));
    if (ports.length > 0) result.push({ name: stringValue(container.name), ports });
  }
  return result.length === 0 ? undefined : result;
}

// Keep the Pod fields used by policy selection, address matching and named ports.
export function projectNetworkPolicyPod(pod: KubernetesObject): KubernetesObject {
  const spec = record(pod.spec) ?? {}, status = record(pod.status) ?? {};
  const podIPs: Array<{ ip: string }> = [];
  for (const entry of records(status.podIPs)) {
    const ip = stringValue(entry.ip);
    if (ip !== undefined) podIPs.push({ ip });
  }
  return {
    apiVersion: pod.apiVersion, kind: pod.kind,
    metadata: { name: pod.metadata.name, namespace: pod.metadata.namespace, uid: pod.metadata.uid,
      resourceVersion: pod.metadata.resourceVersion, labels: pod.metadata.labels },
    spec: { nodeName: stringValue(spec.nodeName), hostNetwork: spec.hostNetwork === true,
      containers: containers(spec.containers), initContainers: containers(spec.initContainers),
      ephemeralContainers: containers(spec.ephemeralContainers) },
    status: { podIP: stringValue(status.podIP), podIPs },
  };
}
