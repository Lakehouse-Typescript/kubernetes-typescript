import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import type { StoreChange } from "../storage/object-store.js";
import { isDeepStrictEqual } from "node:util";

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

// Keep whether the Pod is ready and since when. The first Ready condition has the transition time.
function readyConditions(status: Record<string, unknown>): Record<string, unknown>[] {
  const conditions = records(status.conditions).filter((condition) => condition.type === "Ready");
  const ready = conditions.some((condition) => condition.status === "True");
  const lastTransitionTime = stringValue(conditions[0]?.lastTransitionTime);
  if (!ready && lastTransitionTime === undefined) return [];
  return [{ type: "Ready", status: ready ? "True" : "False", ...(lastTransitionTime === undefined ? {} : { lastTransitionTime }) }];
}

function containerPorts(value: unknown, sidecarsOnly: boolean): Record<string, unknown>[] {
  if (!Array.isArray(value)) return [];
  const containers: Record<string, unknown>[] = [];
  for (const item of value) {
    const container = record(item);
    if (container === undefined || (sidecarsOnly && container.restartPolicy !== "Always") || !Array.isArray(container.ports)) continue;
    const ports: Record<string, unknown>[] = [];
    for (const item of container.ports) {
      const port = record(item);
      if (port === undefined) continue;
      ports.push({ name: stringValue(port.name), protocol: stringValue(port.protocol),
        containerPort: typeof port.containerPort === "number" ? port.containerPort : undefined });
    }
    if (ports.length > 0) containers.push({ ports, ...(sidecarsOnly ? { restartPolicy: "Always" } : {}) });
  }
  return containers;
}

// Compare the port fields directly for common Pod shapes. Unusual shapes are
// treated as changed so the controller can compare their projected values.
function sameContainerPortInputs(left: unknown, right: unknown, sidecarsOnly: boolean): boolean {
  if (left === right) return true;
  if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false;
  for (let index = 0; index < left.length; index++) {
    const a = record(left[index]), b = record(right[index]);
    if (a === undefined || b === undefined) return false;
    if (sidecarsOnly) {
      const aSidecar = a.restartPolicy === "Always", bSidecar = b.restartPolicy === "Always";
      if (aSidecar !== bSidecar) return false;
      if (!aSidecar) continue;
    }
    const aPorts = a.ports, bPorts = b.ports;
    if (aPorts === bPorts) continue;
    if (!Array.isArray(aPorts) || !Array.isArray(bPorts) || aPorts.length !== bPorts.length) return false;
    for (let port = 0; port < aPorts.length; port++) {
      const x = record(aPorts[port]), y = record(bPorts[port]);
      if (x === undefined || y === undefined || x.name !== y.name || x.protocol !== y.protocol ||
        !Object.is(x.containerPort, y.containerPort)) return false;
    }
  }
  return true;
}

// Keep the fields used to calculate Endpoints and EndpointSlices in the watch index.
export function projectEndpointPod(pod: KubernetesObject): KubernetesObject {
  const spec = record(pod.spec) ?? {};
  const status = record(pod.status) ?? {};
  const podIPs: Array<{ ip: string }> = [];
  if (Array.isArray(status.podIPs)) {
    for (const item of status.podIPs) {
      const ip = stringValue(record(item)?.ip);
      if (ip !== undefined) podIPs.push({ ip });
    }
  }
  return {
    apiVersion: pod.apiVersion,
    kind: pod.kind,
    metadata: {
      name: pod.metadata.name, namespace: pod.metadata.namespace, uid: pod.metadata.uid,
      labels: pod.metadata.labels === undefined ? undefined : { ...pod.metadata.labels }, deletionTimestamp: pod.metadata.deletionTimestamp,
    },
    spec: {
      nodeName: stringValue(spec.nodeName), hostname: stringValue(spec.hostname), subdomain: stringValue(spec.subdomain),
      containers: containerPorts(spec.containers, false), initContainers: containerPorts(spec.initContainers, true),
    },
    status: {
      phase: stringValue(status.phase), podIP: stringValue(status.podIP), podIPs,
      conditions: readyConditions(status),
    },
  };
}

// Compare the inputs used by projectEndpointPod. Extra differences can trigger a
// projected event, which the controller also compares with its index.
function sameEndpointInputs(left: KubernetesObject, right: KubernetesObject): boolean {
  if (left.apiVersion !== right.apiVersion || left.kind !== right.kind || left.metadata.name !== right.metadata.name ||
    left.metadata.namespace !== right.metadata.namespace || left.metadata.uid !== right.metadata.uid ||
    left.metadata.deletionTimestamp !== right.metadata.deletionTimestamp || !isDeepStrictEqual(left.metadata.labels, right.metadata.labels)) return false;
  const a = record(left.status) ?? {}, b = record(right.status) ?? {};
  if (a.phase !== b.phase || a.podIP !== b.podIP || !isDeepStrictEqual(a.podIPs, b.podIPs) ||
    !isDeepStrictEqual(readyConditions(a), readyConditions(b))) return false;
  if (left.spec === right.spec) return true;
  const x = record(left.spec) ?? {}, y = record(right.spec) ?? {};
  if (x.nodeName !== y.nodeName || x.hostname !== y.hostname || x.subdomain !== y.subdomain) return false;
  return sameContainerPortInputs(x.containers, y.containers, false) && sameContainerPortInputs(x.initContainers, y.initContainers, true);
}

export function projectEndpointPodChange(change: StoreChange, podNodeName?: string): Pick<StoreChange, "object" | "previous"> | undefined {
  const previous = change.previous;
  if (change.type === "MODIFIED" && previous !== undefined && sameEndpointInputs(previous, change.object)) return undefined;
  const includePrevious = previous !== undefined && (change.type === "DELETED" ||
    previous.metadata.name !== change.object.metadata.name || previous.metadata.namespace !== change.object.metadata.namespace ||
    !isDeepStrictEqual(previous.metadata.labels, change.object.metadata.labels) ||
    (podNodeName !== undefined && nodeForPod(previous) !== nodeForPod(change.object)));
  return { object: projectEndpointPod(change.object), ...(includePrevious ? { previous: projectEndpointPod(previous) } : {}) };
}

function nodeForPod(pod: KubernetesObject | undefined): string | undefined {
  return pod === undefined ? undefined : stringValue(record(pod.spec)?.nodeName);
}

// Build the reverse lookup only when a Node change needs it.
export class EndpointPodNodeIndex {
  private nodes: Map<string, Set<string>> | undefined;

  constructor(private readonly pods: () => Iterable<readonly [string, KubernetesObject]>) {}

  forNode(node: string): Iterable<string> {
    if (this.nodes === undefined) {
      this.nodes = new Map();
      for (const [key, pod] of this.pods()) this.update(key, undefined, pod);
    }
    return this.nodes.get(node) ?? [];
  }

  update(key: string, previous: KubernetesObject | undefined, current: KubernetesObject | undefined): void {
    if (this.nodes === undefined) return;
    const before = nodeForPod(previous), after = nodeForPod(current);
    if (before === after) return;
    if (before !== undefined) {
      const keys = this.nodes.get(before);
      keys?.delete(key);
      if (keys?.size === 0) this.nodes.delete(before);
    }
    if (after !== undefined) {
      let keys = this.nodes.get(after);
      if (keys === undefined) { keys = new Set(); this.nodes.set(after, keys); }
      keys.add(key);
    }
  }

  clear(): void { this.nodes = undefined; }
}
