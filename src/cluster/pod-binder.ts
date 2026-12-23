import { ApiError, notFound } from "../api/errors.js";
import type { ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

const topologyLabels = ["topology.kubernetes.io/zone", "topology.kubernetes.io/region"] as const;
/** The Pod can change while it is being bound, for example its status. */
const maximumAttempts = 5;

/** What a Binding says besides the Pod and its Node. */
export interface PodBindingOptions {
  dryRun?: boolean;
  /** The Pod to bind. Another Pod can have taken its name since the decision was made. */
  uid?: string | undefined;
  resourceVersion?: string | undefined;
  /** Copied to the Pod. */
  annotations?: Record<string, string>;
  labels?: Record<string, string>;
}

/** The labels that tell a Pod where its Node is. */
export function nodeTopologyLabels(node: KubernetesObject | undefined): Record<string, string> {
  const labels = node?.metadata.labels ?? {};
  return Object.fromEntries(topologyLabels.flatMap((key) => labels[key] === undefined ? [] : [[key, labels[key]]]));
}

function refusal(podName: string, message: string): ApiError {
  return new ApiError("Conflict", message, { name: podName, kind: "Pod" });
}

export class PodBinder {
  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
  ) {}

  async bind(namespace: string, podName: string, nodeName: string, options: PodBindingOptions = {}): Promise<void> {
    const pods = this.registry.getByPlural("pods");
    const nodes = this.registry.getByPlural("nodes");
    if (pods === undefined || nodes === undefined) throw new Error("Pod and Node APIs are required for binding");
    for (let attempt = 1; ; attempt++) {
      const pod = await this.store.get(pods, namespace, podName);
      if (pod === undefined) throw notFound("Pod", podName, namespace);
      const node = await this.store.get(nodes, undefined, nodeName);
      if (node === undefined) throw notFound("Node", nodeName);
      const bound = this.boundPod(pod, node, nodeName, options);
      if (options.dryRun === true) return;
      try {
        await this.store.update(pods, bound, pod.metadata.resourceVersion, { subresource: "binding" });
        return;
      } catch (error) {
        if (!(error instanceof ApiError && error.reason === "Conflict") || attempt === maximumAttempts) throw error;
      }
    }
  }

  private boundPod(pod: KubernetesObject, node: KubernetesObject, nodeName: string, options: PodBindingOptions): KubernetesObject {
    const { name = "", uid, resourceVersion } = pod.metadata, spec = pod.spec;
    if (options.uid && options.uid !== uid) {
      throw refusal(name, `Precondition failed: UID in precondition: ${options.uid}, UID in object meta: ${uid ?? ""}`);
    }
    if (options.resourceVersion && options.resourceVersion !== resourceVersion) {
      throw refusal(name, `Precondition failed: ResourceVersion in precondition: ${options.resourceVersion}, ` +
        `ResourceVersion in object meta: ${resourceVersion ?? ""}`);
    }
    if (spec === undefined) throw new ApiError("Invalid", "Pod spec is required for binding");
    if (typeof spec.nodeName === "string" && spec.nodeName !== "") {
      throw refusal(name, "Pod " + name + " is already assigned to node " + spec.nodeName);
    }
    if (pod.metadata.deletionTimestamp !== undefined) throw refusal(name, "Pod " + name + " is terminating");
    if (Array.isArray(spec.schedulingGates) && spec.schedulingGates.length > 0) {
      throw refusal(name, "Pod " + name + " has non-empty .spec.schedulingGates");
    }

    const bound = structuredClone(pod), status = bound.status ?? {}, labels = { ...options.labels, ...nodeTopologyLabels(node) };
    delete status.nominatedNodeName;
    const conditions = Array.isArray(status.conditions) ? status.conditions as unknown[] : [];
    const position = conditions.findIndex((condition) => isRecord(condition) && condition.type === "PodScheduled");
    const previous = conditions[position] as Record<string, unknown> | undefined;
    const scheduled = {
      type: "PodScheduled", status: "True",
      lastTransitionTime: previous?.status === "True" ? previous.lastTransitionTime : new Date().toISOString(),
    };
    bound.spec = { ...bound.spec, nodeName };
    bound.status = { ...status, conditions: position < 0 ? [...conditions, scheduled] : conditions.with(position, scheduled) };
    if (Object.keys(labels).length > 0) bound.metadata.labels = { ...bound.metadata.labels, ...labels };
    if (Object.keys(options.annotations ?? {}).length > 0) {
      bound.metadata.annotations = { ...bound.metadata.annotations, ...options.annotations };
    }
    return bound;
  }
}
