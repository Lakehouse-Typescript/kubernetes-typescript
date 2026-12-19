import { parseQuantityRatio, type QuantityRatio } from "../scheduler/quantities.js";
import { isRecord, type KubernetesObject } from "./types.js";

export type PodQosClass = "BestEffort" | "Burstable" | "Guaranteed";

export interface PodQosOptions {
  podLevelResources?: boolean;
  fixPodLevelQosClass?: boolean;
}

const zero: QuantityRatio = { numerator: 0n, denominator: 1n };

function supportedPodLevelResource(name: string): boolean {
  return name === "cpu" || name === "memory" || name.startsWith("hugepages-");
}

function requirementsQos(value: unknown): PodQosClass {
  const resources = isRecord(value) ? value : {};
  const requests = isRecord(resources.requests) ? resources.requests : {};
  const limits = isRecord(resources.limits) ? resources.limits : {};
  let qos: PodQosClass | undefined;
  for (const name of ["cpu", "memory"]) {
    const request = parseQuantityRatio(requests[name]) ?? zero;
    const limit = parseQuantityRatio(limits[name]) ?? zero;
    const equal = request.numerator * limit.denominator === limit.numerator * request.denominator;
    const current = !equal ? "Burstable" : request.numerator === 0n ? "BestEffort" : "Guaranteed";
    if (current === "Burstable" || (qos !== undefined && qos !== current)) return "Burstable";
    qos = current;
  }
  return qos ?? "BestEffort";
}

export function computePodQosClass(pod: KubernetesObject, options: PodQosOptions = {}): PodQosClass {
  const spec = isRecord(pod.spec) ? pod.spec : {};
  const resources = isRecord(spec.resources) ? spec.resources : undefined;
  const hasPodLevelResources = resources !== undefined && [resources.requests, resources.limits].some((values) =>
    isRecord(values) && Object.keys(values).some(supportedPodLevelResource));
  if ((options.podLevelResources ?? true) && resources !== undefined &&
      (!(options.fixPodLevelQosClass ?? true) || hasPodLevelResources)) {
    return requirementsQos(resources);
  }
  const containers = [
    ...(Array.isArray(spec.containers) ? spec.containers : []),
    ...(Array.isArray(spec.initContainers) ? spec.initContainers : []),
  ];
  let qos: PodQosClass | undefined;
  for (const container of containers) {
    const current = requirementsQos(isRecord(container) ? container.resources : undefined);
    if (current === "Burstable" || (qos !== undefined && qos !== current)) return "Burstable";
    qos = current;
  }
  return qos ?? "BestEffort";
}

export function getPodQosClass(pod: KubernetesObject, options: PodQosOptions = {}): PodQosClass {
  const reported = isRecord(pod.status) ? pod.status.qosClass : undefined;
  if (reported === "BestEffort" || reported === "Burstable" || reported === "Guaranteed") return reported;
  return computePodQosClass(pod, options);
}
