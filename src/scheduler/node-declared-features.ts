import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

function list(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

export function requiredNodeFeatures(pod: KubernetesObject): string[] {
  const spec = record(pod.spec) ?? {};
  const containers = [...list(spec.containers), ...list(spec.initContainers)];
  const allContainers = [...containers, ...list(spec.ephemeralContainers)];
  const features: string[] = [];
  if (allContainers.some((container) => list(record(container)?.volumeMounts)
    .some((mount) => list(record(mount)?.bindMountOptions).length > 0))) {
    features.push("VolumeBindMountOptions");
  }
  if (containers.some((container) => list(record(container)?.restartPolicyRules)
    .some((rule) => record(rule)?.action === "RestartAllContainers"))) {
    features.push("RestartAllContainersOnContainerExits");
  }
  if (spec.hostNetwork === true && spec.hostUsers === false) features.push("UserNamespacesHostNetworkSupport");
  return features;
}

export function nodeDeclaresFeatures(node: KubernetesObject, required: readonly string[]): boolean {
  const declared = new Set(list(record(node.status)?.declaredFeatures));
  return required.every((feature) => declared.has(feature));
}
