import { isDeepStrictEqual } from "node:util";
import { ApiError } from "./errors.js";
import { openApiSemanticEqual, type ResourceDefinition } from "./resources.js";
import type { KubernetesObject } from "./types.js";

type GenerationStrategy = "spec" | "deployment" | "daemonset" | "template" | "webhooks" |
  "endpoint" | "custom" | "create-only" | "csi-driver" | "none";

const specKinds: Record<string, ReadonlySet<string>> = Object.fromEntries(Object.entries({
  "": ["Pod", "ReplicationController"],
  "apps": ["ReplicaSet", "StatefulSet"],
  "batch": ["CronJob", "Job"],
  "apiextensions.k8s.io": ["CustomResourceDefinition"],
  "admissionregistration.k8s.io": ["MutatingAdmissionPolicy", "MutatingAdmissionPolicyBinding",
    "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"],
  "flowcontrol.apiserver.k8s.io": ["FlowSchema", "PriorityLevelConfiguration"],
  "networking.k8s.io": ["Ingress", "IngressClass", "NetworkPolicy"],
  "policy": ["PodDisruptionBudget"],
  "resource.k8s.io": ["DeviceClass", "DeviceTaintRule", "ResourceSlice"],
  "lifecycle.k8s.io": ["Eviction"],
}).map(([group, kinds]) => [group, new Set(kinds)]));

const daemonTemplateGeneration = "deprecated.daemonset.template.generation";

function strategyFor(resource: ResourceDefinition): GenerationStrategy {
  if (resource.customResourceDefinition !== undefined) return "custom";
  const { group, kind } = resource;
  if (group === "apps" && kind === "Deployment") return "deployment";
  if (group === "apps" && kind === "DaemonSet") return "daemonset";
  if (group === "" && kind === "PodTemplate") return "template";
  if (group === "admissionregistration.k8s.io" &&
    ["MutatingWebhookConfiguration", "ValidatingWebhookConfiguration"].includes(kind)) return "webhooks";
  if (group === "discovery.k8s.io" && kind === "EndpointSlice") return "endpoint";
  if (group === "scheduling.k8s.io" && kind === "PriorityClass") return "create-only";
  if (group === "storage.k8s.io" && kind === "CSIDriver") return "csi-driver";
  if (group === "autoscaling" && kind === "HorizontalPodAutoscaler") return resource.hpaGeneration === false ? "none" : "spec";
  return specKinds[group]?.has(kind) ? "spec" : "none";
}

function templateGeneration(object: KubernetesObject): bigint | undefined {
  const value = object.metadata.annotations?.[daemonTemplateGeneration];
  if (value === undefined) return undefined;
  if (typeof value !== "string" || !/^[+-]?\d+$/.test(value)) {
    throw new ApiError("BadRequest", "invalid DaemonSet template generation annotation");
  }
  const parsed = BigInt(value);
  if (parsed < -(1n << 63n) || parsed >= (1n << 63n)) {
    throw new ApiError("BadRequest", "invalid DaemonSet template generation annotation");
  }
  return parsed;
}

function setTemplateGeneration(object: KubernetesObject, generation: bigint): void {
  object.metadata.annotations ??= {};
  object.metadata.annotations[daemonTemplateGeneration] = generation.toString();
}

function withoutMetadata(object: KubernetesObject, omitStatus: boolean): Record<string, unknown> {
  const result: Record<string, unknown> = { ...object };
  delete result.metadata;
  if (omitStatus) delete result.status;
  return result;
}

export function initializeResourceGeneration(resource: ResourceDefinition, object: KubernetesObject): void {
  const strategy = strategyFor(resource);
  if (strategy === "none" || strategy === "csi-driver") return;
  object.metadata.generation = 1;
  if (strategy === "daemonset") {
    const requested = templateGeneration(object);
    setTemplateGeneration(object, requested !== undefined && requested > 0n ? requested : 1n);
  }
}

export function updateResourceGeneration(
  resource: ResourceDefinition,
  object: KubernetesObject,
  previous: KubernetesObject,
  statusOnly = false,
): void {
  const strategy = strategyFor(resource);
  const generation = previous.metadata.generation ?? 0;
  if (Object.hasOwn(previous.metadata, "generation")) object.metadata.generation = previous.metadata.generation;
  else delete object.metadata.generation;

  const deleting = previous.metadata.deletionTimestamp === undefined && object.metadata.deletionTimestamp !== undefined;
  if (deleting && generation > 0) object.metadata.generation = generation + 1;

  if (strategy === "daemonset") {
    templateGeneration(object);
    const oldTemplateGeneration = templateGeneration(previous) ?? 0n;
    const templateChanged = !statusOnly &&
      !openApiSemanticEqual(resource, ["spec", "template"], previous.spec?.template, object.spec?.template);
    setTemplateGeneration(object, templateChanged ? BigInt.asIntN(64, oldTemplateGeneration + 1n) : oldTemplateGeneration);
  }
  if (statusOnly || deleting || strategy === "none" || strategy === "create-only") return;

  let changed: boolean;
  switch (strategy) {
    case "template":
      changed = !openApiSemanticEqual(resource, ["template"], previous.template, object.template);
      break;
    case "webhooks":
      changed = !isDeepStrictEqual(previous.webhooks, object.webhooks);
      break;
    case "endpoint":
      changed = !openApiSemanticEqual(resource, [], withoutMetadata(previous, false), withoutMetadata(object, false)) ||
        !isDeepStrictEqual(previous.metadata.labels ?? {}, object.metadata.labels ?? {});
      break;
    case "custom":
      changed = !isDeepStrictEqual(
        withoutMetadata(previous, resource.subresources?.includes("status") === true),
        withoutMetadata(object, resource.subresources?.includes("status") === true),
      );
      break;
    case "deployment":
      changed = !openApiSemanticEqual(resource, ["spec"], previous.spec, object.spec) ||
        !isDeepStrictEqual(previous.metadata.annotations ?? {}, object.metadata.annotations ?? {});
      break;
    default:
      changed = !openApiSemanticEqual(resource, ["spec"], previous.spec, object.spec);
  }
  if (changed) object.metadata.generation = generation + 1;
}
