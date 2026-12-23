import { isDeepStrictEqual } from "node:util";
import { invalid } from "../api/errors.js";
import { sameBuiltinField } from "../api/go-semantic-equality.js";
import type { ResourceDefinition } from "../api/resources.js";
import { defaultClaimTemplates } from "../api/stateful-set-claim-templates.js";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";
import { jobUpdateCauses } from "./job-update-validation.js";
import { validatePersistentVolumeClaimImmutability, validatePersistentVolumeImmutability } from "./pvc-update-validation.js";

function immutableWorkloadSpec(spec: Record<string, unknown>): Record<string, unknown> {
  const copy = structuredClone(spec);
  const normalize = (parent: Record<string, unknown>): void => {
    for (const field of ["podGroupTemplates", "compositePodGroupTemplates"]) {
      const templates = parent[field];
      if (!Array.isArray(templates)) continue;
      for (const template of templates) {
        if (!isRecord(template)) continue;
        const gang = isRecord(template.schedulingPolicy) ? template.schedulingPolicy.gang : undefined;
        if (isRecord(gang)) delete gang[field === "podGroupTemplates" ? "minCount" : "minGroupCount"];
        normalize(template);
      }
      templates.sort((left, right) => String(isRecord(left) ? left.name : "").localeCompare(String(isRecord(right) ? right.name : "")));
    }
  };
  normalize(copy);
  return copy;
}

function tolerationIdentity(value: unknown): unknown {
  if (!isRecord(value)) return value;
  return {
    key: value.key ?? "", operator: value.operator || "Equal",
    value: value.value ?? "", effect: value.effect ?? "",
  };
}

export function validateImmutableResourceFields(
  resource: ResourceDefinition,
  prepared: KubernetesObject,
  currentForRequest: KubernetesObject,
  current: KubernetesObject,
  name: string,
): void {
  const causes: StatusCause[] = [];
  const immutable = (field: string, message = "field is immutable"): void => {
    causes.push({ reason: "FieldValueInvalid", message, field });
  };
  const forbidden = (field: string, message: string): void => {
    causes.push({ reason: "FieldValueForbidden", message, field });
  };
  const nextSpec = prepared.spec ?? {}, currentSpec = currentForRequest.spec ?? {};
  if (resource.group === "" && resource.kind === "PersistentVolumeClaim") {
    validatePersistentVolumeClaimImmutability(resource, prepared, currentForRequest);
  }
  if (resource.group === "" && resource.kind === "PersistentVolume") {
    validatePersistentVolumeImmutability(prepared, currentForRequest);
  }
  if (resource.group === "networking.k8s.io" && resource.kind === "IPAddress") {
    const parent = (object: KubernetesObject): unknown => {
      const ref = object.spec?.parentRef;
      return isRecord(ref) ? [ref.group ?? "", ref.resource, ref.namespace ?? "", ref.name] : ref;
    };
    if (!isDeepStrictEqual(parent(prepared), parent(currentForRequest))) immutable("spec.parentRef");
  }
  if (resource.group === "networking.k8s.io" && resource.kind === "ServiceCIDR") {
    const previous = Array.isArray(currentSpec.cidrs) ? currentSpec.cidrs : [];
    const next = Array.isArray(nextSpec.cidrs) ? nextSpec.cidrs : [];
    // A second CIDR may be added to make a single-stack range dual-stack.
    if (previous.length !== next.length && !(previous.length === 1 && next.length === 2)) immutable("spec.cidrs");
    else previous.forEach((cidr, index) => { if (cidr !== next[index]) immutable(`spec.cidrs[${index}]`); });
  }
  if (resource.group === "" && resource.version === "v1" && resource.kind === "ResourceQuota") {
    const scopes = (object: KubernetesObject): Set<string> => {
      const spec = isRecord(object.spec) ? object.spec : {};
      return new Set(Array.isArray(spec.scopes)
        ? spec.scopes.filter((scope): scope is string => typeof scope === "string")
        : []);
    };
    const previous = scopes(currentForRequest);
    const next = scopes(prepared);
    if (previous.size !== next.size || [...previous].some((scope) => !next.has(scope))) immutable("spec.scopes");
  }
  if (resource.group === "" && resource.version === "v1" && (resource.kind === "Secret" || resource.kind === "ConfigMap")) {
    if (resource.kind === "Secret" && (prepared.type ?? "") !== (currentForRequest.type ?? "")) immutable("type");
    if (currentForRequest.immutable === true) {
      if (prepared.immutable !== true) forbidden("immutable", "field is immutable when `immutable` is set");
      for (const field of resource.kind === "Secret" ? ["data"] : ["data", "binaryData"]) {
        if (!isDeepStrictEqual(currentForRequest[field] ?? {}, prepared[field] ?? {})) {
          forbidden(field, "field is immutable when `immutable` is set");
        }
      }
    }
  }
  if (resource.group === "" && resource.kind === "Node") {
    const { podCIDRs, providerID } = currentSpec;
    if (Array.isArray(podCIDRs) && podCIDRs.length > 0 && !isDeepStrictEqual(podCIDRs, nextSpec.podCIDRs)) {
      forbidden("spec.podCIDRs", "node updates may not change podCIDR except from \"\" to valid");
    }
    if (typeof providerID === "string" && providerID !== "" && nextSpec.providerID !== providerID) {
      immutable("spec.providerID", nextSpec.providerID ? "field cannot be modified once set" : "field cannot be cleared once set");
    }
  }
  if (resource.group === "" && resource.kind === "Pod" &&
    !isDeepStrictEqual(nextSpec.schedulingGroup, currentSpec.schedulingGroup)) {
    forbidden("spec.schedulingGroup", "field is immutable");
  }
  if (resource.group === "" && resource.kind === "Pod") {
    const previous = Array.isArray(currentForRequest.spec?.tolerations) ? currentForRequest.spec.tolerations : [];
    const next = Array.isArray(prepared.spec?.tolerations) ? prepared.spec.tolerations : [];
    if (previous.some((old) => !next.some((item) => isDeepStrictEqual(tolerationIdentity(old), tolerationIdentity(item))))) {
      forbidden("spec.tolerations", "existing tolerations can only change tolerationSeconds");
    }
  }
  if (resource.group === "scheduling.k8s.io" && ["PodGroup", "CompositePodGroup"].includes(resource.kind)) {
    const next = structuredClone(prepared.spec ?? {});
    const previous = structuredClone(currentForRequest.spec ?? {});
    for (const spec of [next, previous]) {
      if (isRecord(spec.schedulingPolicy) && isRecord(spec.schedulingPolicy.gang)) {
        delete spec.schedulingPolicy.gang[resource.kind === "PodGroup" ? "minCount" : "minGroupCount"];
      }
    }
    if (!isDeepStrictEqual(next, previous)) immutable("spec", "only the gang minimum may change");
  }
  if (resource.group === "scheduling.k8s.io" && resource.kind === "Workload" &&
    !isDeepStrictEqual(immutableWorkloadSpec(nextSpec), immutableWorkloadSpec(currentSpec))) {
    immutable("spec", "only gang minimum counts may change");
  }
  if (resource.group === "certificates.k8s.io" && resource.kind === "PodCertificateRequest" &&
      !isDeepStrictEqual(prepared.spec, currentForRequest.spec)) {
    immutable("spec");
  }
  if (resource.group === "certificates.k8s.io" && resource.kind === "ClusterTrustBundle" &&
      !isDeepStrictEqual(nextSpec.signerName ?? "", currentSpec.signerName ?? "")) {
    immutable("spec.signerName");
  }
  if (resource.group === "apps" && resource.version === "v1" && resource.kind !== "ControllerRevision" &&
    !sameBuiltinField("io.k8s.api.apps.v1.StatefulSetSpec", "selector", nextSpec.selector, currentSpec.selector)) {
    immutable("spec.selector");
  }
  if (resource.group === "batch" && resource.version === "v1" && resource.kind === "Job") {
    causes.push(...jobUpdateCauses(prepared, currentForRequest));
  }
  if (resource.group === "apps" && resource.version === "v1" && resource.kind === "StatefulSet") {
    const same = (field: string, next: unknown, previous: unknown): void => {
      if (!sameBuiltinField("io.k8s.api.apps.v1.StatefulSetSpec", field, next, previous)) immutable("spec." + field);
    };
    same("serviceName", nextSpec.serviceName, currentSpec.serviceName);
    same("podManagementPolicy", nextSpec.podManagementPolicy, currentSpec.podManagementPolicy);
    // Objects stored before these defaults existed lack them.
    same("volumeClaimTemplates", defaultClaimTemplates(nextSpec.volumeClaimTemplates), defaultClaimTemplates(currentSpec.volumeClaimTemplates));
  }
  if (
    resource.group === "apps" &&
    resource.version === "v1" &&
    resource.kind === "ControllerRevision" &&
    !isDeepStrictEqual(prepared.data, currentForRequest.data)
  ) {
    immutable("data");
  }
  if (
    resource.group === "rbac.authorization.k8s.io" &&
    (resource.plural === "rolebindings" || resource.plural === "clusterrolebindings") &&
    !isDeepStrictEqual(prepared.roleRef, current.roleRef)
  ) {
    immutable("roleRef");
  }
  if (causes.length > 0) throw invalid(resource.kind, name, causes);
}
