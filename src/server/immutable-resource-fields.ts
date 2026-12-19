import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";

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
  if (resource.group === "networking.k8s.io" && resource.kind === "IPAddress") {
    const parent = (object: KubernetesObject): unknown => {
      const ref = object.spec?.parentRef;
      return isRecord(ref) ? [ref.group ?? "", ref.resource, ref.namespace ?? "", ref.name] : ref;
    };
    if (!isDeepStrictEqual(parent(prepared), parent(currentForRequest))) {
      throw new ApiError("Invalid", "spec.parentRef is immutable", {
        name, kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "spec.parentRef" }],
      });
    }
  }
  if (resource.group === "networking.k8s.io" && resource.kind === "ServiceCIDR") {
    const previous = currentForRequest.spec?.cidrs;
    const next = prepared.spec?.cidrs;
    const unchanged = isDeepStrictEqual(previous, next);
    const addedFamily = Array.isArray(previous) && previous.length === 1 &&
      Array.isArray(next) && next.length === 2 && next[0] === previous[0];
    if (!unchanged && !addedFamily) {
      throw new ApiError("Invalid", "existing spec.cidrs are immutable", {
        name, kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "existing CIDRs are immutable", field: "spec.cidrs" }],
      });
    }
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
    if (previous.size !== next.size || [...previous].some((scope) => !next.has(scope))) {
      throw new ApiError("Invalid", "spec.scopes is immutable", {
        name,
        kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "spec.scopes" }],
      });
    }
  }
  if (resource.group === "" && resource.version === "v1" && (resource.kind === "Secret" || resource.kind === "ConfigMap")) {
    const fields = resource.kind === "Secret" ? ["type"] : [];
    if (currentForRequest.immutable === true) fields.push("immutable", "data", ...(resource.kind === "ConfigMap" ? ["binaryData"] : []));
    for (const field of fields) {
      const previous = currentForRequest[field], next = prepared[field];
      const emptyMap = (value: unknown): unknown =>
        value == null && (field === "data" || field === "binaryData") ? {} : value;
      if (isDeepStrictEqual(emptyMap(previous), emptyMap(next))) continue;
      throw new ApiError("Invalid", field + " is immutable", {
        name, kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field }],
      });
    }
  }
  if (resource.group === "" && resource.kind === "Node") {
    const previous = currentForRequest.spec ?? {}, next = prepared.spec ?? {};
    for (const field of ["podCIDRs", "providerID"] as const) {
      const oldValue = previous[field];
      const set = typeof oldValue === "string" ? oldValue !== "" : Array.isArray(oldValue) && oldValue.length > 0;
      if (set && !isDeepStrictEqual(oldValue, next[field])) {
        throw new ApiError("Invalid", "spec." + field + " cannot change once set", {
          name, kind: resource.kind,
          causes: [{ reason: "FieldValueForbidden", message: "field is immutable once set", field: "spec." + field }],
        });
      }
    }
  }
  if (resource.group === "" && resource.kind === "Pod" &&
    !isDeepStrictEqual(prepared.spec?.schedulingGroup, currentForRequest.spec?.schedulingGroup)) {
    throw new ApiError("Invalid", "spec.schedulingGroup is immutable", {
      name, kind: resource.kind,
      causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "spec.schedulingGroup" }],
    });
  }
  if (resource.group === "" && resource.kind === "Pod") {
    const previous = Array.isArray(currentForRequest.spec?.tolerations) ? currentForRequest.spec.tolerations : [];
    const next = Array.isArray(prepared.spec?.tolerations) ? prepared.spec.tolerations : [];
    if (previous.some((old) => !next.some((item) => isDeepStrictEqual(tolerationIdentity(old), tolerationIdentity(item))))) {
      throw new ApiError("Invalid", "Existing tolerations cannot be removed or changed except for tolerationSeconds", {
        name, kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "existing tolerations can only change tolerationSeconds", field: "spec.tolerations" }],
      });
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
    if (!isDeepStrictEqual(next, previous)) {
      throw new ApiError("Invalid", resource.kind + " scheduling fields are immutable", {
        name, kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "only the gang minimum may change", field: "spec" }],
      });
    }
  }
  if (resource.group === "scheduling.k8s.io" && resource.kind === "Workload" &&
    !isDeepStrictEqual(immutableWorkloadSpec(prepared.spec ?? {}), immutableWorkloadSpec(currentForRequest.spec ?? {}))) {
    throw new ApiError("Invalid", "Workload templates are immutable", {
      name, kind: resource.kind,
      causes: [{ reason: "FieldValueForbidden", message: "only gang minimum counts may change", field: "spec" }],
    });
  }
  if (resource.group === "certificates.k8s.io" && resource.kind === "PodCertificateRequest" &&
      !isDeepStrictEqual(prepared.spec, currentForRequest.spec)) {
    throw new ApiError("Invalid", "spec is immutable", {
      name, kind: resource.kind,
      causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "spec" }],
    });
  }
  if (resource.group === "certificates.k8s.io" && resource.kind === "ClusterTrustBundle" &&
      !isDeepStrictEqual(prepared.spec?.signerName ?? "", currentForRequest.spec?.signerName ?? "")) {
    throw new ApiError("Invalid", "spec.signerName is immutable", {
      name, kind: resource.kind,
      causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "spec.signerName" }],
    });
  }
  if (
    resource.group === "apps" &&
    resource.version === "v1" &&
    (resource.kind === "Deployment" || resource.kind === "DaemonSet" || resource.kind === "StatefulSet") &&
    !isDeepStrictEqual(isRecord(prepared.spec) ? prepared.spec.selector : undefined, isRecord(currentForRequest.spec) ? currentForRequest.spec.selector : undefined)
  ) {
    throw new ApiError("Invalid", "spec.selector is immutable", {
      name,
      kind: resource.kind,
      causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "spec.selector" }],
    });
  }
  if (resource.group === "batch" && resource.version === "v1" && resource.kind === "Job") {
    const nextSpec = isRecord(prepared.spec) ? prepared.spec : {};
    const currentSpec = isRecord(currentForRequest.spec) ? currentForRequest.spec : {};
    for (const field of ["completionMode", "podFailurePolicy", "backoffLimitPerIndex", "managedBy", "successPolicy"] as const) {
      if (isDeepStrictEqual(nextSpec[field] ?? undefined, currentSpec[field] ?? undefined)) continue;
      throw new ApiError("Invalid", `spec.${field} is immutable`, {
        name, kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: `spec.${field}` }],
      });
    }
    if (!isDeepStrictEqual(nextSpec.selector, currentSpec.selector)) {
      throw new ApiError("Invalid", "spec.selector is immutable", {
        name,
        kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "spec.selector" }],
      });
    }
    if (!isDeepStrictEqual(nextSpec.template, currentSpec.template)) {
      throw new ApiError("Invalid", "spec.template is immutable", {
        name,
        kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "spec.template" }],
      });
    }
  }
  if (resource.group === "apps" && resource.version === "v1" && resource.kind === "StatefulSet") {
    const nextSpec = isRecord(prepared.spec) ? prepared.spec : {};
    const currentSpec = isRecord(currentForRequest.spec) ? currentForRequest.spec : {};
    for (const field of ["serviceName", "podManagementPolicy", "volumeClaimTemplates"] as const) {
      if (isDeepStrictEqual(nextSpec[field], currentSpec[field])) continue;
      throw new ApiError("Invalid", `spec.${field} is immutable`, {
        name,
        kind: resource.kind,
        causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: `spec.${field}` }],
      });
    }
  }
  if (
    resource.group === "apps" &&
    resource.version === "v1" &&
    resource.kind === "ControllerRevision" &&
    !isDeepStrictEqual(prepared.data, currentForRequest.data)
  ) {
    throw new ApiError("Invalid", "ControllerRevision data is immutable", {
      name,
      kind: resource.kind,
      causes: [{ reason: "FieldValueForbidden", message: "field is immutable", field: "data" }],
    });
  }
  if (
    resource.group === "rbac.authorization.k8s.io" &&
    (resource.plural === "rolebindings" || resource.plural === "clusterrolebindings") &&
    !isDeepStrictEqual(prepared.roleRef, current.roleRef)
  ) {
    throw new ApiError("Invalid", "roleRef is immutable", { name, kind: resource.kind });
  }
}
