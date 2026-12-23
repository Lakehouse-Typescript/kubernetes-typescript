import { invalid } from "../api/errors.js";
import { sameBuiltinField, sameBuiltinValue } from "../api/go-semantic-equality.js";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import { computePodQosClass, getPodQosClass, type PodQosOptions } from "../api/pod-qos.js";

export function replacePodEphemeralContainers(
  baseline: KubernetesObject,
  candidate: KubernetesObject,
  onlyEphemeralContainers: boolean,
): KubernetesObject {
  const baselineSpec = isRecord(baseline.spec) ? baseline.spec : {};
  const candidateSpec = isRecord(candidate.spec) ? candidate.spec : {};
  const result = onlyEphemeralContainers ? structuredClone(baseline) : structuredClone(candidate);
  const spec = onlyEphemeralContainers ? structuredClone(baselineSpec) : structuredClone(candidateSpec);
  if (Object.hasOwn(candidateSpec, "ephemeralContainers")) {
    spec.ephemeralContainers = structuredClone(candidateSpec.ephemeralContainers);
  } else {
    delete spec.ephemeralContainers;
  }
  result.spec = spec;
  if (onlyEphemeralContainers) result.metadata = structuredClone(baseline.metadata);
  result.metadata.resourceVersion = baseline.metadata.resourceVersion;
  return result;
}

export function validateMirrorPodUpdate(candidate: KubernetesObject, baseline: KubernetesObject): void {
  const annotations = isRecord(baseline.metadata.annotations) ? baseline.metadata.annotations : {};
  if (!Object.hasOwn(annotations, "kubernetes.io/config.mirror")) return;
  throw invalid("Pod", candidate.metadata.name, [{
    reason: "FieldValueForbidden",
    message: "mirror Pods are managed by the node that created them",
    field: "",
  }]);
}

export function validatePodEphemeralContainersUpdate(candidate: KubernetesObject, baseline: KubernetesObject): void {
  const causes: StatusCause[] = [];
  const candidateMetadata = isRecord(candidate.metadata) ? candidate.metadata : {};
  const baselineMetadata = isRecord(baseline.metadata) ? baseline.metadata : {};
  const annotations = isRecord(baselineMetadata.annotations) ? baselineMetadata.annotations : {};
  const candidateEphemeralContainers = isRecord(candidate.spec) && Array.isArray(candidate.spec.ephemeralContainers)
    ? candidate.spec.ephemeralContainers.filter(isRecord)
    : [];
  if (Object.hasOwn(annotations, "kubernetes.io/config.mirror")) {
    causes.push({ reason: "FieldValueForbidden", message: "static Pods do not support ephemeral containers", field: "" });
  }
  const byName = new Map(candidateEphemeralContainers.map((container) => [container.name, container]));
  const oldSpec = isRecord(baseline.spec) ? baseline.spec : {};
  const oldEphemeralContainers = Array.isArray(oldSpec.ephemeralContainers)
    ? oldSpec.ephemeralContainers.filter(isRecord)
    : [];
  for (const oldContainer of oldEphemeralContainers) {
    const name = typeof oldContainer.name === "string" ? oldContainer.name : "";
    const nextContainer = byName.get(name);
    if (nextContainer === undefined) {
      causes.push({
        reason: "FieldValueForbidden",
        message: `existing ephemeral container ${JSON.stringify(name)} may not be removed`,
        field: "spec.ephemeralContainers",
      });
    } else if (!sameBuiltinValue("io.k8s.api.core.v1.EphemeralContainer", oldContainer, nextContainer)) {
      causes.push({
        reason: "FieldValueForbidden",
        message: `existing ephemeral container ${JSON.stringify(name)} may not be changed`,
        field: "spec.ephemeralContainers",
      });
    }
  }
  if (causes.length > 0) {
    throw invalid("Pod", typeof candidateMetadata.name === "string" ? candidateMetadata.name : undefined, causes);
  }
}

function podContainerList(spec: Record<string, unknown>, field: "containers" | "initContainers"): Record<string, unknown>[] {
  return Array.isArray(spec[field]) ? (spec[field] as unknown[]).filter(isRecord) : [];
}

function copyField(target: Record<string, unknown>, source: Record<string, unknown>, field: string): void {
  if (Object.hasOwn(source, field)) target[field] = structuredClone(source[field]);
  else delete target[field];
}

function sameResources(left: unknown, right: unknown): boolean {
  return sameBuiltinField("io.k8s.api.core.v1.Container", "resources", left, right);
}

function sameResizePolicy(left: Record<string, unknown>, right: Record<string, unknown>): boolean {
  return sameBuiltinField("io.k8s.api.core.v1.Container", "resizePolicy", left.resizePolicy, right.resizePolicy);
}

function requiredNodeTerms(affinity: unknown): unknown[] {
  const nodeAffinity = isRecord(affinity) && isRecord(affinity.nodeAffinity) ? affinity.nodeAffinity : {};
  const required = isRecord(nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution)
    ? nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution : {};
  return Array.isArray(required.nodeSelectorTerms) ? required.nodeSelectorTerms : [];
}

function nodeAffinityAddsOnly(next: unknown, previous: unknown): boolean {
  const oldTerms = requiredNodeTerms(previous), newTerms = requiredNodeTerms(next);
  if (oldTerms.length === 0) return true;
  if (oldTerms.length !== newTerms.length) return false;
  const term = (value: unknown): Record<string, unknown> => isRecord(value) ? value : {};
  return oldTerms.every((_, index) => {
    const oldTerm = term(oldTerms[index]), newTerm = term(newTerms[index]);
    const oldExpressions = Array.isArray(oldTerm.matchExpressions) ? oldTerm.matchExpressions : [];
    const oldFields = Array.isArray(oldTerm.matchFields) ? oldTerm.matchFields : [];
    const newExpressions = Array.isArray(newTerm.matchExpressions) ? newTerm.matchExpressions : [];
    const newFields = Array.isArray(newTerm.matchFields) ? newTerm.matchFields : [];
    if (oldExpressions.length + oldFields.length === 0 && newExpressions.length + newFields.length > 0) return false;
    return oldExpressions.length <= newExpressions.length && oldFields.length <= newFields.length &&
      sameBuiltinValue("io.k8s.api.core.v1.NodeSelectorTerm", { matchExpressions: oldExpressions, matchFields: oldFields }, {
        matchExpressions: newExpressions.slice(0, oldExpressions.length), matchFields: newFields.slice(0, oldFields.length),
      });
  });
}

export function validatePodSpecUpdate(candidate: KubernetesObject, baseline: KubernetesObject): void {
  const next = isRecord(candidate.spec) ? structuredClone(candidate.spec) : {};
  const old = isRecord(baseline.spec) ? baseline.spec : {};
  const causes: StatusCause[] = [];
  const forbidden = (field: string, message: string): void => {
    causes.push({ reason: "FieldValueForbidden", message, field: "spec." + field });
  };
  for (const field of ["containers", "initContainers"] as const) {
    const newContainers = podContainerList(next, field), oldContainers = podContainerList(old, field);
    if (newContainers.length !== oldContainers.length) {
      forbidden(field, "pod updates may not add or remove containers");
      continue;
    }
    for (const [index, container] of newContainers.entries()) {
      const previous = oldContainers[index]!;
      if (typeof container.image !== "string" || container.image.length === 0 || container.image.trim() !== container.image) {
        causes.push({ reason: "FieldValueInvalid", message: "image must be nonempty and have no surrounding whitespace",
          field: `spec.${field}[${index}].image` });
      }
      copyField(container, previous, "image");
    }
  }
  const deadline = next.activeDeadlineSeconds;
  if (deadline !== undefined && (!Number.isSafeInteger(deadline) || Number(deadline) < 0 || Number(deadline) > 2_147_483_647 ||
    (typeof old.activeDeadlineSeconds === "number" && Number(deadline) > old.activeDeadlineSeconds))) {
    causes.push({ reason: "FieldValueInvalid", message: "must be in range and may only decrease", field: "spec.activeDeadlineSeconds" });
  } else if (deadline === undefined && old.activeDeadlineSeconds !== undefined) {
    causes.push({ reason: "FieldValueInvalid", message: "may not be cleared", field: "spec.activeDeadlineSeconds" });
  }
  const oldGates = Array.isArray(old.schedulingGates) ? old.schedulingGates.filter(isRecord) : [];
  const newGates = Array.isArray(next.schedulingGates) ? next.schedulingGates.filter(isRecord) : [];
  if (newGates.some((gate) => !oldGates.some((previous) => previous.name === gate.name))) {
    forbidden("schedulingGates", "only removal of scheduling gates is allowed");
  }
  for (const field of ["activeDeadlineSeconds", "schedulingGates", "tolerations"]) copyField(next, old, field);
  if (typeof old.terminationGracePeriodSeconds === "number" && old.terminationGracePeriodSeconds < 0 &&
    next.terminationGracePeriodSeconds === 1) copyField(next, old, "terminationGracePeriodSeconds");
  if (oldGates.length > 0) {
    const oldSelector = isRecord(old.nodeSelector) ? old.nodeSelector : {};
    const nextSelector = isRecord(next.nodeSelector) ? next.nodeSelector : {};
    if (Object.entries(oldSelector).some(([key, value]) => nextSelector[key] !== value)) {
      forbidden("nodeSelector", "only additions to the node selector are allowed");
    }
    copyField(next, old, "nodeSelector");
    if (!nodeAffinityAddsOnly(next.affinity, old.affinity)) {
      forbidden("affinity.nodeAffinity", "only additions to required node affinity are allowed");
    }
    const affinity = isRecord(next.affinity) ? next.affinity : {};
    const oldAffinity = isRecord(old.affinity) ? old.affinity : {};
    copyField(affinity, oldAffinity, "nodeAffinity");
    if (!isRecord(old.affinity) && Object.keys(affinity).length === 0) delete next.affinity;
    else next.affinity = affinity;
  }
  if (!sameBuiltinValue("io.k8s.api.core.v1.PodSpec", next, old)) {
    forbidden("", "pod updates may only change container images, active deadlines, tolerations, scheduling gates, or gated node scheduling directives");
    causes[causes.length - 1]!.field = "spec";
  }
  if (causes.length > 0) throw invalid("Pod", candidate.metadata.name, causes);
}

export function mergePodResizeFields(candidate: KubernetesObject, baseline: KubernetesObject): KubernetesObject {
  const candidateSpec = isRecord(candidate.spec) ? candidate.spec : {};
  const baselineSpec = isRecord(baseline.spec) ? baseline.spec : {};
  const spec = structuredClone(baselineSpec);
  copyField(spec, candidateSpec, "resources");
  for (const field of ["containers", "initContainers"] as const) {
    const nextContainers = podContainerList(candidateSpec, field);
    const oldContainers = podContainerList(baselineSpec, field);
    if (nextContainers.length !== oldContainers.length) {
      throw invalid("Pod", candidate.metadata.name, [{
        reason: "FieldValueForbidden",
        message: `${field} may not be added or removed on resize`,
        field: `spec.${field}`,
      }]);
    }
    const merged = oldContainers.map((oldContainer, index) => {
      const nextContainer = nextContainers[index];
      if (nextContainer === undefined || nextContainer.name !== oldContainer.name) {
        throw invalid("Pod", candidate.metadata.name, [{
          reason: "FieldValueForbidden",
          message: `${field} may not be renamed or reordered on resize`,
          field: `spec.${field}[${index}].name`,
        }]);
      }
      const result = structuredClone(oldContainer);
      for (const key of ["resources", "resizePolicy"] as const) {
        if (Object.hasOwn(nextContainer, key)) result[key] = structuredClone(nextContainer[key]);
        else delete result[key];
      }
      return result;
    });
    spec[field] = merged;
  }
  return { ...structuredClone(candidate), spec, status: structuredClone(baseline.status ?? {}) };
}

function nonCpuMemoryResources(value: unknown): Record<string, unknown> {
  const result = structuredClone(isRecord(value) ? value : {});
  for (const field of ["requests", "limits"] as const) {
    const values = isRecord(result[field]) ? structuredClone(result[field] as Record<string, unknown>) : {};
    delete values.cpu;
    delete values.memory;
    if (Object.keys(values).length === 0) delete result[field];
    else result[field] = values;
  }
  return result;
}

export function validatePodResize(
  candidate: KubernetesObject,
  baseline: KubernetesObject,
  podLevelResize = true,
  qosOptions: PodQosOptions = {},
): void {
  const causes: StatusCause[] = [];
  const metadata = isRecord(baseline.metadata) ? baseline.metadata : {};
  const annotations = isRecord(metadata.annotations) ? metadata.annotations : {};
  const spec = isRecord(candidate.spec) ? candidate.spec : {};
  const baselineSpec = isRecord(baseline.spec) ? baseline.spec : {};
  if (Object.hasOwn(annotations, "kubernetes.io/config.mirror")) {
    causes.push({ reason: "FieldValueForbidden", message: "static Pods cannot be resized", field: "" });
  }
  if (isRecord(spec.os) && spec.os.name === "windows") {
    causes.push({ reason: "FieldValueForbidden", message: "Windows Pods cannot be resized", field: "spec.os" });
  }
  const podLevelResources = (value: unknown): boolean => {
    const resources = isRecord(value) ? value : undefined;
    return resources !== undefined && ["requests", "limits"].some((field) =>
      isRecord(resources[field]) && Object.keys(resources[field] as Record<string, unknown>).length > 0,
    );
  };
  if (podLevelResources(spec.resources) || podLevelResources(baselineSpec.resources)) {
    if (!podLevelResize) {
      causes.push({ reason: "FieldValueForbidden", message: "Pod-level resource resize is disabled", field: "spec.resources" });
    } else {
      const next = isRecord(spec.resources) ? spec.resources : undefined;
      const old = isRecord(baselineSpec.resources) ? baselineSpec.resources : undefined;
      if (old && !next) causes.push({ reason: "FieldValueForbidden", message: "pod-level resources cannot be removed", field: "spec.resources" });
      if (!sameResources(nonCpuMemoryResources(next), nonCpuMemoryResources(old))) {
        causes.push({ reason: "FieldValueForbidden", message: "only cpu and memory resources may be changed", field: "spec.resources" });
      }
      for (const field of ["requests", "limits"] as const) {
        const nextValues = isRecord(next?.[field]) ? next[field] : {};
        const oldValues = isRecord(old?.[field]) ? old[field] : {};
        for (const name of Object.keys(oldValues)) if (!Object.hasOwn(nextValues, name)) {
          causes.push({ reason: "FieldValueForbidden", message: "pod-level resources cannot be removed", field: `spec.resources.${field}.${name}` });
        }
      }
    }
  }
  if (computePodQosClass(candidate, qosOptions) !== getPodQosClass(baseline, qosOptions)) {
    causes.push({ reason: "FieldValueInvalid", message: "Pod QoS class may not change as a result of resizing", field: "spec" });
  }

  const status = isRecord(baseline.status) ? baseline.status : {};
  for (const [field, allowResize] of [["containers", true], ["initContainers", false]] as const) {
    const newContainers = podContainerList(spec, field);
    const oldSpec = isRecord(baseline.spec) ? baseline.spec : {};
    const oldContainers = podContainerList(oldSpec, field);
    for (let index = 0; index < newContainers.length; index++) {
      const next = newContainers[index];
      const old = oldContainers[index];
      if (next === undefined || old === undefined) continue;
      const isRestartableInit = field === "initContainers" && next.restartPolicy === "Always";
      const nextResources = isRecord(next.resources) ? next.resources : {};
      const oldResources = isRecord(old.resources) ? old.resources : {};
      const fieldPath = `spec.${field}[${index}]`;
      if (!allowResize && !isRestartableInit &&
        (!sameResources(nextResources, oldResources) || !sameResizePolicy(next, old))) {
        causes.push({ reason: "FieldValueForbidden", message: "non-sidecar init containers may not be changed through the resize subresource", field: fieldPath });
      }
      if (isRestartableInit || allowResize) {
        if (!sameResources(nonCpuMemoryResources(next.resources), nonCpuMemoryResources(old.resources))) {
          causes.push({ reason: "FieldValueForbidden", message: "only cpu and memory resources are mutable", field: `${fieldPath}.resources` });
        }
        for (const resourceField of ["requests", "limits"] as const) {
          const nextList = isRecord(nextResources[resourceField]) ? nextResources[resourceField] as Record<string, unknown> : {};
          const oldList = isRecord(oldResources[resourceField]) ? oldResources[resourceField] as Record<string, unknown> : {};
          for (const resourceName of Object.keys(oldList)) {
            if (!Object.hasOwn(nextList, resourceName)) {
              causes.push({ reason: "FieldValueForbidden", message: `resource ${resourceField} cannot be removed`, field: `${fieldPath}.resources.${resourceField}.${resourceName}` });
            }
          }
          for (const resourceName of ["cpu", "memory"] as const) {
            if (!Object.hasOwn(nextList, resourceName)) continue;
            const parsed = parseResourceQuantity(nextList[resourceName], resourceName);
            if (parsed === undefined || parsed < 0n) {
              causes.push({ reason: "FieldValueInvalid", message: "must be a valid non-negative resource quantity", field: `${fieldPath}.resources.${resourceField}.${resourceName}` });
            }
          }
        }
        const requests = isRecord(nextResources.requests) ? nextResources.requests : {};
        const limits = isRecord(nextResources.limits) ? nextResources.limits : {};
        for (const resourceName of ["cpu", "memory"] as const) {
          const request = parseResourceQuantity(requests[resourceName], resourceName);
          const limit = parseResourceQuantity(limits[resourceName], resourceName);
          if (request !== undefined && limit !== undefined && request > limit) {
            causes.push({ reason: "FieldValueInvalid", message: "request must not exceed limit", field: `${fieldPath}.resources.requests.${resourceName}` });
          }
        }
        const resizePolicy = next.resizePolicy;
        if (resizePolicy !== undefined) {
          if (!Array.isArray(resizePolicy)) {
            causes.push({ reason: "FieldValueInvalid", message: "must be an array", field: `${fieldPath}.resizePolicy` });
          } else {
            const seen = new Set<string>();
            resizePolicy.forEach((entry, policyIndex) => {
              const policy = isRecord(entry) ? entry : {};
              const resourceName = policy.resourceName;
              const restartPolicy = policy.restartPolicy;
              const policyPath = `${fieldPath}.resizePolicy[${policyIndex}]`;
              if (resourceName !== "cpu" && resourceName !== "memory") {
                causes.push({ reason: "FieldValueNotSupported", message: "must be cpu or memory", field: `${policyPath}.resourceName` });
              }
              if (restartPolicy !== "NotRequired" && restartPolicy !== "RestartContainer") {
                causes.push({ reason: "FieldValueNotSupported", message: "must be NotRequired or RestartContainer", field: `${policyPath}.restartPolicy` });
              }
              if (resourceName === "cpu" || resourceName === "memory") {
                if (seen.has(resourceName)) causes.push({ reason: "FieldValueDuplicate", message: "must be unique", field: `${policyPath}.resourceName` });
                seen.add(resourceName);
              }
            });
          }
        }
      }
      const name = typeof next.name === "string" ? next.name : undefined;
      const statusField = field === "containers" ? "containerStatuses" : "initContainerStatuses";
      const statusByName = new Map<string, Record<string, unknown>>();
      const rawStatuses = status[statusField];
      if (Array.isArray(rawStatuses)) {
        for (const entry of rawStatuses) {
          if (isRecord(entry) && typeof entry.name === "string") statusByName.set(entry.name, entry);
        }
      }
      const oldStatus = name === undefined ? undefined : statusByName.get(name);
      const running = isRecord(oldStatus?.state) && isRecord(oldStatus.state.running);
      if (running && oldStatus?.resources === undefined) {
        causes.push({ reason: "FieldValueForbidden", message: "Pod is running on a node without resize status support", field: `status.${statusField}.resources` });
      }
    }
  }
  if (causes.length > 0) throw invalid("Pod", candidate.metadata.name, causes);
}

export function validatePodResourcesImmutable(candidate: KubernetesObject, baseline: KubernetesObject): void {
  const causes: StatusCause[] = [];
  const candidateSpec = isRecord(candidate.spec) ? candidate.spec : {};
  const baselineSpec = isRecord(baseline.spec) ? baseline.spec : {};
  for (const field of ["containers", "initContainers"] as const) {
    const nextContainers = podContainerList(candidateSpec, field);
    const oldContainers = podContainerList(baselineSpec, field);
    for (let index = 0; index < Math.min(nextContainers.length, oldContainers.length); index++) {
      const next = nextContainers[index]!;
      const old = oldContainers[index]!;
      if (!sameResources(next.resources, old.resources)) {
        causes.push({ reason: "FieldValueForbidden", message: "container resources may only be updated through the resize subresource", field: `spec.${field}[${index}].resources` });
      }
      if (!sameResizePolicy(next, old)) {
        causes.push({ reason: "FieldValueForbidden", message: "container resizePolicy may only be updated through the resize subresource", field: `spec.${field}[${index}].resizePolicy` });
      }
    }
  }
  if (causes.length > 0) throw invalid("Pod", candidate.metadata.name, causes);
}

export function validatePodEphemeralContainersOnCreate(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : {};
  if (Array.isArray(spec.ephemeralContainers) && spec.ephemeralContainers.length > 0) {
    throw invalid("Pod", object.metadata.name, [{
      reason: "FieldValueForbidden",
      message: "ephemeral containers may only be added through the ephemeralcontainers subresource",
      field: "spec.ephemeralContainers",
    }]);
  }
}
