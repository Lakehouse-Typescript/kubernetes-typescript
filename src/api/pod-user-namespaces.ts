import { workloadPodSpec } from "./pod-defaults.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

export function dropDisabledUserNamespaces(object: KubernetesObject, previous?: KubernetesObject): void {
  const old = previous === undefined ? undefined : workloadPodSpec(previous)?.spec;
  const spec = workloadPodSpec(object)?.spec;
  if (spec !== undefined && old?.hostUsers == null) delete spec.hostUsers;
}

export function dropDisabledProcMount(object: KubernetesObject, previous?: KubernetesObject): void {
  const old = previous === undefined ? undefined : workloadPodSpec(previous)?.spec;
  const contexts = (spec: Record<string, unknown> | undefined): Record<string, unknown>[] =>
    ["containers", "initContainers", "ephemeralContainers"].flatMap((group) =>
      Array.isArray(spec?.[group]) ? spec[group].flatMap((container: unknown) =>
        isRecord(container) && isRecord(container.securityContext) ? [container.securityContext] : []) : []);
  if (contexts(old).some((context) => context.procMount != null && context.procMount !== "Default")) return;
  for (const context of contexts(workloadPodSpec(object)?.spec)) {
    if (context.procMount != null) context.procMount = "Default";
  }
}

export function validateUserNamespaces(
  spec: Record<string, unknown>,
  path: string,
  causes: StatusCause[],
  allowHostNetwork: boolean,
  previous?: Record<string, unknown>,
): void {
  if (spec.hostUsers != null && typeof spec.hostUsers !== "boolean") {
    causes.push({ reason: "FieldValueInvalid", field: `${path}.hostUsers`, message: "must be a boolean" });
    return;
  }
  if (spec.hostUsers != null && isRecord(spec.os) && spec.os.name === "windows") {
    causes.push({ reason: "FieldValueForbidden", field: `${path}.hostUsers`, message: "cannot be set for a Windows Pod" });
  }
  if (spec.hostUsers === false) {
    for (const key of ["hostNetwork", "hostPID", "hostIPC"]) {
      const grandfathered = key === "hostNetwork" && previous?.hostUsers === false && previous.hostNetwork === true;
      if (spec[key] === true && !(key === "hostNetwork" && (allowHostNetwork || grandfathered))) {
        causes.push({ reason: "FieldValueForbidden", field: `${path}.${key}`, message: "cannot be set when hostUsers is false" });
      }
    }
  }
  const previouslyUsedDevices = previous?.hostUsers === false && ["containers", "initContainers", "ephemeralContainers"].some((group) =>
    Array.isArray(previous[group]) && previous[group].some((container: unknown) =>
      isRecord(container) && Array.isArray(container.volumeDevices) && container.volumeDevices.length > 0));
  for (const group of ["containers", "initContainers", "ephemeralContainers"]) {
    const containers = Array.isArray(spec[group]) ? spec[group] : [];
    containers.forEach((container: unknown, index: number) => {
      if (!isRecord(container)) return;
      const base = `${path}.${group}[${index}]`;
      if (spec.hostUsers === false && !previouslyUsedDevices &&
        Array.isArray(container.volumeDevices) && container.volumeDevices.length > 0) {
        causes.push({ reason: "FieldValueForbidden", field: `${base}.volumeDevices`, message: "cannot be set when hostUsers is false" });
      }
      if (spec.hostUsers !== false && isRecord(container.securityContext) && container.securityContext.procMount === "Unmasked") {
        causes.push({ reason: "FieldValueInvalid", field: `${base}.securityContext.procMount`, message: "hostUsers must be false to use Unmasked" });
      }
      if (isRecord(container.securityContext) && container.securityContext.procMount != null &&
        container.securityContext.procMount !== "Default" && container.securityContext.procMount !== "Unmasked") {
        causes.push({ reason: "FieldValueNotSupported", field: `${base}.securityContext.procMount`, message: "must be Default or Unmasked" });
      }
    });
  }
}
