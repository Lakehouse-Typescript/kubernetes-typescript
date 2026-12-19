import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { workloadPodSpec } from "./pod-defaults.js";

function visitMounts(spec: Record<string, unknown>, visit: (mount: Record<string, unknown>) => void): void {
  for (const group of ["containers", "initContainers", "ephemeralContainers"]) {
    if (!Array.isArray(spec[group])) continue;
    for (const container of spec[group]) {
      if (!isRecord(container) || !Array.isArray(container.volumeMounts)) continue;
      for (const mount of container.volumeMounts) if (isRecord(mount)) visit(mount);
    }
  }
}

export function dropDisabledVolumeBindMountOptions(object: KubernetesObject, previous?: KubernetesObject): void {
  let inUse = false;
  const old = previous === undefined ? undefined : workloadPodSpec(previous);
  if (old !== undefined) visitMounts(old.spec, (mount) => {
    if (Array.isArray(mount.bindMountOptions) && mount.bindMountOptions.length > 0) inUse = true;
  });
  const workload = workloadPodSpec(object);
  if (!inUse && workload !== undefined) visitMounts(workload.spec, (mount) => { delete mount.bindMountOptions; });
}

export function validateVolumeMountOptions(spec: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  for (const group of ["containers", "initContainers", "ephemeralContainers"]) {
    const containers = Array.isArray(spec[group]) ? spec[group] : [];
    containers.forEach((container: unknown, index: number) => {
      if (!isRecord(container) || !Array.isArray(container.volumeMounts)) return;
      container.volumeMounts.forEach((mount: unknown, mountIndex: number) => {
        if (!isRecord(mount)) return;
        const field = `${path}.${group}[${index}].volumeMounts[${mountIndex}]`;
        const add = (key: string, message: string, reason = "FieldValueInvalid"): void => {
          causes.push({ reason, field: field + "." + key, message });
        };
        for (const key of ["subPath", "subPathExpr"]) {
          const value = mount[key];
          if (typeof value === "string" && value !== "" &&
            (value.startsWith("/") || value.split(/[\\/]/).includes(".."))) {
            add(key, "must be a relative path without backsteps");
          }
        }
        if (typeof mount.subPath === "string" && mount.subPath !== "" &&
          typeof mount.subPathExpr === "string" && mount.subPathExpr !== "") {
          add("subPathExpr", "subPathExpr and subPath are mutually exclusive");
        }
        const propagation = mount.mountPropagation;
        if (propagation != null && !["None", "HostToContainer", "Bidirectional"].includes(String(propagation))) {
          add("mountPropagation", "must be None, HostToContainer, or Bidirectional", "FieldValueNotSupported");
        }
        if (propagation === "Bidirectional" && (!isRecord(container.securityContext) || container.securityContext.privileged !== true)) {
          add("mountPropagation", "Bidirectional mount propagation requires a privileged container", "FieldValueForbidden");
        }
        if (Array.isArray(mount.bindMountOptions)) {
          const seen = new Set<unknown>();
          mount.bindMountOptions.forEach((option: unknown, optionIndex: number) => {
            const key = `bindMountOptions[${optionIndex}]`;
            if (!["noexec", "nodev", "nosuid"].includes(String(option))) add(key, "must be noexec, nodev, or nosuid", "FieldValueNotSupported");
            if (seen.has(option)) add(key, "must be unique", "FieldValueDuplicate");
            seen.add(option);
          });
        }
        const recursive = mount.recursiveReadOnly;
        if (recursive == null || recursive === "Disabled") return;
        if (recursive !== "Enabled" && recursive !== "IfPossible") {
          add("recursiveReadOnly", "must be Disabled, Enabled, or IfPossible", "FieldValueNotSupported");
          return;
        }
        if (mount.readOnly !== true) add("recursiveReadOnly", "requires readOnly to be true", "FieldValueForbidden");
        if (propagation != null && propagation !== "None") {
          add("recursiveReadOnly", "requires mountPropagation to be None or unset", "FieldValueForbidden");
        }
      });
    });
  }
}
