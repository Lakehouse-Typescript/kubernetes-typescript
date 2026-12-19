import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { workloadPodSpec } from "./pod-defaults.js";

export function dropDisabledEmptyDirModes(object: KubernetesObject, previous?: KubernetesObject): void {
  const oldVolumes = previous === undefined ? undefined : workloadPodSpec(previous)?.spec.volumes;
  if (Array.isArray(oldVolumes) && oldVolumes.some((volume: unknown) =>
    isRecord(volume) && isRecord(volume.emptyDir) && volume.emptyDir.mode != null)) return;
  const volumes = workloadPodSpec(object)?.spec.volumes;
  if (!Array.isArray(volumes)) return;
  for (const volume of volumes) if (isRecord(volume) && isRecord(volume.emptyDir)) delete volume.emptyDir.mode;
}

export function validateEmptyDirModes(spec: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  if (!Array.isArray(spec.volumes)) return;
  spec.volumes.forEach((volume: unknown, index: number) => {
    if (!isRecord(volume) || !isRecord(volume.emptyDir) || volume.emptyDir.mode == null) return;
    const mode = volume.emptyDir.mode;
    if (typeof mode !== "number" || !Number.isInteger(mode) || mode < 0 || mode > 0o1777) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a number between 0 and 01777 (octal), both inclusive",
        field: `${path}.volumes[${index}].emptyDir.mode` });
    }
  });
}
