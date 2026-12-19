import { isRecord, type KubernetesObject } from "./types.js";

export function initializePersistentVolumeStatus(volume: KubernetesObject): void {
  volume.status = { phase: "Pending", lastPhaseTransitionTime: new Date().toISOString() };
}

export function preparePersistentVolumeStatus(volume: KubernetesObject, previous: KubernetesObject): void {
  const status = isRecord(volume.status) ? volume.status : {};
  const old = isRecord(previous.status) ? previous.status : {};
  if (status.phase === old.phase && status.lastPhaseTransitionTime == null) {
    if (old.lastPhaseTransitionTime === undefined) delete status.lastPhaseTransitionTime;
    else status.lastPhaseTransitionTime = old.lastPhaseTransitionTime;
  } else if (status.phase !== old.phase &&
      (status.lastPhaseTransitionTime == null || status.lastPhaseTransitionTime === old.lastPhaseTransitionTime)) {
    status.lastPhaseTransitionTime = new Date().toISOString();
  }
  volume.status = status;
}
