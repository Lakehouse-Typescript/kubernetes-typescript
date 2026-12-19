import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

export function ephemeralClaimName(pod: KubernetesObject, volumeName: unknown): string | undefined {
  const name = pod.metadata.name;
  return typeof name === "string" && name !== "" && typeof volumeName === "string" && volumeName !== ""
    ? name + "-" + volumeName : undefined;
}

export function ephemeralClaimIsForPod(claim: KubernetesObject, pod: KubernetesObject): boolean {
  const uid = pod.metadata.uid;
  return claim.metadata.namespace === pod.metadata.namespace && typeof uid === "string" && uid !== "" &&
    claim.metadata.ownerReferences?.some((owner) => owner.controller === true && owner.uid === uid) === true;
}

export function podVolumeClaimName(pod: KubernetesObject, volume: Record<string, unknown>): string | undefined {
  const name = record(volume.persistentVolumeClaim)?.claimName;
  if (typeof name === "string" && name !== "") return name;
  return record(volume.ephemeral) === undefined ? undefined : ephemeralClaimName(pod, volume.name);
}
