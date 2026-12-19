export const foregroundDeletionFinalizer = "foregroundDeletion";
export const orphanDependentsFinalizer = "orphan";
export const namespaceDeletionFinalizer = "kubernetes";
export const podGroupProtectionFinalizer = "scheduling.k8s.io/podgroup-protection";
export const compositePodGroupProtectionFinalizer = "scheduling.k8s.io/compositepodgroup-protection";
export const persistentVolumeProtectionFinalizer = "kubernetes.io/pv-protection";
export const persistentVolumeClaimProtectionFinalizer = "kubernetes.io/pvc-protection";
export const volumeGroupSnapshotContentFinalizer = "groupsnapshot.storage.kubernetes.io/volumegroupsnapshotcontent-bound-protection";

export function addVolumeProtectionFinalizer(kind: string, metadata: { finalizers?: string[] }): void {
  const finalizer = kind === "PersistentVolume" ? persistentVolumeProtectionFinalizer
    : kind === "PersistentVolumeClaim" ? persistentVolumeClaimProtectionFinalizer : undefined;
  if (finalizer !== undefined) metadata.finalizers = [...new Set([...(metadata.finalizers ?? []), finalizer])];
}

export function hasOrphanDependentsFinalizer(object: {
  metadata: { deletionTimestamp?: unknown; finalizers?: unknown };
}): boolean {
  return object.metadata.deletionTimestamp !== undefined &&
    Array.isArray(object.metadata.finalizers) &&
    object.metadata.finalizers.includes(orphanDependentsFinalizer);
}
