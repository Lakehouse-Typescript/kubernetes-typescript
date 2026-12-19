# Snapshot CRDs

These manifests come from the [external-snapshotter v8.4.0 release](https://github.com/kubernetes-csi/external-snapshotter/tree/v8.4.0/client/config/crd). They define the standard VolumeSnapshot, VolumeSnapshotContent, and VolumeSnapshotClass APIs, plus the v1beta2 VolumeGroupSnapshot, VolumeGroupSnapshotContent, and VolumeGroupSnapshotClass APIs. The accompanying license covers the upstream manifests.

Install the six manifests to enable the built-in common snapshot controller. Enable `CSIVolumeGroupSnapshot` in `KUBERNETES_FEATURE_GATES` to reconcile group snapshots. Set `KUBERNETES_SNAPSHOT_COMMON_CONTROLLER=false` when using an external common snapshot controller.
