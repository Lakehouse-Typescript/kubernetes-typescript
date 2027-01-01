# Resource quota accounting

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

ResourceQuota tracks object counts, active Pods, compute requests and limits,
Service ports and load balancers, PVC storage, and device claims. Storage class
and VolumeAttributesClass scopes follow the corresponding PVC fields.

Compute quantities retain nanounit precision during aggregation. Restartable
init containers contribute to the resources used by running containers and to
the peak during initialization. Pod overhead and enabled Pod level resources
are included in the totals. PVC storage usage is rounded up to whole bytes
per claim.

The API reserves quota usage with the object write. The quota controller also
reconciles usage from stored objects, including after a restart. Resource
watches promptly update quotas when relevant objects change or are deleted.
The controller discovers newly registered custom resources during its resync.
