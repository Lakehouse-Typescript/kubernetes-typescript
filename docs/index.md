# Guides

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use these guides to start the cluster, configure its services, and understand its
Kubernetes API behavior.

## Start here

- [Quick start](../README.md#quick-start) · run a local API server with memory
  storage.
- [Cluster operations](operations.md) · configure the control plane, nodes, and
  storage.
- [Cluster configuration](cluster-configuration.md) · choose API versions,
  feature gates, and node settings.
- [Local development](development.md) · run checks and integration workflows.
- [Current implementation](implementation.md) · review implemented behavior.

## Architecture and APIs

- [Current implementation](implementation.md) · Review controllers and scheduling behavior.
- [Architecture](architecture.md) · Review component boundaries and storage behavior.
- [API lists and watches](api-list-watch.md) · Configure pagination and watch streams.
- [API object generation](api-object-generation.md) · Understand resource generation tracking.
- [APIService OpenAPI](api-service-openapi.md) · Review aggregated API schemas.
- [Object metadata](object-metadata.md) · Understand validation and finalizers.
- [Secret types](secret-types.md) · Review typed Secret validation.
- [System RBAC](system-rbac.md) · Review bootstrap identities and reconciliation.

## Scheduling and networking

- [Scheduler profiles](scheduler-profiles.md) · Configure scheduling and resource scoring.
- [Coordinated leader election](coordinated-leader-election.md) · Configure coordinated leadership.
- [Ingress admission](ingress-admission.md) · Review ingress class selection and validation.
- [NetworkPolicy](network-policy.md) · Configure policies and CIDR handling.
- [Service traffic](service-traffic.md) · Review endpoint selection and topology.
- [IPVS Service proxy](ipvs-service-proxy.md) · Configure the Linux IPVS proxy.
- [Service address allocation](service-cidr-allocation.md) · Manage ServiceCIDRs and IPAddress ownership.
- [EndpointSlice mirroring](endpoint-slice-mirroring.md) · Review mirrored endpoint behavior.

## Nodes, storage, and recovery

- [Node lifecycle](node-lifecycle.md) · Configure node services and workload lifecycle.
- [Cloud provider integration](cloud-provider.md) · Configure the cloud provider adapter.
- [Resource quotas](resource-quotas.md) · Review quota accounting.
- [Pod garbage collection](pod-garbage-collection.md) · Review Pod cleanup.
- [Storage version migration](storage-version-migration.md) · Manage stored API versions.
- [Etcd backup and recovery](etcd-recovery.md) · Save, verify, and restore snapshots.
- [Compatibility verification](conformance.md) · Run isolated and live checks.
