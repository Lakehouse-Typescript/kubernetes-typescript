# Kubernetes TypeScript

A Kubernetes-compatible cluster implementation written in TypeScript.

[Quick start](#quick-start) · [Guides](docs/) · [Development](#development) · [License](LICENSE)

## Quick start

Install Node.js 22 or later and run etcd v3 with its HTTP gateway enabled. The
default etcd endpoint is `http://127.0.0.1:2379`.

```sh
npm install --global kubernetes-typescript
kubernetes-typescript
```

The API server listens on `127.0.0.1:6443` by default. Set `ETCD_ENDPOINTS` to
use another etcd endpoint. See [Development](#development) to run from source.

## Overview

The implementation follows Kubernetes' versioned API and component architecture. Its target is a complete, operable cluster: API serving and discovery, durable storage, authentication and authorization, admission, scheduling, controllers, node management, service routing, workload networking, storage, and cluster services.

Host operating-system primitives are accessed through established interfaces. The node agent manages containers through CRI, and the configured runtime connects Pod sandboxes to CNI plugins. Storage integration follows the CSI contract. The cluster control plane and Kubernetes-owned node services are implemented in TypeScript.

The upstream compatibility baseline is Kubernetes v1.37. API group, version, and resource discovery is built from the vendored upstream OpenAPI contract. See the [architecture](docs/architecture.md), [node lifecycle](docs/node-lifecycle.md), [cloud provider integration](docs/cloud-provider.md), and [full-scope roadmap](ROADMAP.md).

The [system RBAC guide](docs/system-rbac.md) covers bootstrap identities, reconciliation, and the bundled node services.

The [Secret types guide](docs/secret-types.md) covers typed Secret validation and data handling.

The [object metadata guide](docs/object-metadata.md) covers shared validation and finalizers.

The [Ingress admission guide](docs/ingress-admission.md) covers class selection
and networking API validation.
The [NetworkPolicy guide](docs/network-policy.md) covers policy defaults,
validation, and CIDR handling.

See [Service traffic distribution](docs/service-traffic.md) for topology hints
and endpoint selection. The [IPVS guide](docs/ipvs-service-proxy.md) covers
Linux IPVS setup and configuration.

The [Service address guide](docs/service-cidr-allocation.md) covers dynamic
ServiceCIDRs, IPAddress ownership, and range cleanup.

The [API list and watch guide](docs/api-list-watch.md) covers streaming lists,
bookmarks, and pagination across API servers.

The [API object generation guide](docs/api-object-generation.md) describes
resource generation tracking and the HPA feature gate.

The [resource quota guide](docs/resource-quotas.md) describes quota accounting
for workloads, storage, and device claims.

The [APIService OpenAPI guide](docs/api-service-openapi.md) covers document
aggregation and v2 conversion.

Use the [etcd backup and recovery guide](docs/etcd-recovery.md) to save, verify, and restore cluster snapshots into new member directories.

Configure named scheduling profiles, affinity, and resource scoring with the
[scheduler profiles guide](docs/scheduler-profiles.md).

Built-in API deprecation warnings follow the v1.37 lifecycle metadata. Requests to deprecated versions include a `Warning` header and contribute to `apiserver_requested_deprecated_apis`. Audit events include the `k8s.io/deprecated` and `k8s.io/removed-release` annotations when applicable.

Label selectors support equality, set membership, existence, and integer comparisons. Field selectors support equality and inequality with escaped values. Each CRD version can declare up to eight scalar fields in `spec.versions[].selectableFields`; the API publishes them in OpenAPI and uses them for lists, watches, and collection deletes.

Set `KUBERNETES_EMULATION_VERSION=1.36` to select v1.36 API lifecycle metadata, OpenAPI documents, field schemas, and feature gate defaults. The default is `1.37`. Set `KUBERNETES_RUNTIME_CONFIG_EMULATION_FORWARD_COMPATIBLE=true` to allow explicitly selected future APIs using their v1.37 schemas. Resource-specific validation and defaulting also use the control plane's implemented behavior.

The API server supports Kubernetes Protobuf for built-in resources, including
lists and watch streams. Metadata-only responses also support Protobuf for
custom resources. Server-side tables support custom resource printer columns
and the core and workload resources listed in the table catalog. Custom
resources use JSON for their full objects. The server publishes its
address through the `default/kubernetes` Service and its endpoints. Set
`KUBERNETES_API_ADVERTISE_ADDRESS` and `KUBERNETES_API_ADVERTISE_PORT` to
select the reachable address and port for each replica. Include the Service IP
and `kubernetes.default.svc` in the API TLS certificate when clients use them.

Pod defaults include container image pull policies, probe settings, volume modes, and Pod-level resource requests and limits. `PodLevelResourcesFixDefaulting` defaults Pod-level resources after mutating admission in v1.37. Set `H2CContainerProbe=true` in `KUBERNETES_FEATURE_GATES` to enable HTTP/2 cleartext probes. The gate also defaults HTTP probes to `HTTP1` when enabled.

Node status reports each Pod's `qosClass`. Quota scopes and resize validation use the same QoS calculation, including Pod level resources and the `PodLevelResourcesFixKubeletQOSClass` gate.

Built-in API versions follow the Kubernetes v1.37 default enablement list. Set `KUBERNETES_RUNTIME_CONFIG` to select additional versions or resources. For example, `api/all=false,api/v1/pods=true,apps/v1=true` serves core Pods and the apps v1 resources. Selectors include `api/all`, `api/ga`, `api/beta`, `api/alpha`, and `api/legacy`, followed by group/version and group/version/resource settings. Specific resource settings take precedence over version settings. Feature gates continue to govern availability. Custom resources and registered APIService backends retain their own availability settings.

For private etcd TLS, set `ETCD_CA_FILE` to the trusted CA bundle and optionally set `ETCD_CERT_FILE` and `ETCD_KEY_FILE` together for client authentication. All configured endpoints must use HTTPS. The files reload every 60 seconds by default. Set `ETCD_TLS_RELOAD_INTERVAL_MS` to change the interval. Existing watches reconnect after a successful rotation, and invalid replacements leave the last working credentials in place.

Each etcd request has a 30-second deadline by default. Set `ETCD_REQUEST_TIMEOUT_MS` to adjust the deadline for your environment. Watch streams continue until their subscription closes or the connection ends.

The node runtime foundation includes a standalone node agent and a generic CRI v1 client for upstream RuntimeService and ImageService operations. The agent registers the Node, renews its Lease, watches Pods assigned to the node, reconciles sandbox and container lifecycle, evaluates exec, HTTP, TCP, and gRPC startup, readiness, and liveness probes, and reports Node and Pod status. Static Pods load from a local manifest file or directory and an optional HTTP source; the agent runs each Pod locally and maintains its mirror Pod in the API. The CRI client verifies the v1 runtime API, supports separately configurable runtime and image endpoints, and defaults to the containerd Unix socket.

By default, the node agent also runs the cluster DNS listener on each reported node address over UDP and TCP port 53. Grant the process permission to bind port 53, such as `CAP_NET_BIND_SERVICE`. The API bootstraps the `kube-system/kube-dns` ClusterIP Service, and the controller manager publishes ready node addresses through family-specific EndpointSlices. DNS answers Service A and AAAA, SRV, headless Service endpoint, ExternalName, reverse PTR, and DNS-version TXT records, and forwards other names through the node resolver.

Pods default to `ClusterFirst` and receive the namespace and cluster search domains with `ndots:5`. `Default` inherits the node resolver, `None` applies the Pod's explicit `dnsConfig`, and `ClusterFirstWithHostNet` applies cluster DNS to host-networked Pods.

Linux nodes support inline NFS volumes and NFS-backed PersistentVolumeClaims. Install the host NFS mount utilities and configure access to the export. The node reports filesystem statistics and unmounts NFS targets during Pod cleanup.

Linux nodes also support native iSCSI volumes and iSCSI-backed PersistentVolumeClaims in filesystem and raw block modes. Configure open-iscsi, host filesystem mount utilities, and multipath tools when using redundant target portals. The node applies discovery and session CHAP credentials from referenced Secrets, recovers volume state after restart, reports filesystem statistics, and releases sessions after the last Pod using a target exits.

## Development

Configure node reservations with the [node lifecycle settings](docs/node-lifecycle.md#node-reservations).

Requirements: Node.js 22 or newer, npm, and etcd v3 with its HTTP gateway available.

Run the project checks with `npm run typecheck`, `npm run lint`, `npm test`, and `npm run build`.

Run `npm run coverage` to measure the handwritten production TypeScript and
check the 99% line, statement, function, and branch targets. Reports are saved
under `coverage/`. Type checking and protocol fixtures validate the generated
CRI bindings.

Run `npm run test:conformance` for the isolated control-plane integration checks. The [compatibility verification guide](docs/conformance.md) covers live cluster checks and the upstream conformance suite.

To include the etcd integration checks, set `KUBERNETES_TEST_ETCD_ENDPOINT` to a test etcd v3 HTTP gateway and run `npm test`. The checks use unique key prefixes and remove their test objects afterward.

Custom resource definitions support changing the storage version. Existing objects remain readable through served versions and move to the current storage version when updated. After rewriting all objects, update the CRD's `status.storedVersions` before removing a previously stored version from `spec.versions`. Deprecated versions return a warning header. API server replicas synchronize CRD registrations through the shared store.

The controller manager runs `storageversionmigrations` from `storagemigration.k8s.io/v1` by default. Create a StorageVersionMigration to rewrite a collection using the current storage schema and encryption configuration. See the [storage migration guide](docs/storage-version-migration.md) for the workflow and configuration.

Install dependencies and start the development API server:

    npm install
    npm run dev

Build the project and start a worker node agent on Linux:

```sh
npm run build
KUBERNETES_API_SERVER=https://api.example.test:6443 \
KUBERNETES_NODE_API_TOKEN='node bearer token' \
KUBERNETES_NODE_NAME=worker-1 \
npm run start:node
```

RuntimeClass admission merges each class scheduling selector and tolerations into its Pods, applies fixed Pod overhead, and the node passes the selected handler to CRI. The built-in `system:node-runtimeclass` ClusterRole grants nodes read access to RuntimeClasses.

The node agent defaults to `http://127.0.0.1:6443`, the host name returned by the operating system, the containerd socket at `/run/containerd/containerd.sock`, and Pod data under `/var/lib/kubernetes-typescript/pods`. Configure the runtime with its CNI network plugin before scheduling Pods. Set `KUBERNETES_NODE_API_TOKEN` to a kubelet credential with username `system:node:<node-name>` and group `system:nodes`. The API server authorizes node operations using Pod and storage relationships and applies NodeRestriction to writes.

For the bundled DNS and network-policy services, set `KUBERNETES_NODE_NETWORK_API_TOKEN` to a separate credential bound to the `system:dns` and `system:node-network-policy` ClusterRoles. These roles provide the cluster-wide reads used by the network services. `KUBERNETES_API_TOKEN` remains available for local development. For private API-server certificates, set `NODE_EXTRA_CA_CERTS` to the CA bundle.

Set `KUBERNETES_CLUSTER_DOMAIN` to configure the cluster DNS suffix (default `cluster.local`). `KUBERNETES_NODE_RESOLV_CONF` selects the node resolver file used by DNS forwarding and Pod DNS configuration (default `/etc/resolv.conf`). An empty value selects loopback DNS for Pods using the node resolver. New sandboxes retry when the configured file cannot be read.

The node also accepts `clusterDomain`, `clusterDNS`, and `resolvConf` in its
KubeletConfiguration. Explicit environment settings take precedence. Set
`KUBERNETES_NODE_BUNDLED_DNS=false` to use an external DNS service and provide
its addresses through `clusterDNS` or `KUBERNETES_NODE_CLUSTER_DNS` as a
comma-separated list. The node continues watching Services for container
environment variables. With an empty cluster DNS list, Pods use the node
resolver according to their DNS policy.

Linux graceful shutdown uses systemd logind to delay shutdown while the node terminates Pods. Set `KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_SECONDS` to the total time in seconds and `KUBERNETES_NODE_SHUTDOWN_CRITICAL_PODS_SECONDS` to the portion reserved for system critical Pods. Both default to zero.

For more groups, set `KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_BY_PRIORITY` to a JSON array, for example:

```json
[
  {"priority": 0, "shutdownGracePeriodSeconds": 30},
  {"priority": 1000, "shutdownGracePeriodSeconds": 10},
  {"priority": 2000000000, "shutdownGracePeriodSeconds": 20}
]
```

Each group covers Pods from its priority up to the next group. Lower priorities run first, and each Pod's own termination grace period bounds its shutdown time. The priority configuration replaces the two legacy settings.

The node process uses `busctl` and `systemd-inhibit` on the system bus. Grant it permission to monitor logind and acquire a delay inhibitor. When the requested time exceeds logind's delay, the node writes `/etc/systemd/logind.conf.d/99-kubernetes-typescript.conf` and reloads logind. This requires permission to write the drop-in and reload the service. The node retries monitoring when logind becomes available.

Set `KUBERNETES_NODE_IPS` to a comma-separated list of node addresses to select
the advertised InternalIPs and DNS bind addresses. Provide at most one address per
IP family. The node discovers addresses from local interfaces when the setting is
omitted.

Set `KUBERNETES_NODE_DNS_CONFIG_MAP=kube-system/kube-dns` to load forwarding rules from a ConfigMap. Grant the node's API identity `get` access to that ConfigMap. The DNS server refreshes the configuration every 30 seconds and retains the last valid configuration during a refresh error. Stub domains use the most specific matching suffix. `upstreamNameservers` supplies up to three default resolver IPs.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: kube-dns
  namespace: kube-system
data:
  stubDomains: '{"consul.local":["10.150.0.1"]}'
  upstreamNameservers: '["192.0.2.53","192.0.2.54"]'
```

Set `KUBERNETES_NODE_DNS_POD_MODE` to `verified` to resolve Pod records against their current addresses, or `insecure` to resolve address-encoded names in existing namespaces. The default is `disabled`. Set `KUBERNETES_NODE_DNS_ENDPOINT_POD_NAMES=true` to use Pod names for headless Service endpoints without explicit hostnames. Forwarding retries alternate resolvers and uses TCP when a UDP response is truncated.

DNS forwarding accepts requests from current Pod IPs and optional trusted client CIDRs. Set `KUBERNETES_NODE_DNS_FORWARD_CIDRS` to a comma-separated list of CIDRs to authorize additional clients, including host-network workloads when needed. The node watches Pod addresses through the API and suspends Pod-based forwarding if that watch disconnects. The `system:dns` role grants Pod read access for this purpose. Cluster records remain available to clients on the DNS listener.

The node caches DNS responses for up to 30 seconds, using record TTLs and the SOA limit for negative answers. Set `KUBERNETES_NODE_DNS_CACHE_TTL_SECONDS` to choose a cap from 0 to 86400 seconds; 0 disables caching. Service, EndpointSlice, and enabled Pod record changes refresh the cluster cache immediately.

Upstream resolvers are selected randomly by default. Set `KUBERNETES_NODE_DNS_FORWARD_POLICY` to `random`, `round_robin`, or `sequential` to choose an order. The node checks a resolver after a network failure and prioritizes healthy resolvers while it recovers.

`KUBERNETES_NODE_SECCOMP_PROFILE_DIRECTORY` selects where the node resolves `seccompProfile.type: Localhost` profiles; the default is a `seccomp` directory beside the Pod data directory. Set `KUBERNETES_NODE_SECCOMP_DEFAULT=true` to apply `RuntimeDefault` to containers without an explicit Pod or container profile.

Runtime options include `KUBERNETES_RUNTIME_ENDPOINT`, `KUBERNETES_IMAGE_ENDPOINT`, `KUBERNETES_CLUSTER_DOMAIN`, `KUBERNETES_NODE_RESOLV_CONF`, `KUBERNETES_NODE_IMAGE_CREDENTIAL_PROVIDER_CONFIG_FILE`, `KUBERNETES_NODE_IMAGE_CREDENTIAL_PROVIDER_BIN_DIR`, `KUBERNETES_NODE_STATIC_POD_PATH` (a manifest file or directory), `KUBERNETES_NODE_STATIC_POD_URL`, `KUBERNETES_NODE_STATIC_POD_URL_HEADERS` (a JSON object of HTTP headers), `KUBERNETES_NODE_STATIC_POD_SYNC_INTERVAL_MS` (default `20000`), `KUBERNETES_NODE_MAX_PODS` (default `110`), `KUBERNETES_NODE_LEASE_DURATION_SECONDS` (default `40`), `KUBERNETES_NODE_LEASE_RENEW_INTERVAL_MS` (default `10000`), `KUBERNETES_NODE_STATUS_INTERVAL_MS` (default `10000`), `KUBERNETES_NODE_POD_RESYNC_INTERVAL_MS` (default `30000`), `KUBERNETES_NODE_STORAGE_CHECK_INTERVAL_MS` (default `10000`), `KUBERNETES_NODE_REQUEST_TIMEOUT_MS` (default `15000`), `KUBERNETES_NODE_RUNTIME_REQUEST_TIMEOUT_MS` (default `120000`), `KUBERNETES_NODE_POD_DATA_DIRECTORY`, `KUBERNETES_NODE_SECCOMP_PROFILE_DIRECTORY`, `KUBERNETES_NODE_SECCOMP_DEFAULT`, `KUBERNETES_NODE_CSI_PLUGIN_REGISTRATION_DIRECTORY`, `KUBERNETES_NODE_CSI_VOLUME_HEALTH` (default `false`), `KUBERNETES_NODE_STATS_ADDRESS` (default `127.0.0.1`), `KUBERNETES_NODE_STATS_PORT` (default `10250`), `KUBERNETES_NODE_STATS_TLS_CERT_FILE`, `KUBERNETES_NODE_STATS_TLS_KEY_FILE`, `KUBERNETES_NODE_STATS_BEARER_TOKEN`, and `KUBERNETES_NODE_EVICTION_HARD`.

The node accepts `runtimeRequestTimeout` in its KubeletConfiguration as a Go duration, such as `2m`. The runtime timeout environment variable takes precedence. An explicitly configured `KUBERNETES_NODE_REQUEST_TIMEOUT_MS` also sets the runtime timeout when a separate runtime value is absent. Image pulls follow request cancellation and accept an explicit deadline from callers.

CSI node plugins register through the kubelet plugin-registration protocol in `KUBERNETES_NODE_CSI_PLUGIN_REGISTRATION_DIRECTORY`, which defaults to `plugins_registry` beside the Pod data directory. The node resolves bound PVCs to CSI PVs, publishes inline ephemeral CSI volumes, stages and publishes filesystems, and calls `NodeExpandVolume` for PVCs whose resize state requires node expansion. It resolves `nodeExpandSecretRef`, sends the requested PV capacity and mount capability, records the completed capacity in PVC status, clears allocated resize resources, and publishes terminal resize failures as PVC conditions. The node maps block devices into containers through CRI, uses VolumeAttachment publish context when driver attachment is enabled, and unpublishes and unstages volumes during Pod cleanup. Per-Pod CSI mount state persists across node restarts; active Pods replay stage and publish during reconciliation, and resync cleans mounts for UIDs absent from the API and configured static Pod sources. `CSINode` entries and Node topology labels follow driver NodeGetInfo responses. Configure CSI node-driver-registrar to register its socket in this directory. `/stats/summary` reports node CPU, memory, and filesystem measurements, Pod and container runtime statistics from CRI, and CSI volume entries; `/metrics` publishes PVC gauges under `kubelet_volume_stats_*`. The node listener uses loopback address `127.0.0.1` and port `10250` by default. It serves `/stats/summary`, `/metrics`, and authenticated CRI-backed Pod `exec`, `attach`, and `portforward` streams. A non-loopback address uses the configured TLS certificate, key, and bearer token. Set `KUBERNETES_NODE_CSI_VOLUME_HEALTH=true` to poll drivers that advertise `GET_VOLUME_HEALTH` and publish their reports in `Pod.status.volumeHealth`.

The cluster manager reconciles CSI `VolumeAttachment` objects for bound CSI PersistentVolumes, calls `ControllerPublishVolume` and `ControllerUnpublishVolume` for configured drivers, and protects attached volumes until their attachments are removed. Set `KUBERNETES_CSI_CONTROLLER_ENDPOINTS` to a JSON object mapping CSI driver names to Unix socket paths, for example `{"csi.example.com":"/run/csi/controller.sock"}`. Drivers without a mapped endpoint publish their `VolumeAttachment` objects for a standard external-attacher to reconcile.

For StorageClasses whose `provisioner` matches a mapped CSI endpoint, the cluster manager provisions PVCs through `CreateVolume`, including requested capacity, access modes, filesystem or block mode, StorageClass parameters and secrets, and CSI topology constraints. `WaitForFirstConsumer` provisioning uses the scheduler's selected node. Created CSI PersistentVolumes record topology affinity and operation-specific Secret references. The configured manager owns provisioning for mapped drivers; standard external provisioners continue to handle drivers without a mapped endpoint. A `Delete` reclaim policy calls `DeleteVolume` after the claim is released and attachments are removed, while `Retain` preserves the backend volume for recovery.

`storage.k8s.io/v1` `VolumeAttributesClass` resources validate immutable driver and parameter definitions and protect classes referenced by PVCs or PVs. Binding matches a claim's class to a compatible PV and reports the applied class in PVC status. Dynamic CSI provisioning sends the class parameters as `CreateVolume.mutable_parameters`; bound claims reconcile class changes through `ControllerModifyVolume` when the driver advertises `MODIFY_VOLUME`. PVC status reports pending, in-progress, and infeasible changes, and retries safely recover interrupted requests. Configure `csi.storage.k8s.io/controller-modify-secret-name` and `csi.storage.k8s.io/controller-modify-secret-namespace` on the StorageClass to pass credentials; the provisioned PV retains the resolved references for future changes. ResourceQuota supports the `VolumeAttributesClass` scope across requested, applied, and in-progress claim classes. Quota-consuming creates and updates reserve calculated usage in the same storage transaction as the object write, using ResourceQuota resource-version checks for concurrent API servers.

For bound PVCs with a StorageClass that enables `allowVolumeExpansion`, the cluster manager follows the CSI driver's `ONLINE` or `OFFLINE` expansion capability. It calls `ControllerExpandVolume` when advertised, updates PV capacity, and hands required node work to the node agent through PVC resize status. ONLINE node-only drivers use the node expansion path; OFFLINE expansion waits until the volume is detached and unused. PVC resize recovery can lower a failed request while keeping it above the capacity recorded in PVC status.

For mapped CSI drivers, the cluster manager reconciles standard `snapshot.storage.k8s.io/v1` `VolumeSnapshotContent` resources through `CreateSnapshot`, `GetSnapshot` or `ListSnapshots`, and `DeleteSnapshot`. It resolves VolumeSnapshotClass parameters, snapshot readiness and size, and create, list, and deletion Secret references. PVCs that reference a `VolumeSnapshot` through `dataSource` or `dataSourceRef` restore through the bound content handle and CSI `CreateVolume` snapshot source. The provisioner checks the source driver's identity, readiness, restore size, and volume mode, and protects the source while creating the restored volume. Cross-namespace `dataSourceRef` uses require a matching Gateway API `ReferenceGrant` in the snapshot namespace.

Install the standard snapshot CRDs to enable the built-in common snapshot controller. It binds snapshots to content, selects the default class for the source CSI driver, protects source PVCs during creation, and coordinates `Delete` and `Retain` policies. Set `KUBERNETES_SNAPSHOT_COMMON_CONTROLLER=false` to use an external common snapshot controller. Install the Gateway API ReferenceGrant CRD for cross-namespace restores. The CSI content controller begins reconciling when the snapshot API resource is registered.

The [snapshot CRD manifests](upstream/external-snapshotter/v8.4.0/README.md) are included for installation with `kubectl apply -f upstream/external-snapshotter/v8.4.0/`. VolumeGroupSnapshot APIs use v1beta2 and are reconciled when `CSIVolumeGroupSnapshot=true` is set in `KUBERNETES_FEATURE_GATES`. The controller materializes CSI member handles as restore-ready VolumeSnapshots for both dynamically created and pre-provisioned group snapshots.

Node pressure defaults follow Kubernetes v1.37 hard thresholds: `memory.available: 100Mi`, `nodefs.available: 10%`, `nodefs.inodesFree: 5%`, `imagefs.available: 15%`, and `imagefs.inodesFree: 5%`. Set `KUBERNETES_NODE_EVICTION_HARD` to a JSON object to override individual thresholds; the supplied entries merge with these defaults. Add `pid.available` to enable PID based eviction. The node agent checks pressure every 10 seconds by default and evicts at most one pressure candidate per check. Memory candidates rank by request excess, priority, and usage above request; disk candidates rank by request excess, priority, and filesystem use above request. PID candidates rank by priority and process count.

Image garbage collection follows Kubernetes v1.37 defaults: it runs every five minutes, starts at 85% image filesystem use, targets 80%, and keeps newly detected images for at least two minutes. Before evicting a Pod for image filesystem pressure, the node agent attempts image cleanup and checks pressure again. Images referenced by nonterminal Pods or non-exited CRI containers, and images pinned by the runtime, stay available. Set `KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT`, `KUBERNETES_NODE_IMAGE_GC_LOW_THRESHOLD_PERCENT`, or `KUBERNETES_NODE_IMAGE_GC_MINIMUM_AGE_MS` to tune the policy.

Set `KUBERNETES_NODE_IMAGE_GC_MAXIMUM_AGE_MS` to collect unused images by age at any disk usage. The default is zero, which leaves age-based collection disabled. A configured maximum must exceed the minimum age. Age-based collection begins after the node service has been running for the configured duration.

Container lifecycle hooks support `exec`, `httpGet`, and `sleep` actions. `PostStart` hook failures stop and restart the container according to its restart policy; `PreStop` hooks run within the termination grace period and record warning Events on failure. The container's `lifecycle.stopSignal` value is passed to CRI and the effective runtime signal is reported in container status.

Image pulls read Pod `imagePullSecrets` in `kubernetes.io/dockerconfigjson` and legacy `kubernetes.io/dockercfg` formats. Registry host and path entries are matched to the requested image. Within each source, credentials are tried in specificity order through CRI, with Pod Secrets preceding exec-provider responses. Configure exec providers with a v1.37 `CredentialProviderConfig` and the two image credential provider options above. Matching executables receive a versioned request over stdin and return registry credentials over stdout; responses support image, registry, and global caching. Providers can request Pod-bound ServiceAccount tokens with `tokenAttributes` and selected ServiceAccount annotations.

The `KubeletEnsureSecretPulledImages` feature gate is enabled by default. The node records successful image pulls under `image_manager` beside the Pod data directory and verifies access to previously pulled images using Secret or ServiceAccount identities. The default `NeverVerifyPreloadedImages` policy permits images preloaded outside the node service. Set `KUBERNETES_NODE_IMAGE_PULL_CREDENTIALS_VERIFICATION_POLICY` to `AlwaysVerify`, `NeverVerify`, or `NeverVerifyAllowlistedImages` to select another policy. For the allowlisted policy, set `KUBERNETES_NODE_IMAGE_PULL_PRELOADED_IMAGES_ALLOW_LIST` to comma-separated repository names or prefixes ending in `/*`.

Image pulls run serially by default. Set `KUBERNETES_NODE_SERIALIZE_IMAGE_PULLS=false` to enable parallel pulls and optionally set `KUBERNETES_NODE_MAX_PARALLEL_IMAGE_PULLS` to limit concurrency. Setting a limit above one also enables parallel pulls when serialization is unspecified. The registry rate defaults to 5 pulls per second with a burst of 10. Configure it with `KUBERNETES_NODE_REGISTRY_PULL_QPS` and `KUBERNETES_NODE_REGISTRY_BURST`. A QPS of zero permits unlimited pulls. Failed pulls retry with exponential backoff from 10 seconds to 5 minutes.

Image volumes mount OCI image content read-only through a CRI runtime that supports image mounts. Set `spec.volumes[].image.reference` and optionally `pullPolicy`, then reference the volume in a container's `volumeMounts`. Image volumes support `subPath` and `subPathExpr` and use the same registry credentials and pull policies as containers. The `ImageVolumeWithDigest` feature gate enables image references in container volume-mount status.

Enable `RuntimeClassInImageCriApi` on nodes to pass the RuntimeClass handler to image operations. Image pull records and garbage collection then track each image and runtime handler together. The runtime must report the handler in image and container responses to distinguish its image stores.

The API server listens on 127.0.0.1:6443 by default and connects to etcd at http://127.0.0.1:2379. Set `ETCD_ENDPOINTS` to a comma-separated list of etcd client URLs, `ETCD_AUTH_TOKEN` for etcd authentication, and `KUBERNETES_STORAGE_PREFIX` to choose the key prefix. Set `KUBERNETES_API_BIND` and `KUBERNETES_API_PORT` to change the API address. Set `KUBERNETES_TLS_CERT_FILE` and `KUBERNETES_TLS_KEY_FILE` together to serve HTTPS. Pod streaming uses the Node's advertised kubelet endpoint (port `10250` by default) over HTTPS. Set `KUBERNETES_API_NODE_BEARER_TOKEN` to the same value as `KUBERNETES_NODE_STATS_BEARER_TOKEN`, `KUBERNETES_API_NODE_TLS_CA_FILE` to trust a private node certificate authority, and `KUBERNETES_API_NODE_PORT` to override the advertised port, `KUBERNETES_API_NODE_SCHEME` to select HTTP or HTTPS for the node listener, or `KUBERNETES_API_NODE_PREFERRED_ADDRESS_TYPES` to choose address order (default `Hostname,InternalDNS,InternalIP,ExternalDNS,ExternalIP`). The API server authenticates and authorizes each `pods/exec`, `pods/attach`, and `pods/portforward` request before forwarding its WebSocket or SPDY upgrade. The node passes SPDY streams through, translates remote-command V5 WebSocket channels to CRI SPDY streams, and tunnels SPDY/3.1 port-forward sessions through WebSockets.

The scheduler and controller manager use separate `coordination.k8s.io/v1` Lease locks in `kube-system`, with leader election enabled by default. Each API server remains available while its scheduler and controllers run only on the current leader. The defaults match Kubernetes v1.37: a 15-second lease duration, a 10-second renewal deadline, and a 2-second retry interval. Set `KUBERNETES_LEADER_ELECTION=false` to run as a single reconciler without Lease coordination. `KUBERNETES_LEADER_ELECTION_NAMESPACE`, `KUBERNETES_LEADER_ELECTION_LEASE_DURATION_SECONDS`, `KUBERNETES_LEADER_ELECTION_RENEW_DEADLINE_SECONDS`, and `KUBERNETES_LEADER_ELECTION_RETRY_PERIOD_SECONDS` tune the locks. The process identity is generated from its host, process ID, and a unique ID; when setting `KUBERNETES_LEADER_ELECTION_IDENTITY`, use a distinct value for each replica.

For version aware leader selection, enable the feature gate and the LeaseCandidate API as described in the [coordinated leader election guide](docs/coordinated-leader-election.md).

The [Pod garbage collection guide](docs/pod-garbage-collection.md) describes cleanup rules and the terminal Pod threshold.

The [EndpointSlice mirroring guide](docs/endpoint-slice-mirroring.md) describes discovery for Services without selectors.

The scheduler and controller manager serve HTTPS health and metrics endpoints on `127.0.0.1:10259` and `127.0.0.1:10257`. The `/healthz` and `/readyz` checks include `leaderElection` when election is enabled; standby instances remain healthy. `/metrics` exposes the lease status and slow path counter. Requests use the cluster's authentication and RBAC rules. Set `KUBERNETES_COMPONENT_BIND`, `KUBERNETES_SCHEDULER_SECURE_PORT`, or `KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT` to change the listeners; port `0` disables a listener. Set `KUBERNETES_COMPONENT_TLS_CERT_FILE` and `KUBERNETES_COMPONENT_TLS_KEY_FILE` together to supply a certificate. The listeners otherwise use the API server's TLS pair or generate an in-memory certificate when no pair is configured.

Lease acquisition and release of leadership produce `LeaderElection` Events on the Lease. If renewal reaches its deadline, the component stops its work and waits for it to finish before attempting another election. The API server continues serving during this recovery.

API Priority and Fairness starts with the Kubernetes v1.37 FlowSchema and PriorityLevelConfiguration defaults and follows changes through storage watches. Requests are classified after authentication, limited priority levels share a default allocation budget of 600 seats, and excess requests use bounded shuffle-sharded queues with fair flow rotation. Each priority level admits requests against its current seat limit. FlowSchema `Dangling` conditions report whether the referenced priority level exists. Queue overflow returns `429` with `Retry-After`; responses include the matched FlowSchema and priority-level UID headers. Watches release their execution seat after their initial state is sent. Set `KUBERNETES_APF_MAX_REQUESTS_INFLIGHT` (default `400`) and `KUBERNETES_APF_MAX_MUTATING_REQUESTS_INFLIGHT` (default `200`) to change the allocation budget. Each accepts zero when their sum is positive. Set `KUBERNETES_APF_QUEUE_WAIT_MS` (default `60000`) to set the maximum queue wait.

Graceful API shutdown marks `/readyz` unavailable immediately and waits `KUBERNETES_SHUTDOWN_DELAY_MS` (default `0`) for traffic managers to observe readiness. Set `KUBERNETES_SHUTDOWN_SEND_RETRY_AFTER=true` to keep the listener available while ordinary requests drain; new requests receive `429` with `Retry-After: 1` and `Connection: close`. This opt-in setting defaults to `false`. Existing watches receive `KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS` milliseconds to finish (default `60000`), bounded by `KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS` (default `30000`). The server closes remaining connections when the grace deadline expires.

Etcd object values support the upstream `apiserver.config.k8s.io/v1` resource-scoped encryption format. Set `KUBERNETES_ENCRYPTION_PROVIDER_CONFIG_FILE` to an `EncryptionConfiguration` YAML file to choose ordered `identity`, `aesgcm`, and KMS v2 providers by resource and API group. AES-GCM keys use the upstream 16, 24, or 32-byte sizes, and Unix-socket KMS v2 providers accept both `v2` and `v2beta1` protocol labels. The first provider handles writes; later providers remain available for reading during key rotation. KMS seed status is checked at startup and refreshed every minute, with 10-second retries during provider recovery.

For example, this configuration encrypts Secrets through KMS v2 and keeps identity available for existing plaintext values during migration:

```yaml
apiVersion: apiserver.config.k8s.io/v1
kind: EncryptionConfiguration
resources:
  - resources:
      - secrets
    providers:
      - kms:
          apiVersion: v2
          name: primary
          endpoint: unix:///var/run/kmsplugin.sock
      - identity: {}
```

The existing local AES-256-GCM key-file configuration remains available for simple deployments and migration. Set `KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE` to a JSON key file such as `{"id":"primary-2026","key":"<base64-encoded-32-byte-key>"}`; `openssl rand -base64 32` generates the key value. List previous key files in `KUBERNETES_STORAGE_ENCRYPTION_KEY_FILES` while rotating keys. When an encryption provider configuration is present, these local keys remain available to read existing values while the selected resource providers write new values. Each ciphertext is bound to its etcd key.

Set `KUBERNETES_API_TOKEN` to create a cluster-administrator bearer credential. `KUBERNETES_TOKEN_AUTH_FILE` loads user, UID, and group identities from a token CSV, and `KUBERNETES_CLIENT_CA_FILE` enables X.509 client-certificate identities. RBAC roles and bindings authorize authenticated identities, and role writes enforce permission-escalation checks. For isolated development, select process-local storage with `KUBERNETES_STORAGE_BACKEND=memory`.

Configure `KUBERNETES_REQUESTHEADER_CLIENT_CA_FILE` to authenticate an aggregation proxy against its dedicated certificate authority and accept the configured remote identity headers. By default, the API reads `x-remote-user`, `x-remote-group`, and `x-remote-extra-` headers. Set `KUBERNETES_REQUESTHEADER_ALLOWED_NAMES` to limit trusted proxy certificate common names, or set `KUBERNETES_REQUESTHEADER_USERNAME_HEADERS`, `KUBERNETES_REQUESTHEADER_GROUP_HEADERS`, and `KUBERNETES_REQUESTHEADER_EXTRA_HEADER_PREFIXES` to choose other headers. Set `KUBERNETES_REQUESTHEADER_UID_HEADERS` to accept the standard `x-remote-uid` identity header. When the client CA and request-header CA bundles contain the same certificate, configure an allowed proxy common name. Configured identity headers are cleared after authentication, and the resulting username, UID, groups, and extra attributes are used for RBAC and request reviews.

Set `KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CONFIG_FILE` to a kubeconfig that selects the remote TokenReview service and its TLS settings. The selected user can provide a bearer token, a rotating token file, basic credentials, a client certificate and key, or an exec credential plugin. Exec plugins receive `KUBERNETES_EXEC_INFO`, refresh credentials at expiry, and refresh after an HTTP 401 response. Set `KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_VERSION` to `v1` or `v1beta1` (default `v1beta1`), `KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CACHE_TTL_MS` to tune decision caching (default 120000; `0` disables it), and `KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_TIMEOUT_MS` to tune the call timeout (default 10000). The API audience list is sent to the webhook and validated against returned audiences; returned user UID, groups, and extra attributes flow into request identity reviews.

Set `KUBERNETES_AUTHENTICATION_CONFIG_FILE` to load an `apiserver.config.k8s.io/v1` `AuthenticationConfiguration`. JWT issuers use HTTPS discovery and rotating JWKS, configured audiences, trusted certificate authorities, and CEL claim and user validation. Username, group, UID, and extra attributes can be mapped from token claims or CEL expressions. Distributed group claims are fetched from their OIDC claim-source endpoint, and the returned JWT is verified against its issuer keys and configured audiences. `KUBERNETES_EGRESS_SELECTOR_CONFIG_FILE` loads an `apiserver.k8s.io/v1beta1` `EgressSelectorConfiguration`; set an issuer's `egressSelectorType` to `controlplane` or `cluster` to route its discovery, JWKS, and distributed-claim requests through that selector. The selector supports Direct, HTTP CONNECT over TCP or a Unix socket, and gRPC over a Unix socket. HTTP CONNECT TCP transports support TLS client authentication and a custom CA bundle. Valid JWT issuer changes reload from the authentication file automatically; anonymous request settings are applied at startup. For example:

```yaml
apiVersion: apiserver.config.k8s.io/v1
kind: AuthenticationConfiguration
jwt:
  - issuer:
      url: https://id.example.com
      audiences:
        - kubernetes
    claimMappings:
      username:
        claim: sub
        prefix: "id.example.com:"
      groups:
        claim: groups
        prefix: ""
    claimValidationRules:
      - claim: tenant
        requiredValue: platform
anonymous:
  enabled: true
  conditions:
    - path: /healthz
```

An OIDC issuer can select a configured egress path:

```yaml
apiVersion: apiserver.config.k8s.io/v1
kind: AuthenticationConfiguration
jwt:
  - issuer:
      url: https://id.example.com
      audiences: [kubernetes]
      egressSelectorType: cluster
    claimMappings:
      username:
        claim: sub
```

```yaml
apiVersion: apiserver.k8s.io/v1beta1
kind: EgressSelectorConfiguration
egressSelections:
  - name: cluster
    connection:
      proxyProtocol: HTTPConnect
      transport:
        uds:
          udsName: /var/run/kubernetes/konnectivity-server/konnectivity-server.socket
```

Enable API auditing with `KUBERNETES_AUDIT_POLICY_FILE` and at least one output: set `KUBERNETES_AUDIT_LOG_PATH` for newline-delimited JSON files or `KUBERNETES_AUDIT_WEBHOOK_CONFIG_FILE` for a kubeconfig-backed webhook. The policy follows `audit.k8s.io/v1` first-match rules and selects metadata, request, or request-response event detail and stages. Auditing is off until a policy and output are configured. Log files rotate at 100 MiB with 10 backups by default; `KUBERNETES_AUDIT_LOG_MAX_SIZE_BYTES` and `KUBERNETES_AUDIT_LOG_MAX_BACKUPS` tune rotation. Webhook batches default to 400 events, a 10,000-event buffer, and 30 seconds maximum wait; `KUBERNETES_AUDIT_WEBHOOK_BATCH_SIZE`, `KUBERNETES_AUDIT_WEBHOOK_BUFFER_SIZE`, `KUBERNETES_AUDIT_WEBHOOK_MAX_WAIT_MS`, `KUBERNETES_AUDIT_WEBHOOK_TIMEOUT_MS`, and `KUBERNETES_AUDIT_WEBHOOK_INITIAL_BACKOFF_MS` tune delivery.

ServiceAccount admission mounts a projected API credential volume by default. Set `automountServiceAccountToken: false` on a Pod or ServiceAccount to control mounting. The Pod setting takes precedence. Admission also copies the ServiceAccount's image pull secrets when the Pod has none. Configure `KUBERNETES_ROOT_CA_FILE` with the PEM CA bundle used to verify the API server. The root CA publisher maintains the `kube-root-ca.crt` ConfigMap in each active namespace. Configure the signing key and issuer below to issue the projected tokens.

Enable ServiceAccount JWTs with `KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE` and `KUBERNETES_SERVICE_ACCOUNT_ISSUER`. Set `KUBERNETES_API_AUDIENCES` to a comma-separated audience list; when omitted, the issuer is used as the API audience. `KUBERNETES_SERVICE_ACCOUNT_KEY_FILES` accepts additional comma-separated public verification keys for rotation. `KUBERNETES_SERVICE_ACCOUNT_MAX_TOKEN_EXPIRATION_SECONDS` sets the issuance ceiling, and `KUBERNETES_SERVICE_ACCOUNT_JWKS_URI` publishes an alternate JWKS location in OpenID discovery. The API serves discovery metadata at `/.well-known/openid-configuration` and public keys at `/openid/v1/jwks`.

Explicitly created Secrets of type `kubernetes.io/service-account-token` can reference a ServiceAccount through the `kubernetes.io/service-account.name` annotation. The token controller fills their token, namespace, and configured CA bundle. The API tracks legacy token usage, and the cleanup controller evaluates unused automatically referenced tokens after the tracking period. Projected tokens remain the default for Pods.

## Current implementation

The Service endpoint controller processes up to five Services concurrently by
default. Set `KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS` to a value from 1
through 50 to tune the worker count. Updates for the same Service remain
ordered, and a retry for one Service leaves other Services available to workers.

PriorityClass admission validates user-defined and system-critical classes, enforces default-class uniqueness and immutable values, and resolves each Pod's priority and preemption policy. The scheduler selects pending Pods by descending priority, with creation time breaking ties. When a Pod cannot fit, it can preempt a minimal set of lower-priority Pods, prefers candidates with fewer PodDisruptionBudget violations, nominates the selected node, and honors victim termination grace periods. PDBs guide candidate preference while preemption remains available when a budget cannot be met.

The node agent registers a worker, maintains its coordination Lease and reported status, watches assigned Pods, and drives their CRI sandbox and container lifecycle. Static Pods load from YAML or JSON files and a YAML or JSON HTTP manifest, keep a stable local runtime identity, and publish mirror Pods owned by their Node. Mirror deletion leaves the local Pod running while the next source sync restores its API representation. The agent runs ordinary init containers in order, supports restartable init containers as sidecars, applies container restart backoff, evaluates exec, HTTP, TCP, and gRPC startup, readiness, and liveness probes, and reports Pod conditions and container states. Pod ephemeral containers are added through the v1.37 `ephemeralcontainers` subresource, validated as append-only entries, started through CRI before init processing, and reported in their own status list. `targetContainerName` connects an ephemeral container to the target container's CRI PID namespace. Per-container restart policies and ordered exit-code rules control container restarts. The `RestartAllContainers` action restarts init and application containers while preserving the Pod sandbox, IP, and prepared volumes. Pod-local storage includes `emptyDir`, `hostPath`, ConfigMap, Secret, Downward API, and projected volumes, with atomic projection updates, ServiceAccount token rotation, environment references, command and argument expansion, `subPath`, and mount propagation. A 10-second node-local check measures CRI writable layers, container logs, and local volumes, enforcing container and Pod ephemeral-storage limits plus disk-backed `emptyDir.sizeLimit` through standard Pod eviction status and warning events. Node status reports memory, disk, inode, and configured PID pressure; hard pressure checks use node and runtime filesystems, populate ephemeral-storage capacity and allocatable, and rank one eviction candidate per check. Set `KUBERNETES_NODE_STORAGE_CHECK_INTERVAL_MS` to adjust the check interval. CRI sandbox addresses feed Pod IP status and Downward API projections. The generic CRI v1 client provides typed sandbox, container, status, image, storage-statistics, and synchronous exec operations, with a cached v1 compatibility handshake, bounded and cancellable calls, and independently configurable endpoints. Image pulls resolve Pod registry Secrets and configured exec providers through CRI. The node agent discovers CSI node plugins, records their node IDs and topology, resolves PVC-backed and inline ephemeral CSI volumes, stages and publishes them through the CSI v1 Node service, maps block volumes to CRI devices, and unpublishes and unstages them before Pod data cleanup. CSI mount records persist per Pod, active Pods replay stage and publish during reconciliation after restart, and resync cleans mounts for UIDs absent from the API and configured static Pod sources. The control plane assigns the newest default StorageClass to claims and binds compatible static PersistentVolumes to Immediate claims by class, capacity, access modes, selectors, and volume mode, recording both sides of the binding. The scheduler checks persistent-volume node affinity, selects topology-compatible static volumes for WaitForFirstConsumer claims, prebinds each selected volume, and publishes the selected-node annotation for external dynamic provisioners. CSI drivers that opt into capacity scheduling are filtered through matching CSIStorageCapacity records and StorageClass allowedTopologies. Scheduler resource fit accounts for restartable init-container sidecars, Pod-level CPU, memory, and hugepage requests, Pod overhead, and Node Pod-slot capacity. The scheduler scores preferred node affinity and `PreferNoSchedule` taints with upstream default weights of 2 and 3, alongside resource-fit weight 1. Explicit topology spread constraints filter `DoNotSchedule` skew and score `ScheduleAnyway` rules, honoring `minDomains`, `matchLabelKeys`, and node affinity and taint inclusion policies. Pods without explicit spread constraints use the default scheduler's hostname (`maxSkew: 3`) and zone (`maxSkew: 5`) rules with selectors derived from matching Services and supported controller owners. Inter-pod affinity filters required co-location and anti-affinity across topology domains, enforces symmetric hard anti-affinity, allows the first Pod in a self-affine group, and scores preferred rules with upstream default weights. Namespace selectors and `matchLabelKeys` and `mismatchLabelKeys` use live Namespace and Pod labels. The scheduler filters host-port collisions across assigned Pods using protocol and host IP, accounts for host-network port defaults, and reserves ports from restartable init-container sidecars.

The Service control plane allocates ClusterIPs, dual-stack addresses, NodePorts, and LoadBalancer health-check ports with restart-safe transactional reservations. Ready ServiceCIDRs supply ClusterIPs, and IPAddress objects record their owners. The [Service address guide](docs/service-cidr-allocation.md) covers configuration and range cleanup. The endpoint controller watches Services, Pods, and Nodes and reconciles selector-based Services into core `Endpoints` and `EndpointSlices`, including named target-port resolution, per-family Pod addresses, readiness and termination conditions, and Pod hostname and node-zone metadata.

Run the Windows Service proxy from an elevated PowerShell session with Node.js and Windows PowerShell available:

```powershell
$env:KUBERNETES_API_SERVER = "https://api.example.test:6443"
$env:KUBERNETES_NODE_NAME = "worker-1"
$env:KUBERNETES_SERVICE_PROXY_API_TOKEN = "read-only proxy token"
$env:KUBERNETES_SERVICE_PROXY_WINDOWS_NETWORK = "cluster-network"
npm run start:proxy
```

Windows selects `kernelspace` by default. The network name can also be supplied through `KUBE_NETWORK`. For an overlay network, set `KUBERNETES_SERVICE_PROXY_WINDOWS_SOURCE_VIP` to the configured source VIP. Set `KUBERNETES_SERVICE_PROXY_WINDOWS_DSR=true` to enable direct server return for ClusterIP traffic. The proxy reuses CNI-owned local endpoints and manages its own remote endpoints and HCN load balancers. HCN NodePorts listen on node addresses. The proxy omits ingress VIPs for Services with `loadBalancerSourceRanges` and reports the configuration. HCN requires a common backend port for each Service port, so Services with differing resolved backend ports are reported and omitted.

To run the Windows HCN integration test, set `KUBERNETES_TEST_HCN_NETWORK` to an isolated L2Bridge test network and provide `KUBERNETES_TEST_HCN_VIP` and `KUBERNETES_TEST_HCN_ENDPOINT` from that test environment. Run `npm test` from an elevated session. The test creates and removes its own HCN resources.

Run the Linux Service proxy on each worker after building the project:

```sh
KUBERNETES_API_SERVER=https://api.example.test:6443 \
KUBERNETES_NODE_NAME=worker-1 \
KUBERNETES_SERVICE_PROXY_API_TOKEN='read-only proxy token' \
npm run start:proxy
```

The proxy watches Services, `discovery.k8s.io/v1` EndpointSlices, and its Node, then programs IPv4 and IPv6 rules for ClusterIP, NodePort, ExternalIP, and LoadBalancer ingress addresses. It balances ready endpoints, supports `ClientIP` affinity and internal and external traffic policies, and uses local serving endpoints during external-policy termination. EndpointSlice topology hints and `PreferSameZone` traffic distribution select same-zone endpoints when node and endpoint topology is available, with a cluster-wide fallback when hints are incomplete. LoadBalancer source ranges filter LoadBalancer VIP traffic; NodePort traffic can be limited to configured destination CIDRs. For LoadBalancer Services using `externalTrafficPolicy: Local`, the proxy serves each `healthCheckNodePort` over HTTP at `/healthz`, returning success when local ready endpoints and proxy synchronization are healthy. Set `KUBERNETES_SERVICE_PROXY_NODE_PORT_ADDRESSES` to a comma-separated CIDR list to restrict NodePort and health-check listeners; when unset, `iptables` matches all local node addresses and `nftables` uses the Node primary addresses. The API bootstrap provides the read-only `system:node-proxier` ClusterRole, including access to Node topology; bind it to the proxy user or ServiceAccount with a ClusterRoleBinding. The node provides the selected Linux networking tools and `CAP_NET_ADMIN`. `KUBERNETES_SERVICE_PROXY_MODE` selects `iptables` (the default), `nftables`, or `ipvs`; `KUBERNETES_SERVICE_PROXY_MIN_SYNC_PERIOD_MS` coalesces endpoint updates (default `1000`), and `KUBERNETES_SERVICE_PROXY_SYNC_INTERVAL_MS` sets its periodic reconciliation interval (default `30000`). `KUBERNETES_SERVICE_PROXY_REQUEST_TIMEOUT_MS` configures API request timeouts. The `KUBERNETES_SERVICE_PROXY_IPTABLES`, `KUBERNETES_SERVICE_PROXY_IPTABLES_SAVE`, `KUBERNETES_SERVICE_PROXY_IPTABLES_RESTORE`, and matching `KUBERNETES_SERVICE_PROXY_IP6TABLES*` variables select the host command paths. `KUBERNETES_SERVICE_PROXY_NFT` selects the nft binary. The nftables backend uses kernel 5.13 or newer and nft 1.0.0 or newer, with non-loopback NodePort addresses and persistent session-affinity sets.

The node agent enforces `networking.k8s.io/v1` NetworkPolicies on Linux. It watches NetworkPolicies, Namespaces, and Pods, resolves label selectors and named ports, and applies dual-stack ingress and egress rules before starting Pod containers. The configured CNI path should send Pod packets through host netfilter hooks. Embedders can pass a CNI-specific backend through `NodeAgentOptions.networkPolicyBackend`.

The default backend uses `iptables-save`, `iptables-restore`, and their IPv6 equivalents. Set `KUBERNETES_NETWORK_POLICY_MODE=nftables` to use native nftables. Both backends require `CAP_NET_ADMIN`. Set `KUBERNETES_NETWORK_POLICY_IPTABLES_SAVE`, `KUBERNETES_NETWORK_POLICY_IPTABLES_RESTORE`, `KUBERNETES_NETWORK_POLICY_IP6TABLES_SAVE`, `KUBERNETES_NETWORK_POLICY_IP6TABLES_RESTORE`, or `KUBERNETES_NETWORK_POLICY_NFT` to select command paths. When the backend changes, the node installs the new rules before removing its previous rules.

The shared replica controller manages `apps/v1` ReplicaSets and `core/v1` ReplicationControllers. It claims matching orphan Pods, releases Pods that no longer match a selector, scales owned Pods to the desired replica count, honors Pod finalizers during cleanup, and reports observed, fully labeled, ready, available, and terminating replica status.

Deployments, ReplicaSets, ReplicationControllers, StatefulSets, and custom resources configured with scale paths expose scale subresources. Scale reads return desired and observed replica counts and the workload selector; writes change only the desired count and use the normal resource-version, admission, and quota flow. Discovery and generated OpenAPI v2 and v3 documents describe the scale endpoints.

The read-only `metrics.k8s.io/v1` and `v1beta1` APIs serve `NodeMetrics` and `PodMetrics` from CRI CPU samples and memory working sets. The API server reads authenticated `/stats/summary` data from node agents and publishes both resources through discovery and OpenAPI v2 and v3. Set `KUBERNETES_NODE_STATS_ADDRESS` to a control-plane reachable interface, configure the node stats TLS certificate, key, and bearer token, and provide the matching API server bearer token and trusted CA through the `KUBERNETES_API_NODE_*` settings.

The `autoscaling/v2` controller scales registered targets from Resource and ContainerResource Pod metrics, and uses registered `custom.metrics.k8s.io` and `external.metrics.k8s.io` APIService providers for Pods, Object, and External metric sources. It resolves scale subresources from built-in, custom, and aggregated APIs, retries conflicting updates, and reads selectors from the scale response for aggregated targets. It combines usable metric recommendations, applies replica bounds and the default utilization tolerance, publishes HPA metric status, stabilizes recommendations, and enforces configured scaling policies.

CPU scaling follows the Kubernetes readiness rules: the initial five minute period accepts samples only after a full metric window has elapsed since the Ready transition. The initial readiness delay defaults to 30 seconds. Other resource metrics use running Pod samples independently of readiness. Missing samples and unready Pods are included conservatively when calculating scale changes. Utilization uses container requests or, when `PodLevelResources` is enabled, supported Pod level requests.

Object and External `Value` targets use the count of running, ready Pods. The controller can scale using available metrics when another source fails, and holds a scale down while a source is unavailable. `HPAScaleToZero` is enabled by default at feature gate version 1.37. With the gate enabled, the `ScaledToZero` condition allows the controller to resume a workload it scaled to zero.

The `scaleUp.tolerance` and `scaleDown.tolerance` fields in HPA behavior set the respective metric tolerances. Each defaults to the cluster tolerance of 10%. `HPAConfigurableTolerance` is enabled and locked at feature gate version 1.37.

The controller keeps recommendation and scaling event history in memory, keyed by HPA identity. It seeds stabilization with the target’s current replica count after startup and applies each configured policy over its period. Changes to the HPA’s replica bounds take effect directly.


The API defaults and validates HPA metric targets, replica bounds, and scaling policies. The controller reports ambiguous selectors through the `ScalingActive` condition and retries conflicting scale updates with the latest target version.

The controller publishes core/v1 Events for scale changes, target and metric failures, selector errors, and status updates. Repeated Events share a count; similar messages are grouped and each object has a rate limit.

The core/v1 and events.k8s.io/v1 Event APIs share storage. Event references, messages, reporting components, and legacy timestamps are converted between the two representations.

Event writes apply the Kubernetes rules for legacy and current Events. The current API validates event times, series, reporting fields, and immutable fields on updates.

Events expire one hour after their last write by default. Set `KUBERNETES_API_EVENT_TTL_SECONDS` to change the retention period in seconds, or to `0` to retain Events indefinitely. Expiration produces deletion notifications for watchers.

### Workload scheduling

Set `KUBERNETES_FEATURE_GATES` on each control-plane instance to configure the supported gates with Kubernetes names. For example, `GenericWorkload=true,TopologyAwareWorkloadScheduling=true,CompositePodGroup=true` enables hierarchical scheduling. `AllAlpha` and `AllBeta` select defaults for the corresponding stages, and individual settings take precedence. The existing environment variables below remain available. Conflicting settings fail at startup.

Set `StatefulSetRecreateStrategy=true` in `KUBERNETES_FEATURE_GATES` to enable `Recreate` updates for StatefulSets. The gate is available at feature gate version `1.37` and defaults to `false`, matching Kubernetes v1.37.

To serve the workload APIs, also set `KUBERNETES_RUNTIME_CONFIG=scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true` for hierarchical scheduling. Enable the beta version alone for basic and gang scheduling.

`KUBERNETES_FEATURE_GATE_VERSION` selects the gate lifecycle table for `1.35`, `1.36`, or `1.37` and defaults to `1.37`. This setting applies to gate evaluation. The served API baseline remains v1.37. Gates unavailable at the selected version and missing dependencies are reported at startup.

Set `KUBERNETES_GENERIC_WORKLOAD=true` on each control-plane instance to enable group scheduling. Serve the Workload and PodGroup APIs with `KUBERNETES_RUNTIME_CONFIG=scheduling.k8s.io/v1beta1=true`. The feature gate defaults to `false`, following Kubernetes v1.37.

Pods can reference a PodGroup through `spec.schedulingGroup.podGroupName`. A `basic` policy schedules members on a best-effort basis. A `gang` policy with `minCount` places the required number of members together, accounting for node resources, affinity, ports, volumes, and device claims. The scheduler publishes the `PodGroupInitiallyScheduled` condition and uses group priorities and disruption modes during preemption. The minimum count can be adjusted as the workload grows or shrinks.

Set `KUBERNETES_TOPOLOGY_AWARE_WORKLOAD_SCHEDULING=true` to enable `spec.schedulingConstraints.topology` for groups and templates. Each constraint names a node label key, such as `topology.kubernetes.io/zone`. Members share one label value, including when a group scales up.

Set `KUBERNETES_COMPOSITE_POD_GROUP=true` to enable hierarchical groups through `scheduling.k8s.io/v1alpha3`. Composite groups reference their parent with `spec.parentCompositePodGroupName` and use `gang.minGroupCount` to specify the number of child groups required together. Leaf PodGroups reference the parent and share the same workload, priority, and preemption policy. Topology constraints can be combined across levels. Both options require `KUBERNETES_GENERIC_WORKLOAD=true`, and composite groups also require topology-aware scheduling. All three default to `false`.

Group protection finalizers retain PodGroups while referenced Pods remain active and retain composite groups while child groups exist. The controller manager removes these finalizers as the references finish or are deleted.

The supported versions of mutating admission policies, scheduling resources, lease candidates, and dynamic resource allocation APIs share their respective collections. Device requests and slices submitted through `resource.k8s.io/v1beta1` are converted to the v1 representation for scheduling.

The owner-reference garbage collector watches built-in and custom resources, validates owner identity by API type, namespace, and UID, and cascades deletion across dependent objects. Delete requests support `Background`, `Foreground`, and `Orphan` propagation; foreground deletion honors `blockOwnerDeletion`, while orphan deletion removes the selected owner's references and internal deletion releases Service allocations and cleans up CRD objects.

Namespace creation adds the `kubernetes` finalizer and starts in the `Active` phase. Deletion begins with Pods, followed by namespaced content in local and aggregated APIs. Pods use their configured grace periods, and the controller waits for content finalizers and successful discovery before releasing the namespace finalizer. Namespace status reports the standard discovery, group-version parsing, content deletion, remaining-content, and remaining-finalizer conditions, with deletion errors collected for retry. The `namespaces/finalize` subresource lets namespace finalizers be updated independently.

ResourceQuota status reflects each quota's hard limits and observed use. API creates and updates are checked against namespace quotas for built-in and custom resource counts, Pod CPU, memory, ephemeral storage and hugepages, PVC storage requests globally and by StorageClass, Service NodePort and LoadBalancer use, and DRA device requests by DeviceClass and extended-resource name. DRA `ExactCount`, `All`, and `FirstAvailable` requests contribute their conservative requested-device totals, while generated Pod claims are deduplicated against the Pod's extended-resource requests. Claims without an explicit StorageClass are accounted against the active default class. Pod quota scopes and priority-class selectors are evaluated during usage accounting.

Quota accounting identifies built-in resources by API group and resource name. VolumeAttributesClass selectors consider the requested, current, and target classes during a transition.

ResourceClaimTemplates are materialized for Pods and PodGroups. The controller copies template metadata and device requests into generated ResourceClaims, sets their owner references and claim-name annotations, and records generated names in Pod and PodGroup status. Matching PodGroup claims share the generated group claim.

The default scheduler allocates ResourceClaims from complete ResourceSlice pools using DeviceClass and request CEL selectors. It supports `ExactCount`, `All`, ordered `FirstAvailable` requests, and claim `matchAttribute` and `distinctAttribute` constraints across requests; it searches all of a Pod's claims jointly, revising earlier device choices when needed to satisfy later claims. Shareable devices honor capacity requests, request-policy defaults, `validValues`, and `validRange` rounding with exact quantity arithmetic. Capacity use and shared-counter use are tracked across existing and pending allocations, and allocation results record each share's `shareID` and `consumedCapacity` before Pod binding.

ResourceClaim and ResourceClaimTemplate capacity requests are validated as non-negative quantities. ResourceSlices validate device capacities and consumable-capacity policies, including defaults, allowed values and ranges, capacity bounds, and step alignment across the v1, v1beta1, and v1beta2 APIs.

Pod requests for DeviceClass extended resources, including implicit `deviceclass.resource.kubernetes.io/<class>` names, use device-plugin capacity when a node advertises the resource and DRA allocation when it does not. The scheduler creates and reserves a Pod-owned ResourceClaim and records container-to-request mappings in Pod status before binding.

Node agents discover registered DRA drivers through the kubelet plugin directory and support the v1 and v1beta1 NodePrepareResources APIs. They verify claim allocation and reservations, prepare resources before creating the Pod sandbox, persist prepared claim state across restarts, route request-specific CDI device IDs into CRI container creation, and unprepare shared claims after their last Pod stops.

LimitRange applies container request and limit defaults to new Pods, then checks per-container and per-Pod minimums, maximums, and limit-to-request ratios. PVC requests are checked against namespace storage bounds. API requests and controller-created objects use the same admission rules.

The policy/v1 PodDisruptionBudget controller calculates scale-aware expected Pod counts, healthy replicas, disruption allowances, and pending eviction accounting. The `pods/eviction` endpoint applies matching budgets, supports unhealthy Pod eviction policy, records `DisruptionTarget`, and honors dry-run and deletion preconditions. Scheduled Pods remain stored through their configured termination grace period; unscheduled and terminal Pods complete deletion immediately, and pending deletions resume after server restart. Workload controllers use the same deletion handling for Pod replacements, scale-downs, and cleanup.

The Deployment controller manages `apps/v1` rollouts through ReplicaSets. It supports RollingUpdate surge and availability limits, Recreate sequencing, pause and resume, revision annotations and rollback targets, progress deadlines, availability status, and revision-history cleanup.

The DaemonSet controller evaluates node selectors, required node affinity, and taints, then places one node-bound Pod where the DaemonSet should run. It supports `RollingUpdate` and `OnDelete`, availability and surge limits, ControllerRevision history, and per-node status.

The StatefulSet controller assigns stable Pod names and ordinals, creates matching persistent volume claims, and reconciles ordered or parallel scaling. It supports rolling partitions, `maxUnavailable`, `OnDelete` updates, and gated `Recreate` updates that wait for old Pods to terminate before creating replacements. It also manages ControllerRevision history, min-ready availability, and PVC retention through owner references. `MaxUnavailableStatefulSet` is enabled by default at version 1.37 and controls the rolling update budget.

The `batch/v1` Job controller runs indexed and non-indexed completions with parallelism, backoff, per-index retries, Pod failure and success policies, active deadlines, suspension, terminal status, and TTL cleanup. It records terminated Pod UIDs before releasing their tracking finalizers, carries retry counts into replacement Pods, and supports external controllers through the immutable `managedBy` field. Indexed ranges use compact interval storage. The CronJob controller parses standard five-field schedules and macros, honors IANA time zones, starting deadlines, `Allow`/`Forbid`/`Replace` concurrency, missed schedules, active and success status, and successful or failed Job history limits. CronJob-created Jobs carry deterministic schedule names and the scheduled-time annotation.

The current slice serves discovery, upstream OpenAPI v2, and hash-addressed OpenAPI v3 documents for each built-in group/version and active CRD, with generic object lifecycle operations through revisioned storage. It includes API Priority and Fairness with v1.37 FlowSchema classification, limited and exempt priority levels, concurrency seats, fair shuffle-sharded queues, APF response headers, watch-seat release, and readiness-aware graceful shutdown with opt-in `429` retry responses. It also includes etcd v3 transactions and watches, legacy AES-256-GCM storage-value encryption with key rotation, resource-scoped identity and AES-GCM providers, KMS v2 Unix-socket integration, X.509, static-token, ServiceAccount JWT, kubeconfig-backed TokenReview webhook authentication with exec credential refresh, and structured `AuthenticationConfiguration` JWT authentication with OIDC discovery, rotating JWKS, distributed group claims, CEL claim mapping and validation, anonymous endpoint policy, and reloadable issuer settings, RBAC authorization through Roles and bindings, the standard `admin`, `edit`, and `view` ClusterRoles, asynchronous ClusterRole aggregation, computed SubjectAccessReview, LocalSubjectAccessReview, SelfSubjectAccessReview, and SelfSubjectRulesReview responses, audience-aware TokenReview, SelfSubjectReview, OpenID discovery and JWKS, policy-driven API audit events with rotating JSONL files and batched webhook delivery, a namespace-driven default ServiceAccount controller, Pod ServiceAccount defaulting, a process-local development store, label and field selectors, pagination, a default scheduler, and focused validation for core Pods, Services, ConfigMaps, Secrets, Namespaces, and Nodes. Resource decoding uses upstream OpenAPI schemas across the catalog and CRD structural schemas for custom resources, applying declared types, pruning, schema defaults, and Kubernetes Warn, Ignore, and Strict field-validation modes. CRDs register served versions, share the selected storage version, support `None` and webhook conversion through HTTPS URLs or Services, appear in discovery and OpenAPI v2 and v3, and remove their custom objects during deletion. Mutating and validating admission webhooks process creates, updates, and deletes through AdmissionReview, with rule matching, selectors, CEL match conditions, JSONPatch mutations, reinvocation, failure policies, dry-run behavior, warnings, and HTTPS URL or Service clients. TokenRequest issues time-limited RS256 or ECDSA tokens bound to ServiceAccounts and, when requested, Pods, Secrets, or Nodes. The node agent accounts local ephemeral storage, enforces Pod and container limits, reports resource pressure, and ranks node-pressure eviction candidates.

APIService registrations add API groups and versions to discovery, route requests to backing HTTPS Services, merge OpenAPI v2 paths and schemas with conflict-safe references, and merge native OpenAPI v3 discovery and document routes. When a backend does not serve native OpenAPI v3, its filtered v2 paths, schemas, parameters, request bodies, responses, and security schemes are converted into a hash-addressed v3 document. The v2 aggregator revalidates service schemas with ETags when available and retains the last successful schema across temporary endpoint failures. TLS verification uses the configured APIService CA bundle or system trust roots; a configured aggregation client certificate establishes trusted upstream identity headers for proxied and HPA metric requests, and periodic discovery checks maintain each APIService `Available` condition.

## Project direction

This project grows toward the full Kubernetes cluster contract. The API server is the common coordination boundary for controllers, scheduler, node agent, and service components. Compatibility work remains tied to the upstream versioned API definitions and behavior.
