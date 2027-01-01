# Cluster operations

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

On this page

- [API versions and storage migration](#api-versions-and-storage-migration)
- [Local memory storage](#local-memory-storage)
- [Start the cluster](#start-the-cluster)
- [Node services](#node-services)
- [CSI storage](#csi-storage)
- [Control-plane services](#control-plane-services)
- [API security and auditing](#api-security-and-auditing)
- [ServiceAccount credentials](#serviceaccount-credentials)

## API versions and storage migration

Custom resource definitions support changing the storage version. Existing objects
remain readable through served versions and move to the current storage version when
updated. After rewriting all objects, update the CRD's `status.storedVersions` before
removing a previously stored version from `spec.versions`. Deprecated versions return a
warning header. API server replicas synchronize CRD registrations through the shared
store.

A CRD is served once its `Established` condition is true. If another CRD in the same
group already uses one of its names, `NamesAccepted` is false and names the conflict;
the CRD is established when that name is free. CRDs in `k8s.io` and `kubernetes.io`
groups need the `api-approved.kubernetes.io` annotation.

Deleting a CRD deletes its custom resources first. The CRD stays, with a `Terminating`
condition, until the finalizers on those objects have been removed, and new objects are
refused in the meantime.

The controller manager runs `storageversionmigrations` from `storagemigration.k8s.io/v1`
by default. Create a StorageVersionMigration to rewrite a collection using the current
storage schema and encryption configuration. See the [storage migration
guide](storage-version-migration.md) for the workflow and configuration.

## Local memory storage

For a disposable local control plane, set `KUBERNETES_STORAGE_BACKEND=memory`.
The store is shared by components in that process and resets when the process
stops. The [quick start](../README.md#quick-start) includes a readiness request.

Use the default etcd backend for persistent storage and multi-replica
coordination.

### Embedded server lifecycle

Call `listen()` once per `KubeApiServer` instance. After shutdown or a startup
error, create a fresh instance for the next run. Calling `close()` during
startup cancels the pending listen. Repeated calls wait for the same cleanup.

For a standalone server, `await server.close()` releases its listeners and
cache watches. An application that shares a store across servers can close
the store after its last user finishes. For an embedded control plane,
`await cluster.close()` also stops the scheduler and controllers and closes
the cluster's store.

## Start the cluster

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

RuntimeClass admission merges each class scheduling selector and tolerations into its
Pods, applies fixed Pod overhead, and the node passes the selected handler to CRI. The
built-in `system:node-runtimeclass` ClusterRole grants nodes read access to
RuntimeClasses.

## Node services

The node agent defaults to `http://127.0.0.1:6443`, the host name returned by the
operating system, the containerd socket at `/run/containerd/containerd.sock`, and Pod
data under `/var/lib/kubernetes-typescript/pods`. Configure the runtime with its CNI
network plugin before scheduling Pods. Set `KUBERNETES_NODE_API_TOKEN` to a kubelet
credential with username `system:node:<node-name>` and group `system:nodes`. The API
server authorizes node operations using Pod and storage relationships and applies
NodeRestriction to writes.

The agent lists assigned Pods in pages of up to 500. It collects one complete
snapshot before checking for orphaned resources, ordering Pod admissions or
making eviction and image cleanup decisions. If a page expires, the agent
discards the partial list and retries from the beginning. The Pod watch starts
at the completed list's resource version and [recovers interrupted
transactions](api-list-watch.md#resuming-a-watch).

The Service proxy, cluster DNS and NetworkPolicy agent request up to 500
objects per page. Each cache keeps its previous contents until every page of
that collection has arrived at the same resource version. If a page expires,
the component discards the partial list and starts that collection again.
The proxy also follows changes to the local Node's zone and primary addresses
and clears them when the Node is deleted.

For the bundled DNS and network-policy services, set `KUBERNETES_NODE_NETWORK_API_TOKEN`
to a separate credential bound to the `system:dns` and `system:node-network-policy`
ClusterRoles. These roles provide the cluster-wide reads used by the network services.
`KUBERNETES_API_TOKEN` remains available for local development. For private API-server
certificates, set `NODE_EXTRA_CA_CERTS` to the CA bundle.

Set `KUBERNETES_CLUSTER_DOMAIN` to configure the cluster DNS suffix (default
`cluster.local`). `KUBERNETES_NODE_RESOLV_CONF` selects the node resolver file used by
DNS forwarding and Pod DNS configuration (default `/etc/resolv.conf`). An empty value
selects loopback DNS for Pods using the node resolver. New sandboxes retry
until they can read the configured file.

The node also accepts `clusterDomain`, `clusterDNS`, and `resolvConf` in its
KubeletConfiguration. Explicit environment settings take precedence. Set
`KUBERNETES_NODE_BUNDLED_DNS=false` to use an external DNS service and provide its
addresses through `clusterDNS` or `KUBERNETES_NODE_CLUSTER_DNS` as a comma-separated
list. The node continues watching Services for container environment variables. With an
empty cluster DNS list, Pods use the node resolver according to their DNS policy.

Linux graceful shutdown uses systemd logind to delay shutdown while the node terminates
Pods. Set `KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_SECONDS` to the total time in seconds
and `KUBERNETES_NODE_SHUTDOWN_CRITICAL_PODS_SECONDS` to the portion reserved for system
critical Pods. Both default to zero.

For more groups, set `KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_BY_PRIORITY` to a JSON
array, for example:

```json
[
  {"priority": 0, "shutdownGracePeriodSeconds": 30},
  {"priority": 1000, "shutdownGracePeriodSeconds": 10},
  {"priority": 2000000000, "shutdownGracePeriodSeconds": 20}
]
```

Each group covers Pods from its priority up to the next group. Lower priorities run
first, and each Pod's own termination grace period bounds its shutdown time. The
priority configuration replaces the two legacy settings.

The node process uses `busctl` and `systemd-inhibit` on the system bus. Grant it
permission to monitor logind and acquire a delay inhibitor. When the requested time
exceeds logind's delay, the node writes
`/etc/systemd/logind.conf.d/99-kubernetes-typescript.conf` and reloads logind. This
requires permission to write the drop-in and reload the service. The node retries
monitoring when logind becomes available.

Set `KUBERNETES_NODE_IPS` to a comma-separated list of node addresses to select the
advertised InternalIPs and DNS bind addresses. Provide at most one address per IP
family. The node discovers addresses from local interfaces when the setting is omitted.

Set `KUBERNETES_NODE_DNS_CONFIG_MAP=kube-system/kube-dns` to load forwarding rules from
a ConfigMap. Grant the node's API identity `get` access to that ConfigMap. The DNS
server refreshes the configuration every 30 seconds and retains the last valid
configuration during a refresh error. Stub domains use the most specific matching
suffix. `upstreamNameservers` supplies up to three default resolver IPs.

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

Set `KUBERNETES_NODE_DNS_POD_MODE` to `verified` to resolve Pod records against their
current addresses, or `insecure` to resolve address-encoded names in existing
namespaces. The default is `disabled`. Set `KUBERNETES_NODE_DNS_ENDPOINT_POD_NAMES=true`
to use Pod names when headless Service endpoints omit hostnames. Forwarding
retries alternate resolvers and uses TCP when a UDP response is truncated.

DNS forwarding accepts requests from current Pod IPs and optional trusted client CIDRs.
Set `KUBERNETES_NODE_DNS_FORWARD_CIDRS` to a comma-separated list of CIDRs to authorize
additional clients, including host-network workloads when needed. The node watches Pod
addresses through the API and suspends Pod-based forwarding if that watch disconnects.
The `system:dns` role grants Pod read access for this purpose. Cluster records remain
available to clients on the DNS listener.

The node caches DNS responses for up to 30 seconds, using record TTLs and the SOA limit
for negative answers. Set `KUBERNETES_NODE_DNS_CACHE_TTL_SECONDS` to choose a cap from 0
to 86400 seconds; 0 disables caching. Service, EndpointSlice, and enabled Pod record
changes refresh the cluster cache immediately.

Upstream resolvers are selected randomly by default. Set
`KUBERNETES_NODE_DNS_FORWARD_POLICY` to `random`, `round_robin`, or `sequential` to
choose an order. The node checks a resolver after a network failure and prioritizes
healthy resolvers while it recovers.

`KUBERNETES_NODE_SECCOMP_PROFILE_DIRECTORY` selects where the node resolves
`seccompProfile.type: Localhost` profiles; the default is a `seccomp` directory beside
the Pod data directory. Set `KUBERNETES_NODE_SECCOMP_DEFAULT=true` to apply
`RuntimeDefault` when both the Pod and container omit a profile.

Runtime options include `KUBERNETES_RUNTIME_ENDPOINT`, `KUBERNETES_IMAGE_ENDPOINT`,
`KUBERNETES_CLUSTER_DOMAIN`, `KUBERNETES_NODE_RESOLV_CONF`,
`KUBERNETES_NODE_IMAGE_CREDENTIAL_PROVIDER_CONFIG_FILE`,
`KUBERNETES_NODE_IMAGE_CREDENTIAL_PROVIDER_BIN_DIR`, `KUBERNETES_NODE_STATIC_POD_PATH`
(a manifest file or directory), `KUBERNETES_NODE_STATIC_POD_URL`,
`KUBERNETES_NODE_STATIC_POD_URL_HEADERS` (a JSON object of HTTP headers),
`KUBERNETES_NODE_STATIC_POD_SYNC_INTERVAL_MS` (default `20000`),
`KUBERNETES_NODE_MAX_PODS` (default `110`), `KUBERNETES_NODE_LEASE_DURATION_SECONDS`
(default `40`), `KUBERNETES_NODE_LEASE_RENEW_INTERVAL_MS` (default `10000`),
`KUBERNETES_NODE_STATUS_INTERVAL_MS` (default `10000`),
`KUBERNETES_NODE_POD_RESYNC_INTERVAL_MS` (default `30000`),
`KUBERNETES_NODE_STORAGE_CHECK_INTERVAL_MS` (default `10000`),
`KUBERNETES_NODE_REQUEST_TIMEOUT_MS` (default `15000`),
`KUBERNETES_NODE_RUNTIME_REQUEST_TIMEOUT_MS` (default `120000`),
`KUBERNETES_NODE_POD_DATA_DIRECTORY`, `KUBERNETES_NODE_SECCOMP_PROFILE_DIRECTORY`,
`KUBERNETES_NODE_SECCOMP_DEFAULT`, `KUBERNETES_NODE_CSI_PLUGIN_REGISTRATION_DIRECTORY`,
`KUBERNETES_NODE_CSI_VOLUME_HEALTH` (default `false`), `KUBERNETES_NODE_STATS_ADDRESS`
(default `127.0.0.1`), `KUBERNETES_NODE_STATS_PORT` (default `10250`),
`KUBERNETES_NODE_STATS_TLS_CERT_FILE`, `KUBERNETES_NODE_STATS_TLS_KEY_FILE`,
`KUBERNETES_NODE_STATS_BEARER_TOKEN`, and `KUBERNETES_NODE_EVICTION_HARD`.

The node accepts `runtimeRequestTimeout` in its KubeletConfiguration as a Go duration,
such as `2m`. The runtime timeout environment variable takes precedence. An explicitly
configured `KUBERNETES_NODE_REQUEST_TIMEOUT_MS` also sets the runtime timeout when a
separate runtime value is absent. Image pulls follow request cancellation and accept an
explicit deadline from callers.

## CSI storage

CSI node plugins register through the kubelet plugin-registration protocol in
`KUBERNETES_NODE_CSI_PLUGIN_REGISTRATION_DIRECTORY`, which defaults to
`plugins_registry` beside the Pod data directory. The node resolves bound PVCs to CSI
PVs, publishes inline ephemeral CSI volumes, stages and publishes filesystems, and calls
`NodeExpandVolume` for PVCs whose resize state requires node expansion. It resolves
`nodeExpandSecretRef`, sends the requested PV capacity and mount capability, records the
completed capacity in PVC status, clears allocated resize resources, and publishes
terminal resize failures as PVC conditions.

The node maps block devices into containers through CRI, uses VolumeAttachment publish
context when driver attachment is enabled, and unpublishes and unstages volumes during
Pod cleanup. Per-Pod CSI mount state persists across node restarts; active Pods replay
stage and publish during reconciliation, and resync cleans mounts for UIDs absent from
the API and configured static Pod sources. `CSINode` entries and Node topology labels
follow driver NodeGetInfo responses. Configure CSI node-driver-registrar to register its
socket in this directory. `/stats/summary` reports node CPU, memory, and filesystem
measurements, Pod and container runtime statistics from CRI, and CSI volume entries;
`/metrics` publishes PVC gauges under `kubelet_volume_stats_*`.

The node listener uses loopback address `127.0.0.1` and port `10250` by default. It
serves `/stats/summary`, `/metrics`, and authenticated CRI-backed Pod `exec`, `attach`,
and `portforward` streams. A non-loopback address uses the configured TLS certificate,
key, and bearer token. Set `KUBERNETES_NODE_CSI_VOLUME_HEALTH=true` to poll drivers that
advertise `GET_VOLUME_HEALTH` and publish their reports in `Pod.status.volumeHealth`.

The cluster manager reconciles CSI `VolumeAttachment` objects for bound CSI
PersistentVolumes, calls `ControllerPublishVolume` and `ControllerUnpublishVolume` for
configured drivers, and protects attached volumes until their attachments are removed.
Set `KUBERNETES_CSI_CONTROLLER_ENDPOINTS` to a JSON object mapping CSI driver names to
Unix socket paths, for example `{"csi.example.com":"/run/csi/controller.sock"}`. Drivers
outside that mapping publish their `VolumeAttachment` objects for a standard
external-attacher to reconcile.

For StorageClasses whose `provisioner` matches a mapped CSI endpoint, the cluster
manager provisions PVCs through `CreateVolume`, including requested capacity, access
modes, filesystem or block mode, StorageClass parameters and secrets, and CSI topology
constraints. `WaitForFirstConsumer` provisioning uses the scheduler's selected node.
Created CSI PersistentVolumes record topology affinity and operation-specific Secret
references. The configured manager owns provisioning for mapped drivers; standard
external provisioners continue to handle drivers outside that mapping. A `Delete`
reclaim policy calls `DeleteVolume` after the claim is released and attachments are
removed, while `Retain` preserves the backend volume for recovery.

`storage.k8s.io/v1` `VolumeAttributesClass` resources validate immutable driver and
parameter definitions and protect classes referenced by PVCs or PVs. Binding matches a
claim's class to a compatible PV and reports the applied class in PVC status. Dynamic
CSI provisioning sends the class parameters as `CreateVolume.mutable_parameters`; bound
claims reconcile class changes through `ControllerModifyVolume` when the driver
advertises `MODIFY_VOLUME`. PVC status reports pending, in-progress, and infeasible
changes, and retries safely recover interrupted requests. Configure
`csi.storage.k8s.io/controller-modify-secret-name` and
`csi.storage.k8s.io/controller-modify-secret-namespace` on the StorageClass to pass
credentials; the provisioned PV retains the resolved references for future changes.
ResourceQuota supports the `VolumeAttributesClass` scope across requested, applied, and
in-progress claim classes. Quota-consuming creates and updates reserve calculated usage
in the same storage transaction as the object write, using ResourceQuota
resource-version checks for concurrent API servers.

For bound PVCs with a StorageClass that enables `allowVolumeExpansion`, the cluster
manager follows the CSI driver's `ONLINE` or `OFFLINE` expansion capability. It calls
`ControllerExpandVolume` when advertised, updates PV capacity, and hands required node
work to the node agent through PVC resize status. ONLINE node-only drivers use the node
expansion path; OFFLINE expansion waits until the volume is detached and unused. PVC
resize recovery can lower a failed request while keeping it above the capacity recorded
in PVC status.

For mapped CSI drivers, the cluster manager reconciles standard
`snapshot.storage.k8s.io/v1` `VolumeSnapshotContent` resources through `CreateSnapshot`,
`GetSnapshot` or `ListSnapshots`, and `DeleteSnapshot`. It resolves VolumeSnapshotClass
parameters, snapshot readiness and size, and create, list, and deletion Secret
references. PVCs that reference a `VolumeSnapshot` through `dataSource` or
`dataSourceRef` restore through the bound content handle and CSI `CreateVolume` snapshot
source. The provisioner checks the source driver's identity, readiness, restore size,
and volume mode, and protects the source while creating the restored volume.
Cross-namespace `dataSourceRef` uses require a matching Gateway API `ReferenceGrant` in
the snapshot namespace.

Install the standard snapshot CRDs to enable the built-in common snapshot controller. It
binds snapshots to content, selects the default class for the source CSI driver,
protects source PVCs during creation, and coordinates `Delete` and `Retain` policies.
Set `KUBERNETES_SNAPSHOT_COMMON_CONTROLLER=false` to use an external common snapshot
controller. Install the Gateway API ReferenceGrant CRD for cross-namespace restores. The
CSI content controller begins reconciling when the snapshot API resource is registered.

The [snapshot CRD manifests](../upstream/external-snapshotter/v8.4.0/README.md) are
included for installation with `kubectl apply -f upstream/external-snapshotter/v8.4.0/`.
VolumeGroupSnapshot APIs use v1beta2 and are reconciled when
`CSIVolumeGroupSnapshot=true` is set in `KUBERNETES_FEATURE_GATES`. The controller
materializes CSI member handles as restore-ready VolumeSnapshots for both dynamically
created and pre-provisioned group snapshots.

Node pressure defaults follow Kubernetes v1.37 hard thresholds:
`memory.available: 100Mi`, `nodefs.available: 10%`, `nodefs.inodesFree: 5%`,
`imagefs.available: 15%`, and `imagefs.inodesFree: 5%`. Set
`KUBERNETES_NODE_EVICTION_HARD` to a JSON object to override individual thresholds; the
supplied entries merge with these defaults. Add `pid.available` to enable PID based
eviction. The node agent checks pressure every 10 seconds by default and evicts at most
one pressure candidate per check. Memory candidates rank by request excess, priority,
and usage above request; disk candidates rank by request excess, priority, and
filesystem use above request. PID candidates rank by priority and process count.

Image garbage collection follows Kubernetes v1.37 defaults: it runs every five minutes,
starts at 85% image filesystem use, targets 80%, and keeps newly detected images for at
least two minutes. Before evicting a Pod for image filesystem pressure, the node agent
attempts image cleanup and checks pressure again. Images referenced by nonterminal Pods
or non-exited CRI containers, and images pinned by the runtime, stay available. Set
`KUBERNETES_NODE_IMAGE_GC_HIGH_THRESHOLD_PERCENT`,
`KUBERNETES_NODE_IMAGE_GC_LOW_THRESHOLD_PERCENT`, or
`KUBERNETES_NODE_IMAGE_GC_MINIMUM_AGE_MS` to tune the policy.

Set `KUBERNETES_NODE_IMAGE_GC_MAXIMUM_AGE_MS` to collect unused images by age at any
disk usage. The default is zero, which leaves age-based collection disabled. A
configured maximum must exceed the minimum age. Age-based collection begins after the
node service has been running for the configured duration.

Container lifecycle hooks support `exec`, `httpGet`, and `sleep` actions. `PostStart`
hook failures stop and restart the container according to its restart policy; `PreStop`
hooks run within the termination grace period and record warning Events on failure. The
container's `lifecycle.stopSignal` value is passed to CRI and the effective runtime
signal is reported in container status.

Image pulls read Pod `imagePullSecrets` in `kubernetes.io/dockerconfigjson` and legacy
`kubernetes.io/dockercfg` formats. Registry host and path entries are matched to the
requested image. Within each source, credentials are tried in specificity order through
CRI, with Pod Secrets preceding exec-provider responses. Configure exec providers with a
v1.37 `CredentialProviderConfig` and the two image credential provider options above.
Matching executables receive a versioned request over stdin and return registry
credentials over stdout; responses support image, registry, and global caching.
Providers can request Pod-bound ServiceAccount tokens with `tokenAttributes` and
selected ServiceAccount annotations.

The `KubeletEnsureSecretPulledImages` feature gate is enabled by default. The node
records successful image pulls under `image_manager` beside the Pod data directory and
verifies access to previously pulled images using Secret or ServiceAccount identities.
The default `NeverVerifyPreloadedImages` policy permits images preloaded outside the
node service. Set `KUBERNETES_NODE_IMAGE_PULL_CREDENTIALS_VERIFICATION_POLICY` to
`AlwaysVerify`, `NeverVerify`, or `NeverVerifyAllowlistedImages` to select another
policy. For the allowlisted policy, set
`KUBERNETES_NODE_IMAGE_PULL_PRELOADED_IMAGES_ALLOW_LIST` to comma-separated repository
names or prefixes ending in `/*`.

Image pulls run serially by default. Set `KUBERNETES_NODE_SERIALIZE_IMAGE_PULLS=false`
to enable parallel pulls and optionally set `KUBERNETES_NODE_MAX_PARALLEL_IMAGE_PULLS`
to limit concurrency. Setting a limit above one also enables parallel pulls when
serialization is unspecified. The registry rate defaults to 5 pulls per second with a
burst of 10. Configure it with `KUBERNETES_NODE_REGISTRY_PULL_QPS` and
`KUBERNETES_NODE_REGISTRY_BURST`. A QPS of zero permits unlimited pulls. Failed pulls
retry with exponential backoff from 10 seconds to 5 minutes.

Image volumes mount OCI image content read-only through a CRI runtime that supports
image mounts. Set `spec.volumes[].image.reference` and optionally `pullPolicy`, then
reference the volume in a container's `volumeMounts`. Image volumes support `subPath`
and `subPathExpr` and use the same registry credentials and pull policies as containers.
The `ImageVolumeWithDigest` feature gate enables image references in container
volume-mount status.

Enable `RuntimeClassInImageCriApi` on nodes to pass the RuntimeClass handler to image
operations. Image pull records and garbage collection then track each image and runtime
handler together. The runtime must report the handler in image and container responses
to distinguish its image stores.

## Control-plane services

The API server listens on 127.0.0.1:6443 by default and connects to etcd at
http://127.0.0.1:2379. Set `ETCD_ENDPOINTS` to a comma-separated list of etcd client
URLs, `ETCD_AUTH_TOKEN` for etcd authentication, and `KUBERNETES_STORAGE_PREFIX` to
choose the key prefix. Set `KUBERNETES_API_BIND` and `KUBERNETES_API_PORT` to change the
API address. Set `KUBERNETES_API_CORS_ALLOWED_ORIGINS` to a comma-separated set of
browser origins to return CORS headers for those origins. Set `KUBERNETES_TLS_CERT_FILE`
and `KUBERNETES_TLS_KEY_FILE` together to serve HTTPS. Pod streaming uses the Node's
advertised kubelet endpoint (port `10250` by default) over HTTPS. Set
`KUBERNETES_API_NODE_BEARER_TOKEN` to the same value as
`KUBERNETES_NODE_STATS_BEARER_TOKEN`, `KUBERNETES_API_NODE_TLS_CA_FILE` to trust a
private node certificate authority, and `KUBERNETES_API_NODE_PORT` to override the
advertised port, `KUBERNETES_API_NODE_SCHEME` to select HTTP or HTTPS for the node
listener, or `KUBERNETES_API_NODE_PREFERRED_ADDRESS_TYPES` to choose address order
(default `Hostname,InternalDNS,InternalIP,ExternalDNS,ExternalIP`). The API server
authenticates and authorizes each `pods/exec`, `pods/attach`, and `pods/portforward`
request before forwarding its WebSocket or SPDY upgrade. The node passes SPDY streams
through, translates remote-command V5 WebSocket channels to CRI SPDY streams, and
tunnels SPDY/3.1 port-forward sessions through WebSockets.

The scheduler and controller manager use separate `coordination.k8s.io/v1` Lease locks
in `kube-system`, with leader election enabled by default. Each API server remains
available while its scheduler and controllers run only on the current leader. The
defaults match Kubernetes v1.37: a 15-second lease duration, a 10-second renewal
deadline, and a 2-second retry interval. Set `KUBERNETES_LEADER_ELECTION=false` to run
as a single reconciler with Lease coordination disabled.
`KUBERNETES_LEADER_ELECTION_NAMESPACE`,
`KUBERNETES_LEADER_ELECTION_LEASE_DURATION_SECONDS`,
`KUBERNETES_LEADER_ELECTION_RENEW_DEADLINE_SECONDS`, and
`KUBERNETES_LEADER_ELECTION_RETRY_PERIOD_SECONDS` tune the locks. The process identity
is generated from its host, process ID, and a unique ID; when setting
`KUBERNETES_LEADER_ELECTION_IDENTITY`, use a distinct value for each replica.

For version aware leader selection, enable the feature gate and the LeaseCandidate API
as described in the [coordinated leader election guide](coordinated-leader-election.md).

The [Pod garbage collection guide](pod-garbage-collection.md) describes cleanup rules
and the terminal Pod threshold.

The [EndpointSlice mirroring guide](endpoint-slice-mirroring.md) describes discovery for
selectorless Services.

The scheduler and controller manager serve HTTPS health and metrics endpoints on
`127.0.0.1:10259` and `127.0.0.1:10257`. The `/healthz` and `/readyz` checks include
`leaderElection` when election is enabled; standby instances remain healthy. `/metrics`
exposes the lease status and slow path counter. Requests use the cluster's
authentication and RBAC rules. Set `KUBERNETES_COMPONENT_BIND`,
`KUBERNETES_SCHEDULER_SECURE_PORT`, or `KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT` to
change the listeners; port `0` disables a listener. Set
`KUBERNETES_COMPONENT_TLS_CERT_FILE` and `KUBERNETES_COMPONENT_TLS_KEY_FILE` together to
supply a certificate. The listeners otherwise use the API server's TLS pair or generate
an in-memory certificate when the TLS pair is unset.

Lease acquisition and release of leadership produce `LeaderElection` Events on the
Lease. If renewal reaches its deadline, the component stops its work and waits for it to
finish before attempting another election. The API server continues serving during this
recovery. A component also checks its lease before every write, so an instance that was
paused or cut off refuses its own late writes while another instance leads.

API Priority and Fairness starts with the Kubernetes v1.37 FlowSchema and
PriorityLevelConfiguration defaults and follows changes through storage watches.
Requests are classified after authentication, limited priority levels share a default
allocation budget of 600 seats, and excess requests use bounded shuffle-sharded queues
with fair flow rotation. Each priority level admits requests against its current seat
limit. FlowSchema `Dangling` conditions report whether the referenced priority level
exists. Queue overflow returns `429` with `Retry-After`; responses include the matched
FlowSchema and priority-level UID headers. Watches release their execution seat after
their initial state is sent. Set `KUBERNETES_APF_MAX_REQUESTS_INFLIGHT` (default `400`)
and `KUBERNETES_APF_MAX_MUTATING_REQUESTS_INFLIGHT` (default `200`) to change the
allocation budget. Each accepts zero when their sum is positive. Set
`KUBERNETES_APF_QUEUE_WAIT_MS` (default `60000`) to set the maximum queue wait.

The API server's `/healthz`, `/livez`, and `/readyz` endpoints list their checks with
`?verbose`, skip a check with `?exclude=<name>`, and serve each check under its own path,
such as `/readyz/etcd`.

On graceful shutdown, the API server sets `/readyz` to an unhealthy status immediately and waits
`KUBERNETES_SHUTDOWN_DELAY_MS` (default `0`) for traffic managers to observe readiness.
Set `KUBERNETES_SHUTDOWN_SEND_RETRY_AFTER=true` to keep the listener available while
ordinary requests drain; new requests receive `429` with `Retry-After: 1` and
`Connection: close`. This opt-in setting defaults to `false`. Existing watches receive
`KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS` milliseconds to finish (default
`60000`), bounded by `KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS` (default `30000`). The server
closes remaining connections when the grace deadline expires.
If cleanup remains pending five seconds after the delay and grace period, storage is
closed. The process exits with status 1 if cleanup remains pending after a further
five seconds.

## API security and auditing

Etcd object values support the upstream `apiserver.config.k8s.io/v1` resource-scoped
encryption format. Set `KUBERNETES_ENCRYPTION_PROVIDER_CONFIG_FILE` to an
`EncryptionConfiguration` YAML file to choose ordered `identity`, `aesgcm`, and KMS v2
providers by resource and API group. AES-GCM keys use the upstream 16, 24, or 32-byte
sizes, and Unix-socket KMS v2 providers accept both `v2` and `v2beta1` protocol labels.
The first provider handles writes; later providers remain available for reading during
key rotation. KMS seed status is checked at startup and refreshed every minute, with
10-second retries during provider recovery.

For example, this configuration encrypts Secrets through KMS v2 and keeps identity
available for existing plaintext values during migration:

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

The existing local AES-256-GCM key-file configuration remains available for simple
deployments and migration. Set `KUBERNETES_STORAGE_ENCRYPTION_KEY_FILE` to a JSON key
file such as `{"id":"primary-2026","key":"<base64-encoded-32-byte-key>"}`;
`openssl rand -base64 32` generates the key value. List previous key files in
`KUBERNETES_STORAGE_ENCRYPTION_KEY_FILES` while rotating keys. When an encryption
provider configuration is present, these local keys remain available to read existing
values while the selected resource providers write new values. Each ciphertext is bound
to its etcd key.

Set `KUBERNETES_API_TOKEN` to create a cluster-administrator bearer credential.
`KUBERNETES_TOKEN_AUTH_FILE` loads user, UID, and group identities from a token CSV, and
`KUBERNETES_CLIENT_CA_FILE` enables X.509 client-certificate identities. RBAC roles and
bindings authorize authenticated identities, and role writes enforce
permission-escalation checks. For isolated development, select process-local storage
with `KUBERNETES_STORAGE_BACKEND=memory`.

Configure `KUBERNETES_REQUESTHEADER_CLIENT_CA_FILE` to authenticate an aggregation proxy
against its dedicated certificate authority and accept the configured remote identity
headers. By default, the API reads `x-remote-user`, `x-remote-group`, and
`x-remote-extra-` headers. Set `KUBERNETES_REQUESTHEADER_ALLOWED_NAMES` to limit trusted
proxy certificate common names, or set `KUBERNETES_REQUESTHEADER_USERNAME_HEADERS`,
`KUBERNETES_REQUESTHEADER_GROUP_HEADERS`, and
`KUBERNETES_REQUESTHEADER_EXTRA_HEADER_PREFIXES` to choose other headers. Set
`KUBERNETES_REQUESTHEADER_UID_HEADERS` to accept the standard `x-remote-uid` identity
header. When the client CA and request-header CA bundles contain the same certificate,
configure an allowed proxy common name. Configured identity headers are cleared after
authentication, and the resulting username, UID, groups, and extra attributes are used
for RBAC and request reviews.

Set `KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CONFIG_FILE` to a kubeconfig that selects
the remote TokenReview service and its TLS settings. The selected user can provide a
bearer token, a rotating token file, basic credentials, a client certificate and key, or
an exec credential plugin. Exec plugins receive `KUBERNETES_EXEC_INFO`, refresh
credentials at expiry, and refresh after an HTTP 401 response. Set
`KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_VERSION` to `v1` or `v1beta1` (default
`v1beta1`), `KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_CACHE_TTL_MS` to tune decision
caching (default 120000; `0` disables it), and
`KUBERNETES_AUTHENTICATION_TOKEN_WEBHOOK_TIMEOUT_MS` to tune the call timeout (default
10000). The API audience list is sent to the webhook and validated against returned
audiences; returned user UID, groups, and extra attributes flow into request identity
reviews.

Set `KUBERNETES_AUTHENTICATION_CONFIG_FILE` to load an `apiserver.config.k8s.io/v1`
`AuthenticationConfiguration`. JWT issuers use HTTPS discovery and rotating JWKS,
configured audiences, trusted certificate authorities, and CEL claim and user
validation. Username, group, UID, and extra attributes can be mapped from token claims
or CEL expressions. Distributed group claims are fetched from their OIDC claim-source
endpoint, and the returned JWT is verified against its issuer keys and configured
audiences. `KUBERNETES_EGRESS_SELECTOR_CONFIG_FILE` loads an `apiserver.k8s.io/v1beta1`
`EgressSelectorConfiguration`; set an issuer's `egressSelectorType` to `controlplane` or
`cluster` to route its discovery, JWKS, and distributed-claim requests through that
selector. The selector supports Direct, HTTP CONNECT over TCP or a Unix socket, and gRPC
over a Unix socket. HTTP CONNECT TCP transports support TLS client authentication and a
custom CA bundle. Valid JWT issuer changes reload from the authentication file
automatically; anonymous request settings are applied at startup. For example:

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

Enable API auditing with `KUBERNETES_AUDIT_POLICY_FILE` and at least one output: set
`KUBERNETES_AUDIT_LOG_PATH` for newline-delimited JSON files or
`KUBERNETES_AUDIT_WEBHOOK_CONFIG_FILE` for a kubeconfig-backed webhook. The policy
follows `audit.k8s.io/v1` first-match rules and selects metadata, request, or
request-response event detail and stages. Auditing is off until a policy and output are
configured. Log files rotate at 100 MiB with 10 backups by default;
`KUBERNETES_AUDIT_LOG_MAX_SIZE_BYTES` and `KUBERNETES_AUDIT_LOG_MAX_BACKUPS` tune
rotation. Webhook batches default to 400 events, a 10,000-event buffer, and 30 seconds
maximum wait; `KUBERNETES_AUDIT_WEBHOOK_BATCH_SIZE`,
`KUBERNETES_AUDIT_WEBHOOK_BUFFER_SIZE`, `KUBERNETES_AUDIT_WEBHOOK_MAX_WAIT_MS`,
`KUBERNETES_AUDIT_WEBHOOK_TIMEOUT_MS`, and `KUBERNETES_AUDIT_WEBHOOK_INITIAL_BACKOFF_MS`
tune delivery.

## ServiceAccount credentials

ServiceAccount admission mounts a projected API credential volume by default. Set
`automountServiceAccountToken: false` on a Pod or ServiceAccount to control mounting.
The Pod setting takes precedence. Admission also copies the ServiceAccount's image pull
secrets when the Pod has none. Configure `KUBERNETES_ROOT_CA_FILE` with the PEM CA
bundle used to verify the API server. The root CA publisher maintains the
`kube-root-ca.crt` ConfigMap in each active namespace. Configure the signing key and
issuer below to issue the projected tokens.
When the CA file is configured, it must contain a PEM certificate bundle. When
the CA file is unset, existing root CA ConfigMaps stay under their current management.
The service account controller creates and restores the `default` account in active
namespaces. The cluster entrypoint runs this controller with the controller manager.
Embedded API servers run it locally by default. Set `embeddedServiceAccountController`
to `false` when supplying a separate controller manager.

Enable ServiceAccount JWTs with `KUBERNETES_SERVICE_ACCOUNT_SIGNING_KEY_FILE` and
`KUBERNETES_SERVICE_ACCOUNT_ISSUER`. Set `KUBERNETES_API_AUDIENCES` to a comma-separated
audience list; when omitted, the issuer is used as the API audience.
`KUBERNETES_SERVICE_ACCOUNT_KEY_FILES` accepts additional comma-separated public
verification keys for rotation.
`KUBERNETES_SERVICE_ACCOUNT_MAX_TOKEN_EXPIRATION_SECONDS` sets the issuance ceiling, and
`KUBERNETES_SERVICE_ACCOUNT_JWKS_URI` publishes an alternate JWKS location in OpenID
discovery. The API serves discovery metadata at `/.well-known/openid-configuration` and
public keys at `/openid/v1/jwks`.

Explicitly created Secrets of type `kubernetes.io/service-account-token` can reference a
ServiceAccount through the `kubernetes.io/service-account.name` annotation. The token
controller fills their token, namespace, and configured CA bundle. The API tracks legacy
token usage, and the cleanup controller evaluates unused automatically referenced tokens
after the tracking period. Projected tokens remain the default for Pods.
