# Node lifecycle

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

On this page

- [Swap](#swap)
- [Memory QoS](#memory-qos)
- [Node reservations](#node-reservations)
- [CPU Manager](#cpu-manager)
- [Topology Manager](#topology-manager)
- [Memory Manager](#memory-manager)
- [Device plugins](#device-plugins)
- [PodResources API](#podresources-api)
- [Resource health](#resource-health)
- [Node credentials](#node-credentials)
- [Pod hostnames and hosts files](#pod-hostnames-and-hosts-files)
- [Eviction](#eviction)
- [Pod updates](#pod-updates)
- [In-place resource resizing](#in-place-resource-resizing)
- [Container logs](#container-logs)
- [Node system logs](#node-system-logs)
- [Pod user namespaces](#pod-user-namespaces)
- [Image volumes](#image-volumes)
- [Volume mount options](#volume-mount-options)
- [Environment files](#environment-files)
- [CSI migration](#csi-migration)
- [FlexVolume drivers](#flexvolume-drivers)
- [Fibre Channel volumes](#fibre-channel-volumes)
- [Local PersistentVolumes](#local-persistentvolumes)
- [Projected volumes](#projected-volumes)
- [Service environment variables](#service-environment-variables)
- [HTTP probes and lifecycle hooks](#http-probes-and-lifecycle-hooks)
- [Termination messages](#termination-messages)
- [In-place memory resizing](#in-place-memory-resizing)
- [Kubelet DNS configuration](#kubelet-dns-configuration)
- [Kubelet timing configuration](#kubelet-timing-configuration)

Pod active deadlines use the node-reported start time. The node checks them
each second and stops expired Pods with their termination grace period.
The resulting status is `Failed` with reason `DeadlineExceeded`, and the
node records a matching Normal event. A shorter deadline on an existing Pod
is applied against the original start time.

When a scheduled Pod is deleted, the node stops its containers, publishes
the terminal status, and cleans up its runtime resources. It then requests
immediate deletion using the Pod UID as a precondition. Finalizers continue
to govern when the API removes the Pod.

Host ports are checked when the node admits an assigned Pod. The node reserves
ports for application containers and restartable init containers, using the
host address and protocol to distinguish bindings. A conflict produces a
`Failed` Pod status with reason `NodePorts` and a warning event. Workload
controllers can then replace the Pod.

Pod `hostIPs` use Node status addresses, selecting InternalIP addresses first
and an ExternalIP from the other family when available. Pod IPs follow the
node's primary address family and include the first address of the other
family when available. Host-network Pods inherit the node addresses. Set
`KUBERNETES_NODE_IPS` to a comma-separated list to choose the node's primary
family and secondary address.

The node admits the Kubernetes safe sysctl list for the running kernel.
`allowedUnsafeSysctls` in the node configuration adds names or suffix patterns
for known namespaces. A Pod requesting an unapproved sysctl receives a
`SysctlForbidden` status and warning event.

~~~yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
allowedUnsafeSysctls:
  - kernel.msg*
~~~

For Linux containers, `runAsNonRoot` checks the effective container and Pod
security contexts. An explicit nonzero `runAsUser` is accepted. Otherwise, the
node checks the numeric user reported by the image runtime. Root images and
images with an unverifiable user name receive `CreateContainerConfigError`.

Repeated node warnings update the existing Event count and last timestamp.
The node creates a fresh Event when the previous one has expired.

The node exposes `/stats/summary` and the Prometheus `/metrics/resource` endpoint for CPU, memory, and available swap measurements. Resource metrics include sample timestamps and a scrape error gauge. CPU and memory summaries and resource metrics share a five-second cache of resource samples. A full summary also supplies resource requests from its cache. The node releases each cached sample when its window expires. The node stats authentication settings apply to both endpoints.

The control plane serves `metrics.k8s.io/v1` and `v1beta1` from these node samples. Discovery prefers `v1` at emulation version 1.37 and retains the beta version for existing clients.

The Metrics API calculates CPU rates and windows from successive cumulative samples. The runtime rate applies until the second sample arrives. Container restarts and Node replacements start a new sample history.

Node memory pressure and the stats summary use the same working set estimate. The node advertises each Linux huge page pool in capacity and allocatable resources, and reserves that memory from allocatable regular memory. The `HugepageAwareEviction` feature gate defaults to enabled in v1.37 and subtracts huge page capacity from available memory for eviction. The node falls back to OS memory measurements when access to procfs fails.

## Swap

The node checks host swap at startup. Set `failSwapOn: false` to run on a host with swap enabled. The default container policy is `NoSwap`. On cgroup v2, `LimitedSwap` gives eligible Burstable containers a share of host swap proportional to their memory request and the node's physical memory.

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
failSwapOn: false
memorySwap:
  swapBehavior: LimitedSwap
```

Guaranteed and critical Pods retain the `NoSwap` policy. A Burstable container with equal memory requests and limits also retains it. The node applies the policy when creating containers and when updating their resources.

Secret, projected, Downward API, and memory `emptyDir` volumes use tmpfs. The node uses the `noswap` mount option when the host supports it and records a node event when active swap and host support require attention.

## Memory QoS

The `MemoryQoS` feature gate defaults to enabled in v1.37. On cgroup v2, set
`memoryThrottlingFactor` to a value greater than zero and at most one to
configure the memory throttling threshold. The threshold is aligned to the
system page size. Set `memoryReservationPolicy: TieredReservation` to protect
Guaranteed memory requests with `memory.min` and Burstable requests with
`memory.low`.

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
memoryThrottlingFactor: 0.9
memoryReservationPolicy: TieredReservation
```

The default reservation policy is `None`. When the factor is unset, the node
leaves memory throttling at the kernel default. Pod-level memory limits apply
throttling to the Pod cgroup when Pod-level resources are enabled.

The systemd cgroup integration check exercises real slices in a disposable
Linux VM as root.

```sh
KUBERNETES_TEST_SYSTEMD_CGROUPS=disposable-vm \
  node --import tsx --test tests/nodes/resources/systemd-pod-cgroups.test.ts
```

## Node reservations

Set `KUBERNETES_NODE_CONFIG_FILE` to a YAML or JSON `kubelet.config.k8s.io/v1beta1` `KubeletConfiguration` file to reserve resources for host and Kubernetes services. The node publishes the remaining CPU, memory, and ephemeral storage as allocatable capacity. Hard eviction thresholds and huge page pools are included in the calculation.

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
systemReserved:
  cpu: "500m"
  memory: "1Gi"
kubeReserved:
  cpu: "250m"
  memory: "512Mi"
  ephemeral-storage: "2Gi"
evictionHard:
  memory.available: "200Mi"
mergeDefaultEvictionSettings: true
maxPods: 110
```

The file supports the fields shown above, `cgroupDriver`, `enforceNodeAllocatable`, `systemReservedCgroup`, `kubeReservedCgroup`, and `podPidsLimit`. Reservations also accept `pid`. The `KUBERNETES_NODE_MAX_PODS`, `KUBERNETES_NODE_EVICTION_HARD`, and `KUBERNETES_NODE_CGROUP_DRIVER` settings take precedence over their file values. With `mergeDefaultEvictionSettings: true`, omitted hard thresholds use their defaults.

The node uses the cgroup driver reported by the CRI runtime at startup. If the runtime omits this setting, `cgroupDriver` selects `systemd` or `cgroupfs` and defaults to `cgroupfs`. Pod sandbox requests use the corresponding QoS and Pod cgroup paths.

`enforceNodeAllocatable: [pods]` is the default. It applies the host and Kubernetes reservations to the aggregate Pod cgroup. `podPidsLimit` sets a process limit for each Pod. The `systemd` backend uses `busctl` and `systemctl` to manage slices; the `cgroupfs` backend manages the mounted controllers directly. Both backends apply Pod CPU, memory, and huge page limits and release Pod cgroups during cleanup.

The stats summary reports CPU and memory for the aggregate Pod cgroup under `systemContainers`. With Pod allocatable enforcement enabled, the hard memory threshold also applies to the memory available in that cgroup. This lets the node respond to Pod memory pressure while preserving the configured reservations.

Add `system-reserved` or `kube-reserved` to enforce the corresponding reservation on its configured existing cgroup. The `system-reserved-compressible` and `kube-reserved-compressible` modes apply CPU shares to those groups. For example, a systemd node can use `systemReservedCgroup: /system.slice` with `enforceNodeAllocatable: [pods, system-reserved-compressible]`. The `none` mode selects an empty enforcement set.

## CPU Manager

The default `cpuManagerPolicy: none` lets the operating system schedule container threads. Set the policy to `static` to assign exclusive logical CPUs to containers in Guaranteed Pods with integer CPU requests. The node discovers socket, NUMA, core, and cache topology from Linux sysfs and maintains assignments in `cpu_manager_state` beside the Pod data directory.

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
cpuManagerPolicy: static
cpuManagerReconcilePeriod: 10s
reservedSystemCPUs: "0,4"
cpuManagerPolicyOptions:
  full-pcpus-only: "true"
```

`reservedSystemCPUs` replaces the CPU quantities in `systemReserved` and `kubeReserved`. Choose CPU IDs present on the node. The static policy requires a nonzero CPU reservation. To change the policy or online CPU set, drain the node and archive the checkpoint before restarting.

The policy supports `full-pcpus-only`, `strict-cpu-reservation`, `prefer-align-cpus-by-uncorecache`, and `distribute-cpus-across-numa`. The last option is controlled by `CPUManagerPolicyBetaOptions`. The `align-by-socket` and `distribute-cpus-across-cores` options use `CPUManagerPolicyAlphaOptions`. Exclusive containers use their assigned CPU set with CFS quota disabled by default. The node reconciles shared CPU sets at the configured interval.

With `PodLevelResourceManagers` enabled, a Topology Manager policy other than `none`, and `topologyManagerScope: pod`, the node allocates a CPU pool for the Pod and partitions it among its containers. The static CPU policy reports in-place resize requests for Guaranteed Pods as infeasible.

## Topology Manager

Topology Manager coordinates CPU and memory placement across NUMA nodes. The default `none` policy leaves placement to the individual resource managers. `best-effort` uses the preferred alignment when available, `restricted` admits Pods with a preferred alignment, and `single-numa-node` requires alignment on one NUMA node. The default `container` scope chooses alignment for each container. The `pod` scope chooses a common alignment for the Pod.

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
cpuManagerPolicy: static
systemReserved:
  cpu: "1"
topologyManagerPolicy: restricted
topologyManagerScope: pod
topologyManagerPolicyOptions:
  prefer-closest-numa-nodes: "true"
```

The `prefer-closest-numa-nodes` option uses Linux NUMA distance information to choose among equal size affinities. `max-allowable-numa-nodes` sets the node count limit, which defaults to 8. The CPU option `align-by-socket` is incompatible with `single-numa-node`.

## Memory Manager

The default `memoryManagerPolicy: None` leaves memory placement to Linux. The `Static` policy reserves memory and huge pages for Guaranteed Pods by NUMA group and passes the selected nodes to the runtime through `cpuset.mems`. CPU and memory hints participate in the same Topology Manager decision. The node keeps reservations in `memory_manager_state` beside the Pod data directory.

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
systemReserved:
  memory: "512Mi"
memoryManagerPolicy: Static
reservedMemory:
  - numaNode: 0
    limits:
      memory: "612Mi"
topologyManagerPolicy: restricted
topologyManagerScope: pod
```

The sum of `reservedMemory` for `memory` equals system and kube reservations plus the hard `memory.available` eviction threshold. The example uses the default 100Mi threshold. Spread the reservation across the NUMA nodes present on the machine. To change the node topology or reservations, drain the node and archive the checkpoint before restarting.

## Device plugins

Device plugins register through the legacy `kubelet.sock` socket or the shared plugin registration directory. The node watches device health and reports capacity and allocatable quantities on the Node. Device hints participate in the Topology Manager decision alongside CPU and memory hints.

By default, the device socket and `device_manager_state` checkpoint live beside the Pod data directory. Set `KUBERNETES_NODE_DEVICE_PLUGIN_DIRECTORY` to use a specific device plugin directory, such as `/var/lib/kubelet/device-plugins`. The shared registry uses `KUBERNETES_NODE_CSI_PLUGIN_REGISTRATION_DIRECTORY` when configured.

The node retains allocations across restarts, reuses devices from completed init containers, and passes plugin mounts, environment variables, device paths, annotations, and CDI names to the container runtime. Plugins that request a pre-start call receive it before each container start. A disconnected plugin marks its devices unhealthy while the node waits for it to return.

## PodResources API

Node-local clients can query the PodResources v1 gRPC service through `pod-resources/kubelet.sock` beside the Pod data directory. Set `KUBERNETES_NODE_POD_RESOURCES_DIRECTORY` to choose another directory, such as `/var/lib/kubelet/pod-resources`. Mount the directory into a monitoring container so the client can reconnect after a node restart.

`List` returns active Pods and their container assignments. `Get` returns one Pod by namespace and name. `GetAllocatableResources` reports the node's allocatable CPUs, memory blocks, and healthy devices. Compare it with `List` to determine which resources are available for new assignments. The service also exposes the v1alpha1 device listing for existing clients.

CPU and memory entries describe exclusive allocations. With `PodLevelResourceManagers` enabled, Pod level entries include the Pod's resource pool and overlap with exclusive container entries. DRA entries identify the claim, driver, pool, device, and CDI names. The service shares a limit of 100 requests per second with a burst of 10 across its versions.

## Resource health

The `ResourceHealthStatus` feature gate is enabled by default in v1.36 and later. Container status includes the health of assigned device plugin and DRA resources in `allocatedResourcesStatus`. Device plugin health follows the plugin's registration and device reports.

DRA drivers can advertise `v1.DRAResourceHealth` or `v1alpha1.DRAResourceHealth` to stream health changes. The node marks a device's health Unknown when its report expires. The default timeout is 30 seconds and a driver can supply a timeout for each device. `ResourceHealthStatusMessage` controls the optional message in each health entry.

## Node credentials

The API server recognizes kubelet identities in `system:nodes` with names of the form `system:node:<node-name>`. Node authorization follows the Pods assigned to that node, including their referenced Secrets, ConfigMaps, claims, volumes, and service accounts. RBAC grants remain additive. NodeRestriction checks node writes, mirror Pods, leases, CSI nodes, resource slices, and Pod-bound token requests.

The `ServiceAccountNodeAudienceRestriction` feature gate defaults to enabled. Token audiences must appear in a Pod's projected token sources or a CSI driver's token requests. An explicit RBAC grant for `request-serviceaccounts-token-audience` can authorize an additional audience for the named ServiceAccount.

Set `KUBERNETES_NODE_NETWORK_API_TOKEN` to a separate credential for the bundled DNS and network-policy services. Bind its ServiceAccount to `system:dns` and `system:node-network-policy` with ClusterRoleBindings. These services read cluster-wide Pod and Namespace data. The node API credential remains scoped to kubelet operations.

The built-in network-policy backends retain the Pod fields used for policy
selection, addresses and named ports. They read Pod snapshots in pages. Healthy
watches resume from a completed resource version and replay the latest revision
when needed. A safety relist runs every 45 to 60 minutes. Expired versions and
partial events prompt an earlier relist.
Pods with identical generated rules share a kernel chain and its counters.

## Pod hostnames and hosts files

The node mounts a Pod-specific `/etc/hosts` file when the Pod has an address.
It includes each Pod IP, the short hostname, the qualified name when a subdomain
is set, and entries from `hostAliases`. Host-network Pods use the node's hosts
file as their base. A container can supply its own `/etc/hosts` volume mount.

`setHostnameAsFQDN` sets the kernel hostname to the qualified name when a
subdomain is present. `hostnameOverride` sets the hostname independently and
is available by default in v1.37. To use `hostnameOverride`, leave both
`hostNetwork` and `setHostnameAsFQDN` off.

The controller manager checks Node Ready conditions and Node Lease renewals every five seconds. A Node with a Ready condition has a 50-second monitoring grace period. A Node awaiting its first Ready condition has a 60-second startup grace period. A change in the Ready heartbeat or a newer Lease renewal refreshes the local observation time.

When a Node stops reporting, the controller marks Ready and pressure conditions Unknown. It preserves NetworkUnavailable, which is managed separately. It reconciles scheduling taints for readiness, pressure, network availability and cordoned Nodes. Running Pods on an unready Node receive a false Ready condition.

## Eviction

The controller applies readiness NoExecute taints using zone health and a rate of 0.1 Nodes per second. A partially disrupted zone with at most 50 Nodes pauses these evictions. Larger partially disrupted zones use 0.01 Nodes per second. When every zone is fully disrupted, the controller removes its readiness NoExecute taints and pauses their eviction. A Node that changes between not-ready and unreachable gets the matching taint at once, outside the rate limit.

Pod admission adds 300-second tolerations for the not-ready and unreachable taints when the Pod omits a matching toleration. An explicit toleration can set a different duration or tolerate the taint indefinitely. The taint eviction controller tracks deadlines, cancels pending eviction when taints are removed, and records a DisruptionTarget condition before requesting graceful deletion.

The label `node.kubernetes.io/exclude-disruption` excludes a Node from zone disruption calculations. Controllers run under the controller manager's leader Lease.

## Pod updates

Assigned Pods are listed before watching from the list's resource version.
An expired watch triggers a fresh list and reconciliation of orphaned
runtime state. Pod work runs per UID, and newer resource versions take
precedence when periodic resync overlaps a watch update.

Pod updates can change container images, reduce active deadlines, add tolerations, and remove scheduling gates. Existing tolerations can change their duration. While a Pod has scheduling gates, updates can also add node selector entries and tighten required node affinity. Resource changes use the Pod resize subresource.

## In-place resource resizing

Use `PATCH` or `PUT` on `pods/<name>/resize` to update CPU and memory requests and limits. Pod-level resizing is enabled by default in v1.36 and v1.37. Set `InPlacePodLevelResourcesVerticalScaling=false` in `KUBERNETES_FEATURE_GATES` to disable it on the control plane.

The node advertises `InPlacePodLevelResourcesVerticalScaling` in `status.declaredFeatures`. Bound Pod updates to Pod-level resources require that declaration. Set `KUBERNETES_NODE_POD_LEVEL_RESIZE=false` to disable Pod-level resizing on a node. The scheduler accounts for requested, allocated, and reported resources while a resize is in progress. The node reports `PodResizePending` while waiting for capacity and `PodResizeInProgress` while applying the change.

## Container logs

Local storage checks reuse successful container log paths for up to 60 seconds.
The cache holds up to 4,096 paths and refreshes entries when containers disappear
or their log directories become unreadable.

Non-following log tails return up to the requested number of CRI records while the container continues writing. Following requests continue with newly written records.

Use `kubectl logs POD`, `kubectl logs -f POD`, or `kubectl logs POD --previous` to read container output. The API authorizes access to `pods/log` and forwards requests to the node's authenticated endpoint. The endpoint supports timestamps, tail lines, time filters, byte limits, and following through log rotation.

WebSocket clients can read the same log stream using the default protocol, `binary.k8s.io`, or `base64.binary.k8s.io`. The API sends an initial empty message, streams the log bytes, and closes the connection when the log ends. Closing the client connection also stops the node request.

Container creation and startup produce the normal `Created` and `Started` Pod Events. Each Event identifies its container through the involved object's field path.

Configure the node's stats TLS certificate, key, and `KUBERNETES_NODE_STATS_BEARER_TOKEN`. Set the matching `KUBERNETES_API_NODE_BEARER_TOKEN` and, for a private CA, `KUBERNETES_API_NODE_TLS_CA_FILE` on the API server. The API uses the Node's advertised endpoint.

Logs live under `/var/log/pods` by default. Set `KUBERNETES_NODE_POD_LOGS_DIRECTORY` to an absolute dedicated directory to change the location. The node checks running container logs every ten seconds, rotating at 10 MiB and retaining five files per container by default. Set `KUBERNETES_NODE_CONTAINER_LOG_MAX_SIZE_BYTES` and `KUBERNETES_NODE_CONTAINER_LOG_MAX_FILES` to adjust retention. Older rotated files are compressed, and orphaned Pod log directories are collected during resync.

Set `KUBERNETES_TAINT_TOLERATION_COMPARISON_OPERATORS=true` to enable the upstream alpha `Lt` and `Gt` toleration operators. The Node taint value is compared with the toleration value as a canonical signed 64-bit decimal integer. The gate applies to admission, scheduling, DaemonSets and taint eviction.

## Node system logs

The node system-log endpoint serves `/logs/` from `/var/log` by default. Set `KUBERNETES_NODE_SYSTEM_LOGS_DIRECTORY` to an absolute directory to choose its contents. Access through the API uses `nodes/proxy` authorization and the configured node bearer token. Set `enableSystemLogHandler` or `enableDebuggingHandlers` in the kubelet configuration to control the endpoint.

## Pod user namespaces

Set `spec.hostUsers: false` to give a Linux Pod its own user namespace. The node selects a distinct UID and GID range, saves it in the Pod directory, and restores it when the node agent restarts. The runtime handler must advertise user namespace support through CRI. The runtime and the filesystems used by Pod volumes must support ID mapped mounts.

The default allocation is 65,536 IDs per Pod. Set `userNamespaces.idsPerPod` in the node configuration to use a larger multiple of 65,536. The node uses the same setting for every allocation and checks that the range covers its configured maximum Pod count.

The node follows Kubernetes range discovery: when the `kubelet` account and `getsubids` are available, matching subordinate UID and GID ranges supply the allocation pool. Otherwise, the default pool starts at `idsPerPod` and reserves the final `idsPerPod` IDs. A configured range starts on an `idsPerPod` boundary, has a matching length multiple, and covers at least `maxPods × idsPerPod` IDs. Drain the node before changing its range or ID count.

For example, this configuration allocates 1,048,576 IDs per Pod:

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
userNamespaces:
  idsPerPod: 1048576
```

The `UserNamespacesHostNetworkSupport` gate enables the alpha combination of user namespaces and host networking. Enable it on the API server and nodes; the runtime must also advertise host network support. Host PID and IPC namespaces and raw block volume devices are reserved for Pods using host users.

## Image volumes

The node resolves image-volume references through the container image pull path. The CRI mount carries the resolved image reference, the user-specified reference, Pod annotations, and any image subpath. The runtime mounts the image read-only. Images referenced by active Pods remain protected during image garbage collection.

With `RuntimeClassInImageCriApi` enabled, image operations include the RuntimeClass handler. Pull records and image collection track handler-specific image identities. Mounted image IDs remain protected when a tag changes.

## Volume mount options

Set `readOnly: true` and `recursiveReadOnly: Enabled` to make a mount and its submounts read only. The selected runtime handler must advertise support through CRI. `IfPossible` uses recursive read only when the handler supports it and otherwise uses an ordinary read only mount. The container status reports the effective mode. Recursive read only requires private mount propagation.

`subPathExpr` expands `$(VARIABLE)` references using the container environment. `$$` produces a literal dollar sign. The node reports a container configuration error when a referenced variable is unset or empty.

The node creates missing subPath directories inside the volume using the volume root's permissions. Existing files and directories retain their permissions. The node resolves and pins each mount source within the volume.

Enable `VolumeBindMountOptions=true` on the API server and nodes to use `bindMountOptions` on volume mounts. Linux accepts `noexec`, `nodev`, and `nosuid`, each once. Nodes advertise the feature when the CRI runtime reports mount option support, and the scheduler selects a compatible node. The node passes the options to the runtime for each container mount.

Enable `EmptyDirVolumeMode=true` on the API server and nodes to set `emptyDir.mode` on Linux. Use a numeric Unix mode from `0` through `01777`; the default is `0777`. For a shared temporary directory, `01777` sets the sticky bit. `fsGroup` can add group permissions and the setgid bit.

## Environment files

`env[].valueFrom.fileKeyRef` reads a key from a file in an `emptyDir` volume. An init container can write the file before an application container starts. Values use single quotes, can span lines, and preserve their contents literally. Blank lines and comments are accepted. Set `optional: true` to skip an absent or empty key. The `EnvFiles` gate is enabled by default.

## CSI migration

The scheduler, controller, and node translate supported in-tree volume sources to
CSI. The mapping covers AWS EBS, GCE PD, Azure Disk, Azure File, Cinder,
Portworx, and vSphere. The corresponding CSI driver supplies attachment and
mount operations through its registered endpoints.

The controller translates legacy StorageClass parameters and topology
constraints for provisioning. It records the original provisioner and the CSI
driver in the migration annotations. Nodes use the translated volume identity
and Secret references for staging, publishing, and expansion.

## FlexVolume drivers

The node service and volume controller discover installed FlexVolume executables
under `/usr/libexec/kubernetes/kubelet-plugins/volume/exec` on Linux or
`C:\usr\libexec\kubernetes\kubelet-plugins\volume\exec` on Windows. Set
`KUBERNETES_FLEX_VOLUME_PLUGIN_DIR` on each process to use a different directory.
For a driver named `example.com/storage`, install its executable in
`example.com~storage/storage` beneath that directory. Windows also supports
`.exe`, `.ps1`, `.cmd`, and `.bat` driver files.

Drivers advertise attachment, ownership, SELinux relabeling, metrics, and
filesystem expansion capabilities through `init`. Attachment-capable drivers
run on the controller and the nodes that use the volume. The node shares device
mounts between Pods and releases them after the final Pod is removed. Drivers
can receive volume options, Pod identity, and Secret references during mounting.

For bound volumes, enable `allowVolumeExpansion` on the StorageClass to expand
the device and, when the driver requests it, the filesystem. Linux supports
the standard ext3, ext4, XFS, and Btrfs filesystem resize tools as a fallback
when a driver delegates filesystem expansion.

## Fibre Channel volumes

Linux nodes support inline Fibre Channel volumes and bound PersistentVolumes
with `targetWWNs` and `lun`, or with `wwids`. Filesystem and raw block claims
use the node's Fibre Channel devices. Multipath devices are shared across Pods,
and the final reference releases the device. Filesystem mounts honor volume
mount options and `fsGroup`.

The node uses the host's SCSI and multipath facilities, including `mount`,
`wipefs`, `blkid`, `mkfs`, `blockdev`, and `multipath`. It checks device
signatures before formatting an unformatted writable device. Configure Fibre
Channel access and multipath on the host before scheduling these volumes.

## Local PersistentVolumes

Linux nodes bind-mount local directory volumes into each Pod. Filesystem volumes backed by a block device share a device mount, while raw block volumes are passed to the runtime as devices. Local filesystem statistics are available through the node stats endpoint.

The node uses `mount`, `umount`, `wipefs`, `blkid`, and `mkfs` for local device volumes. An unformatted device is formatted with the requested filesystem type, or ext4 by default. Existing signatures are preserved, and read-only requests require a formatted device. The last Pod using a device releases its shared mount.

Use `fsGroupChangePolicy: OnRootMismatch` to skip ownership traversal when the volume root already has the requested group and permissions. Local PVs use node affinity to select the node containing the source path.

On Linux with user namespaces enabled, run the directory-mount check in an isolated mount namespace with `unshare --user --map-root-user --mount --propagation private env KUBERNETES_LOCAL_VOLUME_LIVE=true npx tsx --test tests/storage/local-volume-live.test.ts`.

## Projected volumes

Pod volumes select one source and use unique DNS label names. A volume with
only a name defaults to `emptyDir`. Admission validates CSI driver names,
PersistentVolume handles and secret references, along with host paths, iSCSI
fields, and the files in Secret and ConfigMap volumes.

Downward API resource references work in environment variables and volume files.
Missing or zero CPU, memory, and ephemeral-storage limits use the Pod-level
limit when available, then the node's allocatable resource. A zero divisor
defaults to one.

Projected volumes publish files through an atomic `..data` link. Top-level links expose files and directories, and later sources take precedence when implicit keys overlap. The node repairs missing links during reconciliation and preserves the previous generation if publication fails.

`ClusterTrustBundle`, `ClusterTrustBundleProjection`, and `PodCertificateRequest`
are enabled by default in v1.37. Set their values in `KUBERNETES_FEATURE_GATES`
on the control plane and nodes to select the desired behavior.
`ClusterTrustBundleProjection` requires `ClusterTrustBundle`. When a projection
gate is disabled, new workloads omit that projection and existing workloads
retain fields already in use. `KUBERNETES_FEATURE_GATE_VERSION` selects the
v1.35, v1.36, or v1.37 gate defaults.

Set `KUBERNETES_FEATURE_GATES=AtomicWriteVolumeUserFields=true` on the control plane and nodes to enable per-file ownership through `defaultUser` and item-level `user` fields. ServiceAccount tokens, trust bundles, and Pod certificates use mode `0600` when a file owner or `fsGroup` is configured. A read-only volume's group permissions are applied during publication.

The authenticated node endpoints `/pods` and `/runningpods/` expose the
desired Pod specifications and the runtime's running Pod identities and
containers, respectively. They are available through the API server's Node
proxy when the node streaming credentials are configured.

## Service environment variables

Containers receive the Kubernetes API Service address and port in their
environment. Other Services in the Pod's namespace are included when
`enableServiceLinks` is enabled. The node reads the Service cache when it
starts the container. Explicit container environment variables take precedence
and can reference Service variables during expansion.

## HTTP probes and lifecycle hooks

The node checks for due probes each second. Liveness probes default to a
10-second period, three consecutive failures, and a one-second timeout.
Configure a shorter period when a workload needs faster detection.

~~~yaml
livenessProbe:
  httpGet:
    path: /healthz
    port: 8080
  periodSeconds: 1
  failureThreshold: 3
  timeoutSeconds: 1
  terminationGracePeriodSeconds: 2
~~~

The example detects an endpoint that fails immediately in about three seconds.
Probe timeouts, container shutdown, and restart backoff can add time before the
replacement is running. The probe's termination grace period overrides the Pod's
value.

HTTP and HTTP/2 checks follow redirects to the same hostname for up to ten
requests. A redirect to another hostname returns the original response.
Probe checks read up to 10 KiB of response data within their timeout.
Lifecycle hooks accept HTTP responses of any status and support the
upstream HTTPS-to-HTTP fallback for a plaintext server.

Set `GRPCContainerProbeTLS=true` and `H2CContainerProbe=true` in
`KUBERNETES_FEATURE_GATES` on the API server and nodes to enable gRPC TLS
and cleartext HTTP/2 probes. Set `ContainerStopSignals=true` to use
`lifecycle.stopSignal` with a declared `spec.os.name`. The API validates
signals for the selected operating system, and the node passes the signal to CRI.

Probe and lifecycle handlers validate their action, port, timing, and
container placement. Restartable init containers can use these handlers
alongside regular containers.

## Termination messages

The node mounts a writable termination file at each container's
`terminationMessagePath` and reports its contents in the terminated state.
`FallbackToLogsOnError` uses the last 80 log lines when a failed container's
file is empty. File and log messages have bounded sizes.

## In-place memory resizing

The node checks current Pod and container memory usage before applying a lower
memory limit. A resize waits until usage is below each requested limit.
Pod usage comes from the managed cgroup or the runtime's Pod statistics.
Container usage comes from CRI statistics.

## Kubelet DNS configuration

Configure Pod DNS through the standard KubeletConfiguration fields.

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
clusterDomain: cluster.local
clusterDNS:
  - 10.96.0.10
resolvConf: /etc/resolv.conf
```

Set `KUBERNETES_NODE_BUNDLED_DNS=false` when DNS is provided by another
service. The existing `KUBERNETES_CLUSTER_DOMAIN` and
`KUBERNETES_NODE_RESOLV_CONF` settings override the corresponding fields.
`KUBERNETES_NODE_CLUSTER_DNS` accepts comma-separated IPv4 and IPv6 addresses
and overrides `clusterDNS`. An empty `resolvConf` selects loopback DNS for
Pods using the node resolver. An empty `clusterDNS` list follows the Pod's
node-resolver fallback.

## Kubelet timing configuration

The node accepts `syncFrequency`, `nodeStatusUpdateFrequency`,
`nodeStatusReportFrequency`, and `nodeLeaseDurationSeconds` in
KubeletConfiguration. Durations use Go syntax, such as `30s` and `5m`.
Node status is published when it changes and periodically at the report
frequency. Lease renewal defaults to one quarter of the lease duration.

Set `KUBERNETES_NODE_POD_RESYNC_INTERVAL_MS`,
`KUBERNETES_NODE_STATUS_INTERVAL_MS`,
`KUBERNETES_NODE_STATUS_REPORT_INTERVAL_MS`, or
`KUBERNETES_NODE_LEASE_DURATION_SECONDS` to override the corresponding
configuration. `KUBERNETES_NODE_LEASE_RENEW_INTERVAL_MS` sets the renewal
interval directly.
