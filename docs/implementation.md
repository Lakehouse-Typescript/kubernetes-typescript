# Current implementation

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

On this page

- [Service endpoints and scheduling](#service-endpoints-and-scheduling)
- [Node and network services](#node-and-network-services)
- [Workload controllers](#workload-controllers)
- [Metrics and autoscaling](#metrics-and-autoscaling)
- [Events](#events)
- [Workload scheduling](#workload-scheduling)
- [Resource management](#resource-management)
- [Workload reconciliation](#workload-reconciliation)
- [API discovery](#api-discovery)
- [Project direction](#project-direction)

## Service endpoints and scheduling

The Service endpoint controller processes up to five Services concurrently by default.
Set `KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS` to a value from 1 through 50 to tune
the worker count. Updates for the same Service remain ordered, and a retry for one
Service leaves other Services available to workers.
Pod watches retain endpoint fields and queue changes to those fields. Selector
changes retain the previous labels so both sets of Services are reconciled.

PriorityClass admission validates user-defined and system-critical classes, enforces
default-class uniqueness and immutable values, and resolves each Pod's priority and
preemption policy. The scheduler selects pending Pods by descending priority, with
creation time breaking ties. When placement requires preemption, the scheduler
selects a minimal set of lower-priority Pods, nominates the node and honors
termination grace periods. It prefers candidates with fewer PodDisruptionBudget
violations. A budget guides selection and still permits preemption.

## Node and network services

The node agent registers a worker, maintains its coordination Lease and reported status,
watches assigned Pods, and drives their CRI sandbox and container lifecycle. Static Pods
load from YAML or JSON files and a YAML or JSON HTTP manifest, keep a stable local
runtime identity, and publish mirror Pods owned by their Node. Mirror deletion leaves
the local Pod running while the next source sync restores its API representation. The
agent runs ordinary init containers in order, supports restartable init containers as
sidecars, applies container restart backoff, evaluates exec, HTTP, TCP, and gRPC
startup, readiness, and liveness probes, and reports Pod conditions and container
states.

Pod ephemeral containers are added through the v1.37 `ephemeralcontainers` subresource,
validated as append-only entries, started through CRI before init processing, and
reported in their own status list. `targetContainerName` connects an ephemeral container
to the target container's CRI PID namespace. Per-container restart policies and ordered
exit-code rules control container restarts. The `RestartAllContainers` action restarts
init and application containers while preserving the Pod sandbox, IP, and prepared
volumes. Pod-local storage includes `emptyDir`, `hostPath`, ConfigMap, Secret, Downward
API, and projected volumes, with atomic projection updates, ServiceAccount token
rotation, environment references, command and argument expansion, `subPath`, and mount
propagation.

A 10-second node-local check measures CRI writable layers, container logs, and local
volumes, enforcing container and Pod ephemeral-storage limits plus disk-backed
`emptyDir.sizeLimit` through standard Pod eviction status and warning events. Node
status reports memory, disk, inode, and configured PID pressure; hard pressure checks
use node and runtime filesystems, populate ephemeral-storage capacity and allocatable,
and rank one eviction candidate per check. Set
`KUBERNETES_NODE_STORAGE_CHECK_INTERVAL_MS` to adjust the check interval. CRI sandbox
addresses feed Pod IP status and Downward API projections.

The generic CRI v1 client provides typed sandbox, container, status, image,
storage-statistics, and synchronous exec operations, with a cached v1 compatibility
handshake, bounded and cancellable calls, and independently configurable endpoints.
Image pulls resolve Pod registry Secrets and configured exec providers through CRI. The
node agent discovers CSI node plugins, records their node IDs and topology, resolves
PVC-backed and inline ephemeral CSI volumes, stages and publishes them through the CSI
v1 Node service, maps block volumes to CRI devices, and unpublishes and unstages them
before Pod data cleanup.

CSI mount records persist per Pod, active Pods replay stage and publish during
reconciliation after restart, and resync cleans mounts for UIDs absent from the API and
configured static Pod sources. The control plane assigns the newest default StorageClass
to claims and binds compatible static PersistentVolumes to Immediate claims by class,
capacity, access modes, selectors, and volume mode, recording both sides of the binding.
Claims that name a volume and volumes reserved for a claim bind in either binding mode.
Each reconciliation indexes volume names and claim reservations. Stable bindings reuse
their snapshots, and changes refresh the volume and claim lists before reclamation.
The scheduler checks persistent-volume node affinity, selects topology-compatible static
volumes for WaitForFirstConsumer claims, prebinds each selected volume, and publishes
the selected-node annotation for external dynamic provisioners.

CSI drivers that opt into capacity scheduling are filtered through matching
CSIStorageCapacity records and StorageClass allowedTopologies. Scheduler resource fit
accounts for restartable init-container sidecars, Pod-level CPU, memory, and hugepage
requests, Pod overhead, and Node Pod-slot capacity. The scheduler scores preferred node
affinity and `PreferNoSchedule` taints with upstream default weights of 2 and 3,
alongside resource-fit weight 1. Explicit topology spread constraints filter
`DoNotSchedule` skew and score `ScheduleAnyway` rules, honoring `minDomains`,
`matchLabelKeys`, and node affinity and taint inclusion policies.

Pods that omit spread constraints use the default scheduler's hostname (`maxSkew:
3`) and zone (`maxSkew: 5`) rules with selectors derived from matching Services and
supported controller owners. Inter-pod affinity filters required co-location and
anti-affinity across topology domains, enforces symmetric hard anti-affinity, allows the
first Pod in a self-affine group, and scores preferred rules with upstream default
weights. Namespace selectors and `matchLabelKeys` and `mismatchLabelKeys` use live
Namespace and Pod labels. The scheduler filters host-port collisions across assigned
Pods using protocol and host IP, accounts for host-network port defaults, and reserves
ports from restartable init-container sidecars.

The Service control plane allocates ClusterIPs, dual-stack addresses, NodePorts, and
LoadBalancer health-check ports with restart-safe transactional reservations. Ready
ServiceCIDRs supply ClusterIPs, and IPAddress objects record their owners. The [Service
address guide](service-cidr-allocation.md) covers configuration and range cleanup. The
endpoint controller watches Services, Pods, and Nodes and reconciles selector-based
Services into core `Endpoints` and `EndpointSlices`, including named target-port
resolution, per-family Pod addresses, readiness and termination conditions, and Pod
hostname and node-zone metadata.

Run the Windows Service proxy from an elevated PowerShell session with Node.js and
Windows PowerShell available:

```powershell
$env:KUBERNETES_API_SERVER = "https://api.example.test:6443"
$env:KUBERNETES_NODE_NAME = "worker-1"
$env:KUBERNETES_SERVICE_PROXY_API_TOKEN = "read-only proxy token"
$env:KUBERNETES_SERVICE_PROXY_WINDOWS_NETWORK = "cluster-network"
npm run start:proxy
```

Windows selects `kernelspace` by default. The network name can also be supplied through
`KUBE_NETWORK`. For an overlay network, set
`KUBERNETES_SERVICE_PROXY_WINDOWS_SOURCE_VIP` to the configured source VIP. Set
`KUBERNETES_SERVICE_PROXY_WINDOWS_DSR=true` to enable direct server return for ClusterIP
traffic. The proxy reuses CNI-owned local endpoints and manages its own remote endpoints
and HCN load balancers. HCN NodePorts listen on node addresses. The proxy omits ingress
VIPs for Services with `loadBalancerSourceRanges` and reports the configuration. HCN
requires a common backend port for each Service port, so Services with differing
resolved backend ports are reported and omitted.

To run the Windows HCN integration test, set `KUBERNETES_TEST_HCN_NETWORK` to an
isolated L2Bridge test network and provide `KUBERNETES_TEST_HCN_VIP` and
`KUBERNETES_TEST_HCN_ENDPOINT` from that test environment. Run `npm test` from an
elevated session. The test creates and removes its own HCN resources.

Run the Linux Service proxy on each worker after building the project:

```sh
KUBERNETES_API_SERVER=https://api.example.test:6443 \
KUBERNETES_NODE_NAME=worker-1 \
KUBERNETES_SERVICE_PROXY_API_TOKEN='read-only proxy token' \
npm run start:proxy
```

The proxy watches Services, `discovery.k8s.io/v1` EndpointSlices, and its Node, then
programs IPv4 and IPv6 rules for ClusterIP, NodePort, ExternalIP, and LoadBalancer
ingress addresses. It balances ready endpoints, supports `ClientIP` affinity and
internal and external traffic policies, and uses local serving endpoints during
external-policy termination. EndpointSlice topology hints and `PreferSameZone` traffic
distribution select same-zone endpoints when node and endpoint topology is available,
with a cluster-wide fallback for partial topology hints. LoadBalancer source ranges
filter LoadBalancer VIP traffic. Configure destination CIDRs to restrict
NodePort traffic.

For LoadBalancer Services using `externalTrafficPolicy: Local`, the proxy serves each
`healthCheckNodePort` over HTTP at `/healthz`, returning success when local ready
endpoints and proxy synchronization are healthy. Set
`KUBERNETES_SERVICE_PROXY_NODE_PORT_ADDRESSES` to a comma-separated CIDR list to
restrict NodePort and health-check listeners; when unset, `iptables` matches all local
node addresses and `nftables` uses the Node primary addresses. The API bootstrap
provides the read-only `system:node-proxier` ClusterRole, including access to Node
topology; bind it to the proxy user or ServiceAccount with a ClusterRoleBinding.

The node provides the selected Linux networking tools and `CAP_NET_ADMIN`.
`KUBERNETES_SERVICE_PROXY_MODE` selects `iptables` (the default), `nftables`, or `ipvs`;
`KUBERNETES_SERVICE_PROXY_MIN_SYNC_PERIOD_MS` coalesces endpoint updates (default
`1000`), and `KUBERNETES_SERVICE_PROXY_SYNC_INTERVAL_MS` sets its periodic
reconciliation interval (default `30000`). `KUBERNETES_SERVICE_PROXY_REQUEST_TIMEOUT_MS`
configures API request timeouts. The `KUBERNETES_SERVICE_PROXY_IPTABLES`,
`KUBERNETES_SERVICE_PROXY_IPTABLES_SAVE`, `KUBERNETES_SERVICE_PROXY_IPTABLES_RESTORE`,
and matching `KUBERNETES_SERVICE_PROXY_IP6TABLES*` variables select the host command
paths. `KUBERNETES_SERVICE_PROXY_NFT` selects the nft binary. The nftables backend uses
kernel 5.13 or newer and nft 1.0.0 or newer, with non-loopback NodePort addresses and
persistent session-affinity sets.

The node agent enforces `networking.k8s.io/v1` NetworkPolicies on Linux. It watches
NetworkPolicies, Namespaces, and Pods, resolves label selectors and named ports, and
applies dual-stack ingress and egress rules before starting Pod containers. The
configured CNI path should send Pod packets through host netfilter hooks. Embedders can
pass a CNI-specific backend through `NodeAgentOptions.networkPolicyBackend`.

The default backend uses `iptables-save`, `iptables-restore`, and their IPv6
equivalents. Set `KUBERNETES_NETWORK_POLICY_MODE=nftables` to use native nftables. Both
backends require `CAP_NET_ADMIN`. Set `KUBERNETES_NETWORK_POLICY_IPTABLES_SAVE`,
`KUBERNETES_NETWORK_POLICY_IPTABLES_RESTORE`,
`KUBERNETES_NETWORK_POLICY_IP6TABLES_SAVE`,
`KUBERNETES_NETWORK_POLICY_IP6TABLES_RESTORE`, or `KUBERNETES_NETWORK_POLICY_NFT` to
select command paths. When the backend changes, the node installs the new rules before
removing its previous rules.

## Workload controllers

The shared replica controller manages `apps/v1` ReplicaSets and `core/v1`
ReplicationControllers. It claims matching orphan Pods, releases Pods that fall outside
the selector, scales owned Pods to the desired replica count, honors Pod finalizers
during cleanup, and reports observed, fully labeled, ready, available, and terminating
replica status.
Scale-down groups sibling controllers and uses a bounded Pod label index to
evaluate node distribution. The index follows Pod changes during the pass.

Deployments, ReplicaSets, ReplicationControllers, StatefulSets, and custom resources
configured with scale paths expose scale subresources. Scale reads return desired and
observed replica counts and the workload selector; writes change only the desired count
and use the normal resource-version, admission, and quota flow. Discovery and generated
OpenAPI v2 and v3 documents describe the scale endpoints.

## Metrics and autoscaling

The read-only `metrics.k8s.io/v1` and `v1beta1` APIs serve `NodeMetrics` and
`PodMetrics` from CRI CPU samples and memory working sets. The API server reads
authenticated `/stats/summary` data from node agents and publishes both resources
through discovery and OpenAPI v2 and v3. Set `KUBERNETES_NODE_STATS_ADDRESS` to a
control-plane reachable interface, configure the node stats TLS certificate, key, and
bearer token, and provide the matching API server bearer token and trusted CA through
the `KUBERNETES_API_NODE_*` settings.

The `autoscaling/v2` controller scales registered targets from Resource and
ContainerResource Pod metrics, and uses registered `custom.metrics.k8s.io` and
`external.metrics.k8s.io` APIService providers for Pods, Object, and External metric
sources. It resolves scale subresources from built-in, custom, and aggregated APIs,
retries conflicting updates, and reads selectors from the scale response for aggregated
targets. It combines usable metric recommendations, applies replica bounds and the
default utilization tolerance, publishes HPA metric status, stabilizes recommendations,
and enforces configured scaling policies.

Each reconciliation cycle reads one Pod snapshot per namespace and releases it
after the namespace’s autoscalers have been processed. Scale targets and metrics
are read for each autoscaler. Metrics callbacks receive independent Pod objects.

CPU scaling follows the Kubernetes readiness rules: the initial five minute period
accepts samples only after a full metric window has elapsed since the Ready transition.
The initial readiness delay defaults to 30 seconds. Other resource metrics use running
Pod samples independently of readiness. Missing samples and unready Pods are included
conservatively when calculating scale changes. Utilization uses container requests or,
when `PodLevelResources` is enabled, supported Pod level requests.

Object and External `Value` targets use the count of running, ready Pods. The controller
can scale using available metrics when another source fails, and holds a scale down
during a source outage. `HPAScaleToZero` is enabled by default at feature gate
version 1.37. With the gate enabled, the `ScaledToZero` condition allows the controller
to resume a workload it scaled to zero.

The `scaleUp.tolerance` and `scaleDown.tolerance` fields in HPA behavior set the
respective metric tolerances. Each defaults to the cluster tolerance of 10%.
`HPAConfigurableTolerance` is enabled and locked at feature gate version 1.37.

The controller keeps recommendation and scaling event history in memory, keyed by HPA
identity. It seeds stabilization with the target’s current replica count after startup
and applies each configured policy over its period. Changes to the HPA’s replica bounds
take effect directly.


The API defaults and validates HPA metric targets, replica bounds, and scaling policies.
The controller reports ambiguous selectors through the `ScalingActive` condition and
retries conflicting scale updates with the latest target version.

The controller publishes core/v1 Events for scale changes, target and metric failures,
selector errors, and status updates. Repeated Events share a count; similar messages are
grouped and each object has a rate limit.

## Events

The core/v1 and events.k8s.io/v1 Event APIs share storage. Event references, messages,
reporting components, and legacy timestamps are converted between the two
representations.

Event writes apply the Kubernetes rules for legacy and current Events. The current API
validates event times, series, reporting fields, and immutable fields on updates.

Events expire one hour after their last write by default. Set
`KUBERNETES_API_EVENT_TTL_SECONDS` to change the retention period in seconds, or to `0`
to retain Events indefinitely. Expiration produces deletion notifications for watchers.
The in-memory store shares an expiration timer and processes due Events in batches.

## Workload scheduling

Set `KUBERNETES_FEATURE_GATES` on each control-plane instance to configure the supported
gates with Kubernetes names. For example,
`GenericWorkload=true,TopologyAwareWorkloadScheduling=true,CompositePodGroup=true`
enables hierarchical scheduling. `AllAlpha` and `AllBeta` select defaults for the
corresponding stages, and individual settings take precedence. The existing environment
variables below remain available. Conflicting settings fail at startup.

Set `StatefulSetRecreateStrategy=true` in `KUBERNETES_FEATURE_GATES` to enable
`Recreate` updates for StatefulSets. The gate is available at feature gate version
`1.37` and defaults to `false`, matching Kubernetes v1.37.

To serve the workload APIs, also set
`KUBERNETES_RUNTIME_CONFIG=scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true`
for hierarchical scheduling. Enable the beta version alone for basic and gang
scheduling.

`KUBERNETES_FEATURE_GATE_VERSION` selects the gate lifecycle table for `1.35`, `1.36`,
or `1.37` and defaults to `1.37`. This setting applies to gate evaluation. The served
API baseline remains v1.37. Startup checks identify gates outside the selected version
and list any required dependencies that are missing.

Set `KUBERNETES_GENERIC_WORKLOAD=true` on each control-plane instance to enable group
scheduling. Serve the Workload and PodGroup APIs with
`KUBERNETES_RUNTIME_CONFIG=scheduling.k8s.io/v1beta1=true`. The feature gate defaults to
`false`, following Kubernetes v1.37.

Pods can reference a PodGroup through `spec.schedulingGroup.podGroupName`. A `basic`
policy schedules members on a best-effort basis. A `gang` policy with `minCount` places
the required number of members together, accounting for node resources, affinity, ports,
volumes, and device claims. The scheduler publishes the `PodGroupInitiallyScheduled`
condition and uses group priorities and disruption modes during preemption. The minimum
count can be adjusted as the workload grows or shrinks.

Set `KUBERNETES_TOPOLOGY_AWARE_WORKLOAD_SCHEDULING=true` to enable
`spec.schedulingConstraints.topology` for groups and templates. Each constraint names a
node label key, such as `topology.kubernetes.io/zone`. Members share one label value,
including when a group scales up.

Set `KUBERNETES_COMPOSITE_POD_GROUP=true` to enable hierarchical groups through
`scheduling.k8s.io/v1alpha3`. Composite groups reference their parent with
`spec.parentCompositePodGroupName` and use `gang.minGroupCount` to specify the number of
child groups required together. Leaf PodGroups reference the parent and share the same
workload, priority, and preemption policy. Topology constraints can be combined across
levels. Both options require `KUBERNETES_GENERIC_WORKLOAD=true`, and composite groups
also require topology-aware scheduling. All three default to `false`.

Group protection finalizers retain PodGroups while referenced Pods remain active and
retain composite groups while child groups exist. The controller manager removes these
finalizers as the references finish or are deleted.

The supported versions of mutating admission policies, scheduling resources, lease
candidates, and dynamic resource allocation APIs share their respective collections.
Device requests and slices submitted through `resource.k8s.io/v1beta1` are converted to
the v1 representation for scheduling.

## Resource management

The owner-reference garbage collector watches built-in and custom resources, validates
owner identity by API type, namespace, and UID, and cascades deletion across dependent
objects. Fresh ownership checks read metadata, and periodic sweeps queue dependents
that need reconciliation. Watch changes also queue affected dependents. Delete requests
support `Background`, `Foreground`, and `Orphan` propagation;
foreground deletion honors `blockOwnerDeletion`, while orphan deletion removes the
selected owner's references and internal deletion releases Service allocations and
cleans up CRD objects.

Pod garbage collection reads selection fields from Pods and Nodes, then checks
the current full Pod before deletion. Terminated Pods are selected in eviction
and creation-time order.

Node lifecycle checks read Leases in paged snapshots and confirm stale Leases
before marking Nodes unknown. Node and Pod scans use the fields needed for
reconciliation and read full objects before updates. Taint eviction follows
the same scan pattern and validates current objects before deletion. The server
processes up to 16 evictions concurrently.

Namespace creation adds the `kubernetes` finalizer and starts in the `Active` phase.
Deletion begins with Pods, followed by namespaced content in local and aggregated APIs.
Pods use their configured grace periods, and the controller waits for content finalizers
and successful discovery before releasing the namespace finalizer. Namespace status
reports the standard discovery, group-version parsing, content deletion,
remaining-content, and remaining-finalizer conditions, with deletion errors collected
for retry. The `namespaces/finalize` subresource lets namespace finalizers be updated
independently.

ResourceQuota status reflects each quota's hard limits and observed use. API creates and
updates are checked against namespace quotas for built-in and custom resource counts,
Pod CPU, memory, ephemeral storage and hugepages, PVC storage requests globally and by
StorageClass, Service NodePort and LoadBalancer use, and DRA device requests by
DeviceClass and extended-resource name. DRA `ExactCount`, `All`, and `FirstAvailable`
requests contribute their conservative requested-device totals, while generated Pod
claims are deduplicated against the Pod's extended-resource requests. Claims that omit
the StorageClass count toward the active default class. Pod quota scopes
and priority-class selectors are evaluated during usage accounting.
Each namespace reads the resource types its quotas track. Usage watches follow active
quota specifications and request a fresh reconciliation when they open.
Pod request and limit calculations are shared across each quota evaluation and reuse
read-only Pod fields.

Quota accounting identifies built-in resources by API group and resource name.
VolumeAttributesClass selectors consider the requested, current, and target classes
during a transition.

ResourceClaimTemplates are materialized for Pods and PodGroups. The controller copies
template metadata and device requests into generated ResourceClaims, sets their owner
references and claim-name annotations, and records generated names in Pod and PodGroup
status. Matching PodGroup claims share the generated group claim.

The default scheduler allocates ResourceClaims from complete ResourceSlice pools using
DeviceClass and request CEL selectors. It supports `ExactCount`, `All`, ordered
`FirstAvailable` requests, and claim `matchAttribute` and `distinctAttribute`
constraints across requests; it searches all of a Pod's claims jointly, revising earlier
device choices when needed to satisfy later claims. Shareable devices honor capacity
requests, request-policy defaults, `validValues`, and `validRange` rounding with exact
quantity arithmetic. Capacity use and shared-counter use are tracked across existing and
pending allocations, and allocation results record each share's `shareID` and
`consumedCapacity` before Pod binding.

ResourceClaim and ResourceClaimTemplate capacity requests are validated as non-negative
quantities. ResourceSlices validate device capacities and consumable-capacity policies,
including defaults, allowed values and ranges, capacity bounds, and step alignment
across the v1, v1beta1, and v1beta2 APIs.

Pod requests for DeviceClass extended resources, including implicit
`deviceclass.resource.kubernetes.io/<class>` names, use device-plugin capacity when a
node advertises the resource and fall back to DRA allocation otherwise. The scheduler creates
and reserves a Pod-owned ResourceClaim and records container-to-request mappings in Pod
status before binding.

Node agents discover registered DRA drivers through the kubelet plugin directory and
support the v1 and v1beta1 NodePrepareResources APIs. They verify claim allocation and
reservations, prepare resources before creating the Pod sandbox, persist prepared claim
state across restarts, route request-specific CDI device IDs into CRI container
creation, and unprepare shared claims after their last Pod stops.

LimitRange applies container request and limit defaults to new and resized Pods, then checks
per-container and per-Pod minimums, maximums, and limit-to-request ratios. PVC requests
are checked against namespace storage bounds. API requests and controller-created
objects use the same admission rules.

The policy/v1 PodDisruptionBudget controller calculates scale-aware expected Pod counts,
healthy replicas, disruption allowances, and pending eviction accounting. The
`pods/eviction` endpoint applies matching budgets, supports unhealthy Pod eviction
policy, records `DisruptionTarget`, and honors dry-run and deletion preconditions.
Budgets with `maxUnavailable` or a percentage need owners that serve the scale
subresource. Pods owned by a DaemonSet or a Job have none, so their evictions are
refused and the budget reports `SyncFailed`; use an absolute `minAvailable` for them.
Scheduled Pods remain stored through their configured termination grace period;
unscheduled and terminal Pods complete deletion immediately, and pending deletions
resume after server restart. Workload controllers use the same deletion handling for Pod
replacements, scale-downs, and cleanup.

## Workload reconciliation

The Deployment controller manages `apps/v1` rollouts through ReplicaSets. It supports
RollingUpdate surge and availability limits, Recreate sequencing, pause and resume,
revision annotations and rollback targets, progress deadlines, availability status, and
revision-history cleanup.
Each pass compares ReplicaSet templates with a shared Deployment template and copies
changed objects when writing status or revision data.

The DaemonSet controller evaluates node selectors, required node affinity, and taints,
then places one node-bound Pod where the DaemonSet should run. It supports
`RollingUpdate` and `OnDelete`, availability and surge limits, ControllerRevision
history, and per-node status. Each pass indexes owned and orphan dependents and
shares node placement results between rollout and status.

The StatefulSet controller assigns stable Pod names and ordinals, creates matching
persistent volume claims, and reconciles ordered or parallel scaling. It supports
rolling partitions, `maxUnavailable`, `OnDelete` updates, and gated `Recreate` updates
that wait for old Pods to terminate before creating replacements. It also manages
ControllerRevision history, min-ready availability, and PVC retention through owner
references. `MaxUnavailableStatefulSet` is enabled by default at version 1.37 and
controls the rolling update budget. Each pass groups Pods and claims by stable
name and revisions by owner. Resource writes refresh the namespace snapshots
before status is calculated. Stable claims use their observed ownership references.

The disruption budget controller shares owner-scale lookups within each pass.
ReplicaSets resolve through their Deployment when available, and each pass reads
the current controller scales.

The `batch/v1` Job controller runs indexed and non-indexed completions with parallelism,
backoff, per-index retries, Pod failure and success policies, active deadlines,
suspension, terminal status, and TTL cleanup. It records terminated Pod UIDs before
releasing their tracking finalizers, carries retry counts into replacement Pods, and
supports external controllers through the immutable `managedBy` field. Indexed ranges
use compact interval storage. Each reconciliation pass groups owned Pods by Job UID
and narrows orphan candidates by label. Adopted and created Pods are included in the
Job’s status calculation, and active Pod deletions refresh the namespace snapshot.
The CronJob controller parses standard five-field
schedules and macros, honors IANA time zones, starting deadlines,
`Allow`/`Forbid`/`Replace` concurrency, missed schedules, active and success status, and
successful or failed Job history limits. CronJob-created Jobs carry deterministic
schedule names and the scheduled-time annotation. Each pass indexes owned Jobs
and shares bounded schedule and time-zone parsing results.

## API discovery

The current slice serves discovery, upstream OpenAPI v2, and hash-addressed OpenAPI v3
documents for each built-in group/version and active CRD, with generic object lifecycle
operations through revisioned storage. It includes API Priority and Fairness with v1.37
FlowSchema classification, limited and exempt priority levels, concurrency seats, fair
shuffle-sharded queues, APF response headers, watch-seat release, and readiness-aware
graceful shutdown with opt-in `429` retry responses. It also includes etcd v3
transactions and watches, legacy AES-256-GCM storage-value encryption with key rotation,
resource-scoped identity and AES-GCM providers, KMS v2 Unix-socket integration, X.509,
static-token, ServiceAccount JWT, kubeconfig-backed TokenReview webhook authentication
with exec credential refresh, and structured `AuthenticationConfiguration` JWT
authentication with OIDC discovery, rotating JWKS, distributed group claims, CEL claim
mapping and validation, anonymous endpoint policy, and reloadable issuer settings, RBAC
authorization through Roles and bindings, the standard `admin`, `edit`, and `view`
ClusterRoles, asynchronous ClusterRole aggregation, computed SubjectAccessReview,
LocalSubjectAccessReview, SelfSubjectAccessReview, and SelfSubjectRulesReview responses,
audience-aware TokenReview, SelfSubjectReview, OpenID discovery and JWKS, policy-driven
API audit events with rotating JSONL files and batched webhook delivery, a
namespace-driven default ServiceAccount controller, Pod ServiceAccount defaulting, a
process-local development store, label and field selectors, pagination, a default
scheduler, and focused validation for core Pods, Services, ConfigMaps, Secrets,
Namespaces, and Nodes.

Resource decoding uses upstream OpenAPI schemas across the catalog and CRD structural
schemas for custom resources, applying declared types, pruning, schema defaults, and
Kubernetes Warn, Ignore, and Strict field-validation modes. CRDs register served
versions, share the selected storage version, support `None` and webhook conversion
through HTTPS URLs or Services, appear in discovery and OpenAPI v2 and v3, and delete
their custom objects, respecting finalizers, before they are removed. Mutating and validating admission webhooks process
creates, updates, and deletes through AdmissionReview, with rule matching, selectors,
CEL match conditions, JSONPatch mutations, reinvocation, failure policies, dry-run
behavior, warnings, and HTTPS URL or Service clients.

TokenRequest issues time-limited RS256 or ECDSA tokens bound to ServiceAccounts and,
when requested, Pods, Secrets, or Nodes. The node agent accounts local ephemeral
storage, enforces Pod and container limits, reports resource pressure, and ranks
node-pressure eviction candidates.

APIService registrations add API groups and versions to discovery, route requests to
backing HTTPS Services, merge OpenAPI v2 paths and schemas with conflict-safe
references, and merge native OpenAPI v3 discovery and document routes. For a v2-only
backend, the aggregator converts filtered paths, schemas, parameters, request bodies,
responses and security schemes into a hash-addressed v3 document.
The v2 aggregator revalidates service schemas with ETags when available and retains the
last successful schema across temporary endpoint failures. TLS verification uses the
configured APIService CA bundle or system trust roots; a configured aggregation client
certificate establishes trusted upstream identity headers for proxied and HPA metric
requests, and periodic discovery checks maintain each APIService `Available` condition.

## Project direction

This project grows toward the full Kubernetes cluster contract. The API server is the
common coordination boundary for controllers, scheduler, node agent, and service
components. Compatibility work remains tied to the upstream versioned API definitions
and behavior.
