# Full cluster implementation roadmap

This roadmap preserves the objective of implementing a complete Kubernetes cluster in TypeScript. Milestones describe implementation order; they do not narrow the target.

## 1. API and storage foundation

- Serve Kubernetes API discovery and core v1 resources.
- Implement create, read, update, patch, delete, list, watch, selectors, pagination, resource versions, status subresources, and API errors.
- Refine API Priority and Fairness capacity borrowing and validation.
- Extend the ResourceQuota evaluator across remaining resource families, expand admission-policy type checking, and refine audit integration and API Priority and Fairness.
- Generate and register built-in group/version resources from upstream OpenAPI definitions.
- Extend dynamic CRD handling with storage-version migration and API deprecation behavior; broaden legacy OpenAPI conversion coverage for APIService backends.

## 2. Core control plane

- Implement the scheduler framework, default scheduling profile, queueing, filtering, scoring, binding, preemption, affinity, topology spread, taints, tolerations, and resource accounting.
- Extend namespace lifecycle with the standard deletion conditions and content-error reporting; complete controllers for autoscaling and storage lifecycle.
- Extend Lease-based leader election with controller health, retries, work queues, event recording, and metrics.
  - Extend cloud-provider integration across provider-specific capabilities.

## 3. Node and workload lifecycle

- Maintain CSI node support for volume expansion, volume statistics, and health reporting.
- Expand the CRI v1 runtime and image integration with complete Kubernetes container and sandbox behavior.
- Resolve RuntimeClass scheduling constraints, Pod overhead, and CRI sandbox handler configuration.
- Expand kubelet streaming lifecycle and protocol-skew coverage across CRI runtime implementations.
- Complete Pod network configuration and lifecycle through the configured CNI runtime integration.
- Complete snapshot binding integration and remaining lifecycle interactions.

## 4. Cluster networking and services

- Verify Windows HCN kernelspace Service proxy behavior on Windows Server with L2Bridge and overlay CNI networks.
- Complete DNS compatibility across Service and Pod records, reverse zones, and upstream forwarding behavior.
- Extend NetworkPolicy protocol and datapath support, and provide CNI-specific backend implementations.

## 5. Workload APIs and cluster services

- Implement the complete set of built-in API groups and resources for the selected upstream baseline.
- Implement RBAC, service accounts, admission policies, resource quotas, limit ranges, leases, certificates, events, autoscaling, policy, storage, networking, scheduling, and discovery APIs.
- Provide control-plane component discovery, health and metrics endpoints, logging, and operational configuration.
- Implement API lifecycle behavior including version skew, upgrades, deprecations, feature gates, and component configuration.

## 6. Production operation and compatibility

- Provide high availability for API servers, storage, controllers, and scheduling.
- Implement backup and restore, upgrades, certificate rotation, leader failover, and disaster recovery.
- Validate API behavior with upstream OpenAPI schemas, API conformance suites, kubectl workflows, and real CRI/CNI/CSI integrations.
- Publish reproducible local and multi-node deployment instructions.

## Current slice

Node authorization follows assigned Pods and their storage and credential references. NodeRestriction limits node writes and Pod-bound token audiences. Static Pod mirrors use node-scoped lookups, and the bundled network services can use a separate credential for cluster-wide reads.

Linux local PersistentVolumes use per-Pod bind mounts and shared filesystem device mounts. Raw block devices pass through to the runtime, and local filesystem statistics are reported through the node endpoint. Mount reconciliation preserves existing signatures and releases shared device mounts after their last Pod exits.

Linux nodes mount inline NFS volumes and NFS-backed PersistentVolumeClaims using the host mount utilities. Persistent volumes pass through mount options, and Pod cleanup unmounts the corresponding NFS targets.

Linux nodes mount native iSCSI volumes and iSCSI-backed PersistentVolumeClaims in filesystem and raw block modes. The node configures SendTargets discovery, CHAP authentication, portal failover and multipath selection, persists restart-recovery state without Secret values, reports filesystem statistics, and releases shared sessions after their final Pod reference is removed.

Huge-page `emptyDir` volumes select the requested page size from Pod and container resources and mount hugetlbfs on Linux. The node checks existing mounts during reconciliation and unmounts them during Pod cleanup.

Image volumes use native CRI image mounts with shared image pull policies, credential verification, backoff, and garbage-collection protection. The API defaults and validates image-volume sources and mount options. The optional digest gate reports resolved image references in container status.

Runtime-class-aware image operations pass the handler through CRI and scope credential records and image collection by handler. Collection also protects resolved image-volume IDs when tags move.

An opt-in real CRI smoke check exercises Pod startup, exec, reconciliation, and cleanup. A Linux helper runs it with a temporary containerd instance in isolated namespaces.

The isolated check also supports the upstream bridge and host-local CNI plugins, verifying Pod IP assignment and HTTP connectivity.

The isolated cluster check runs the control plane, scheduler, controllers, node service, DNS, and Service proxy with real containers. It covers rollout, scaling, and namespace cleanup with both Linux proxy modes. Node reconciliation retires deleted Pod UIDs and periodically checks for orphaned runtime sandboxes owned by the node.

The isolated checks also exercise kubectl streaming, apply, and rollout status. A two-node setup verifies scheduling, routed Pod traffic, Service DNS, and NetworkPolicy enforcement across separate runtimes and network namespaces with iptables and nftables.

The cloud controller supports a Unix socket provider adapter for Node initialization and lifecycle, Service load balancers, and cluster-scoped routes. It uses a separate leader Lease. Node CIDR allocation supports single-stack and dual-stack ranges, reserves Service CIDRs, and coordinates assignments through a ConfigMap.

The validating admission policy status controller observes policy generations and reports expression type warnings using the schemas of explicitly matched resources.

Pod exec, attach, and port-forward upgrades pass through CONNECT admission. Policies and webhooks evaluate typed connection options, and mutations update the options sent to the node.

MutatingAdmissionPolicy and its bindings evaluate CEL expressions for JSON Patch and apply configurations. Policies support parameter resources, selectors, variables, failure policies, and reinvocation. Apply configurations use schema-aware merging and validate atomic fields.

Pod Security Admission evaluates versioned privileged, baseline, and restricted policies for Pods and workload templates. Namespace labels control enforce, audit, and warn modes. Controller-created Pods use the same enforcement, and configuration supports namespace, user, and RuntimeClass exemptions.

Field management records ordinary write ownership alongside server-side apply. Associative list keys use versioned OpenAPI defaults, and custom resource OpenAPI documents publish apply patch options.

ClusterTrustBundle validation and signer authorization support node projection by name or signer and label selector. Projected PEM files refresh during node reconciliation and deduplicate certificates across selected bundles.

OIDC discovery, JWKS, and distributed-claim requests use the configured controlplane or cluster egress selector, with Direct, HTTP CONNECT, and gRPC over Unix sockets supported by the versioned egress-selector configuration.

`admissionregistration.k8s.io/v1` ValidatingAdmissionPolicy resources and bindings validate configuration and match requests through resource rules, exclusions, namespace and object selectors, and CEL match conditions. Policies resolve named or selector-based parameters through RBAC-checked reads, expose request and object context, ordered variables, and CEL authorization checks, then apply binding Deny, Warn, and Audit actions. Policy audit annotations and validation-failure details are attached to audit events.

Deployments, ReplicaSets, ReplicationControllers, StatefulSets, and custom resources configured with scale paths expose scale subresources. Scale reads return desired and observed replica counts and the workload selector; writes change only the desired count through the standard API update flow. Discovery and OpenAPI v2 and v3 describe these endpoints.

The read-only `metrics.k8s.io/v1` and `v1beta1` APIs serve node and Pod CPU and memory metrics collected through authenticated node stats endpoints. Discovery and OpenAPI v2 and v3 publish `NodeMetrics` and `PodMetrics` resources for cluster clients and autoscaling controllers.

The `autoscaling/v2` controller uses Resource and ContainerResource Pod metrics and registered `custom.metrics.k8s.io` and `external.metrics.k8s.io` APIService providers for Pods, Object, and External metric sources. It reconciles registered scale targets, combines usable metric recommendations, applies replica bounds and utilization tolerance, publishes HPA metric status, stabilizes recommendations, and enforces scale behavior policies.

APIService registrations add API groups and versions to discovery, route resource requests to backing HTTPS Services, merge OpenAPI v2 paths and schemas with conflict-safe references, and merge native OpenAPI v3 discovery and document routes. Backends without native v3 discovery can publish hash-addressed v3 documents converted from their filtered v2 paths, schemas, parameters, responses, and security schemes. The v2 aggregator retains last-successful service schemas across temporary endpoint failures. TLS verification follows the configured CA settings, the proxy client certificate enables trusted identity headers for proxied and HPA metric requests, bearer authorization passes through, and periodic discovery checks maintain each registration's `Available` condition.

PriorityClass admission validates user-defined and system-critical classes, enforces default-class uniqueness and immutable values, and resolves each Pod's priority and preemption policy. The scheduler selects pending Pods by descending priority, with creation time breaking ties. It performs lower-priority Pod preemption by finding a minimal victim set, preferring fewer PodDisruptionBudget violations, recording the nominated node, and waiting through victim termination grace periods.

Namespace creation adds the Kubernetes namespace finalizer and starts in the `Active` phase. Deletion transitions the namespace to `Terminating`, rejects new namespaced creates, deletes Pods before other namespaced content, waits for object finalizers, and removes the controller finalizer when content is gone. Namespace status reports the five standard discovery, group-version parsing, content deletion, remaining-content, and remaining-finalizer conditions, with resource deletion errors collected for retry. The `namespaces/finalize` subresource updates namespace finalizers independently.

ResourceQuota status tracks each hard limit and observed use. Namespaced API creates and updates are checked against hard limits for built-in and custom resource counts, Pod CPU, memory, ephemeral storage and hugepages, PVC storage requests globally and by StorageClass, Service NodePort and LoadBalancer usage, and DRA device requests by DeviceClass and extended-resource name. Quota-consuming writes reserve calculated usage in the same storage transaction as the object change, using ResourceQuota resource-version checks for concurrent API servers. DRA `ExactCount`, `All`, and `FirstAvailable` requests use conservative requested-device totals, and generated Pod claims are deduplicated against Pod extended-resource requests. Claims without an explicit StorageClass are accounted against the active default class. Pod scopes, priority-class selectors, and VolumeAttributesClass selectors across requested, applied, and in-progress PVC class names are applied during quota accounting.

Quota releases `pods` and compute-resource usage when a Pod reaches a terminal phase or its deletion grace period expires, while `count/pods` continues to count stored objects. Pod requests and limits honor the `PodLevelResources` gate and account for allocated and actuated container resources during in-place resize.

The ResourceClaim controller materializes ResourceClaimTemplates for Pods and PodGroups, reuses matching generated claims, records generated names in owner status, and shares PodGroup claims with matching Pods.

The default scheduler allocates ResourceClaims from complete ResourceSlice pools using DeviceClass and request CEL selectors. It supports `ExactCount`, `All`, ordered `FirstAvailable` requests, and claim `matchAttribute` and `distinctAttribute` constraints across requests; it searches all of a Pod's claims jointly, revising earlier device choices when needed to satisfy later claims. Shareable devices honor capacity requests, request-policy defaults, `validValues`, and `validRange` rounding with exact quantity arithmetic. Capacity use and shared-counter use are tracked across existing and pending allocations, and allocation results record each share's `shareID` and `consumedCapacity` before Pod binding.

The optional GenericWorkload scheduler evaluates PodGroup placements against a shared resource snapshot, enforces gang minimum counts, and respects group priority and disruption modes during preemption. Workload and PodGroup versions share storage, and DRA v1beta1 requests and slices convert to the v1 scheduler representation.

Optional topology-aware scheduling places group members within a shared node-label domain. CompositePodGroups support nested gang policies, shared topology constraints, and subtree-aware preemption. Protection finalizers retain groups until their active Pods or child groups are gone.

ResourceClaim and ResourceClaimTemplate capacity requests are validated as non-negative quantities. ResourceSlices validate device capacities and consumable-capacity policies, including defaults, allowed values and ranges, capacity bounds, and step alignment across the v1, v1beta1, and v1beta2 APIs.

Pod requests for DeviceClass extended resources, including implicit `deviceclass.resource.kubernetes.io/<class>` names, use device-plugin capacity when a node advertises the resource and DRA allocation when it does not. The scheduler creates and reserves a Pod-owned ResourceClaim and records container-to-request mappings in Pod status before binding.

Node agents discover DRA kubelet plugins, negotiate v1 and v1beta1 services, prepare allocated claims before starting Pods, and pass request-scoped CDI device IDs through CRI. Prepared claim state is checkpointed for restart recovery, and shared allocations are unprepared after their final Pod releases them.

LimitRange applies container request and limit defaults to new Pods, enforces Container and Pod minimums, maximums, and limit-to-request ratios, and checks PVC storage requests against configured bounds. API requests and controller-created objects use the same admission rules.

The policy/v1 PodDisruptionBudget controller calculates scale-aware expected Pod counts, healthy replicas, disruption allowances, and pending eviction accounting. The `pods/eviction` endpoint applies matching budgets, supports unhealthy Pod eviction policy, records `DisruptionTarget`, and honors dry-run and deletion preconditions. Scheduled Pods remain available through their configured termination grace period; unscheduled and terminal Pods complete deletion immediately, and pending graceful deletions resume after server restart.

Separate coordination Leases elect the scheduler and controller-manager leaders. Election defaults use a 15-second lease duration, a 10-second renewal deadline, and a 2-second retry interval; non-leader API server replicas continue serving requests.

The node agent registers Nodes, maintains Node Leases and status, watches assigned Pods, reconciles core sandbox and container lifecycle through CRI, evaluates exec, HTTP, TCP, and gRPC startup, readiness, and liveness probes, and reports Pod status. It serves authenticated CRI-backed Pod `exec`, `attach`, and `portforward` streams through the advertised kubelet endpoint; the API server applies Pod subresource authorization and forwards HTTP upgrades to the assigned node. The node passes SPDY streams through, translates remote-command V5 WebSocket channels to CRI SPDY streams, and tunnels SPDY/3.1 port-forward sessions through WebSockets. It measures local ephemeral storage, enforces container, Pod, and disk-backed `emptyDir` limits, reports memory and filesystem pressure, and ranks pressure eviction candidates by requests, priority, and measured usage. Its init lifecycle runs ordinary init containers in order, retries failures with backoff, and supports restartable init containers as sidecars. Per-container restart policies and ordered exit-code rules control container restarts; the `RestartAllContainers` action restarts init and application containers while preserving the Pod sandbox, IP, and prepared volumes. The generic CRI v1 client provides typed sandbox, container, status, image, storage-statistics, synchronous exec, and interactive stream negotiation operations, with a cached v1 compatibility handshake, bounded and cancellable calls, and independently configurable endpoints. The node agent discovers CSI drivers through plugin registration, updates CSINode and topology labels, publishes PVC-backed and inline ephemeral CSI volumes, expands PVC-backed volumes through NodeExpandVolume when PVC resize state calls for node work, maps block devices to CRI, consumes VolumeAttachment publish context, and performs CSI unpublish and unstage during Pod cleanup. CSI mount records persist per Pod; reconciliation replays stage and publish for active Pods, while resync cleans mounts belonging to UIDs absent from the API and configured static Pod sources. `/stats/summary` reports host CPU, memory, and filesystem measurements with Pod and container statistics from CRI, while CSI NodeGetVolumeStats responses populate Pod volume entries and PVC `kubelet_volume_stats_*` metrics. The `CSIVolumeHealth` node gate polls supported drivers and publishes `Pod.status.volumeHealth`, preserving transition times across message-only changes.

The node agent also enforces NetworkPolicies on Linux. It loads policy, Namespace, and Pod state before starting local Pods, then watches all three resource types and periodically refreshes the snapshot. Label selectors, `IPBlock` exclusions, ingress and egress ports, named ports, and dual-stack Pod addresses compile into managed iptables chains. For a newly created sandbox, the rules are installed after CNI returns its IP and before the agent prepares volumes or starts containers. A built-in read-only ClusterRole grants the node group the cluster-wide Pod, Namespace, and NetworkPolicy data required to resolve peer selectors. The Linux backend expects packets to traverse host netfilter hooks; the backend boundary can host CNI-specific policy programming.

RuntimeClass admission resolves the selected class for each Pod, applies its fixed resource overhead, merges scheduling node selectors and tolerations, and validates handler and immutability rules. The node agent reads RuntimeClass objects through its built-in read-only node role and passes the selected handler to CRI when creating the Pod sandbox.

The scheduler checks bound-volume node affinity, selects topology-compatible static volumes for `WaitForFirstConsumer` claims, prebinds those volumes, and sets `volume.kubernetes.io/selected-node` for delayed provisioning. StorageClass `allowedTopologies` and opted-in CSI driver capacity are evaluated against node labels and CSIStorageCapacity records before selection. Resource fit includes restartable init-container sidecars, Pod-level CPU, memory, and hugepage requests, Pod overhead, and Node Pod-slot capacity. The scheduler scores preferred node affinity and `PreferNoSchedule` taints with upstream default weights of 2 and 3, alongside resource-fit weight 1. Explicit topology spread constraints filter `DoNotSchedule` skew and score `ScheduleAnyway` rules, honoring `minDomains`, `matchLabelKeys`, and node affinity and taint inclusion policies. Pods without explicit spread constraints use the default scheduler's hostname (`maxSkew: 3`) and zone (`maxSkew: 5`) rules with selectors derived from matching Services and supported controller owners. Inter-pod affinity filters required co-location and anti-affinity across topology domains, enforces symmetric hard anti-affinity, supports self-affinity for the first Pod in a group, and scores preferred rules with upstream default weights. Namespace selectors and `matchLabelKeys` and `mismatchLabelKeys` use live Namespace and Pod labels. The scheduler filters host-port collisions across assigned Pods using protocol and host IP, accounts for host-network port defaults, and reserves ports from restartable init-container sidecars. The persistent-volume controller completes selected static bindings, matches PVC and PV VolumeAttributesClasses, protects referenced classes from deletion, and lets external provisioners use the selected-node annotation to create node-local volumes. Mapped CSI controllers provision with mutable VolumeAttributesClass parameters, reconcile bound class changes with ControllerModifyVolume, publish operation status for recovery, and retain modify Secrets on PersistentVolumes. The same APIs participate in VolumeAttributesClass scoped quota admission and usage tracking.

The Linux Service proxy supports iptables and nftables backends. The nftables backend uses verdict maps, persistent affinity sets, and primary Node addresses by default.

The Service allocator persists ClusterIP and NodePort reservations transactionally, supports single-stack and dual-stack Services, and reconciles allocations from stored Services during startup. The Service endpoint controller reconciles selector-based Services into Endpoints and EndpointSlices, resolving named target ports and publishing Pod readiness, termination, address-family, hostname, and node-zone data. A separate Linux service-proxy process starts from Service, EndpointSlice, and Node resource versions and watches subsequent changes. Its iptables backend programs dual-stack ClusterIP, NodePort, ExternalIP, and LoadBalancer VIP routing, balances ready endpoints, applies ClientIP affinity and internal and external traffic policies, filters NodePort destinations by configured CIDRs, enforces LoadBalancer source ranges for VIP traffic, and prefers same-zone endpoints when EndpointSlice hints are complete. For LoadBalancer Services using `externalTrafficPolicy: Local`, it serves `healthCheckNodePort` over HTTP at `/healthz` using local ready endpoint counts. It handles local serving terminating endpoints and masquerading, and its read-only API credential can inspect Node topology for local routing decisions.

Cluster DNS bootstraps `kube-system/kube-dns` with an allocated ClusterIP and publishes ready node addresses as family-specific EndpointSlices. Each node serves UDP and TCP DNS, answers Service A/AAAA, SRV, headless endpoint, ExternalName, PTR, and DNS-version TXT records, and forwards external names using its resolver configuration. Pod sandbox configuration follows `ClusterFirst`, `Default`, `ClusterFirstWithHostNet`, and `None`, with configurable cluster domain and resolver file.

The shared ReplicaSet and ReplicationController reconciler claims matching orphan Pods, releases Pods that leave a selector, scales child Pods to the requested count, cleans up dependents when an owner is removed, honors Pod finalizers, and publishes observed, fully labeled, ready, available, and terminating replica counts.

The Deployment controller creates and adopts versioned ReplicaSets, runs RollingUpdate and Recreate strategies, honors surge and availability limits, pause and resume, tracks progress and availability conditions, and retains rollback history.

The DaemonSet controller evaluates node labels, node affinity, and taints, places node-bound Pods with standard DaemonSet tolerations, supports RollingUpdate and OnDelete strategies, records ControllerRevision history, and reports per-node scheduling and availability status.

The Job controller runs indexed and non-indexed completions with parallelism, retries, per-index backoff, Pod failure and success policies, deadlines, suspension, terminal status, and TTL cleanup. The CronJob controller evaluates standard cron schedules in configured IANA time zones, accounts for missed schedules and starting deadlines, applies `Allow`, `Forbid`, and `Replace` concurrency, creates deterministic scheduled Jobs, reports active and last-success state, prunes history, and cleans up Jobs on CronJob deletion.

The current implementation establishes the API server, upstream v1.37 resource catalog, core object model, etcd v3 persistence with legacy AES-256-GCM key rotation and resource-scoped `identity`, AES-GCM, and KMS v2 encryption providers, an in-memory development store, discovery, upstream OpenAPI v2, hash-addressed OpenAPI v3 group/version documents with CRD schema integration, CRUD, selectors, pagination, revisioned watch streaming, v1.37 API Priority and Fairness classification, limited and exempt priority levels, concurrency seats, fair shuffle-sharded queues, APF response headers, watch and stream seat release, draining deleted priority levels, readiness-aware graceful API shutdown, policy-driven API audit events with request stages, rotating JSONL files, and batched webhook delivery, Pod binding, a default scheduler, ServiceAccount TokenRequest issuance and verification, kubeconfig-backed TokenReview webhook authentication with audience handling and exec credential refresh, OpenID discovery/JWKS, the default ServiceAccount controller, asynchronous ClusterRole aggregation and the standard `admin`, `edit`, and `view` roles, transient SubjectAccessReview, LocalSubjectAccessReview, SelfSubjectAccessReview, and SelfSubjectRulesReview evaluation, schema-driven request decoding with Kubernetes field-validation modes, and dynamic CRDs with structural schemas, defaulting, pruning, version discovery, shared storage versions, webhook conversion, and deletion cleanup. APF estimates LIST request width from resource object counts and mutation event work from per-server watch counts. It applies upstream v1.37 defaults to FlowSchema precedence and priority-level shares, lending percentages, and queue settings, charges initial seats during execution and final seats during modeled additional latency after response work ends, while built-in and aggregated watches are tracked through stream closure. Count reads use cached collection sizes or short-lived count snapshots, and query etcd with count-only ranges when a fresh count is needed. Mutating and validating admission webhooks process create, update, and delete requests through AdmissionReview, including CEL match conditions, selectors, mutation patches, reinvocation, failure policies, dry-run behavior, and verified HTTPS URL or Service clients. The node agent registers Nodes, maintains Leases and status, watches assigned Pods, reconciles CRI sandbox and container lifecycle, accounts local ephemeral storage, enforces Pod and container storage limits, and reports resource pressure with ranked node-pressure eviction. Pod ephemeral containers use the v1.37 `ephemeralcontainers` subresource, append-only updates, one-shot CRI starts before init processing, dedicated status reporting, and target-container PID namespace sharing. The persistent-volume controller assigns default StorageClasses and binds compatible static PVs to Immediate PVCs with bidirectional references and bound status. CSI volume group snapshots select bound PVCs through label selectors, protect their source claims while group operations are pending, use mapped CSI GroupController endpoints, and expose member VolumeSnapshot objects for restoration. Group creation, status refresh, and deletion coordinate with `Delete` and `Retain` policies. The same contracts extend to the remaining control-plane and node components.
