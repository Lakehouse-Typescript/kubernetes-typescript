# Architecture

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

On this page

- [API request cost estimates](#api-request-cost-estimates)
- [Aggregated API schemas](#aggregated-api-schemas)
- [Volume protection and cloning](#volume-protection-and-cloning)
- [API TLS rotation](#api-tls-rotation)
- [Certificate signing requests](#certificate-signing-requests)
- [Pod certificate projection](#pod-certificate-projection)
- [Pod connection admission](#pod-connection-admission)
- [Core API proxies](#core-api-proxies)
- [Pod DNS configuration](#pod-dns-configuration)
- [Mutating admission policies](#mutating-admission-policies)
- [Pod Security Admission](#pod-security-admission)
- [Component model](#component-model)
- [API server](#api-server)
- [Built-in status defaults](#built-in-status-defaults)
- [Storage and resource versions](#storage-and-resource-versions)
- [Reconciliation](#reconciliation)
- [Upstream contract](#upstream-contract)

## API request cost estimates

API Priority and Fairness estimates list and watch initialization costs from the resource count and average serialized object size. Storage samples up to 32 objects and caches the size estimate for 30 seconds. Cached lists use the upstream memory cap, while direct storage lists account for their requested limit and selectors. Set `SizeBasedListCostEstimate=false` in `KUBERNETES_FEATURE_GATES` to use the object count estimator.

## Aggregated API schemas

APIService documents share the OpenAPI v2 endpoint with the control plane. The merger preserves operation defaults and resolves conflicts in schemas, parameters, responses, and security definitions. Backends that publish v2 documents also receive a v3 document with converted schemas, response examples, request bodies, and security schemes.

## Volume protection and cloning

PersistentVolume and PersistentVolumeClaim creates receive the standard protection finalizers. The protection controller keeps bound volumes and claims used by scheduled Pods until they can be released. Generic ephemeral claims are matched to their controlling Pod, and other finalizers are preserved.

The volume controller releases volumes whose claims were removed or replaced. It unbinds displaced static volumes and reclaims dynamically provisioned Delete volumes. The local hostPath deleter handles paths beneath `/tmp` for development and testing. Migration annotations identify the CSI driver for supported in-tree provisioners. Configured CSI controllers reconcile static and dynamically provisioned volumes for their drivers, including migrated volumes, and delete released volumes after attachments are removed. Deletion protection follows the reclaim policy and retains volumes while their claims are active. Other provisioners manage volumes for their own drivers.

VolumeAttachments created by other controllers remain under their own lifecycle. The CSI attacher handles attachments for its configured drivers, adds the upstream driver-specific finalizer, and confirms unpublish during deletion. PersistentVolume phase changes record their transition time, and unbound claims report `Pending`.

CSI provisioning supports PVC data sources when the driver advertises `CLONE_VOLUME`. The source claim and volume must be bound to each other, use the destination driver and volume mode, and fit within the destination storage request. The source remains protected until dependent claims are bound or removed. Cross-namespace references require a matching Gateway API `ReferenceGrant` in the source namespace. CSI responses are checked for the requested source before a PersistentVolume is created.

Generic ephemeral volumes create a PVC from the Pod's `volumeClaimTemplate` and attach the Pod as its controller owner. Scheduling and mounting verify that ownership. The garbage collector removes the claim with its Pod, and volume protection preserves active mounts during deletion. The node can also mount filesystem directories from local and hostPath PersistentVolumes, NFS filesystems, and native iSCSI targets.

Node volume recovery serializes operations for each CSI and iSCSI target. CSI volumes retain shared staging paths until the last Pod releases them. iSCSI keeps Secret values out of persisted per-Pod state, supports filesystem mounts and block devices, and releases shared mounts and sessions only after remaining Pod references are gone. Cleanup checks for remaining mounts before removing paths and preserves volume state for retry. Periodic recovery also collects orphaned Pod volume directories after a grace period.

## API TLS rotation

The API server reloads its serving certificate, private key, client CA, and request-header CA as one configuration. The default refresh interval is 60 seconds and can be set with `KUBERNETES_TLS_RELOAD_INTERVAL_MS`. New TLS connections use the refreshed context. Certificate identities on existing connections are evaluated against the current trust bundles on each request.

The server validates the certificate and key pair and both CA bundles before publishing a refresh. A failed refresh retains the last valid configuration and retries at the next interval. To rotate a CA, publish a bundle containing both generations while clients move to the new CA, then remove the previous CA.

The aggregation proxy also reloads its client certificate and key together at the same interval. New backend requests use the refreshed credentials.

The node stats and streaming endpoint reloads its serving certificate and key every 60 seconds. Set `KUBERNETES_NODE_TLS_RELOAD_INTERVAL_MS` to adjust the interval.

## Certificate signing requests

The `certificates.k8s.io/v1` API accepts signed PKCS#10 requests in PEM format. The API validates the request signature, signer name, key usages and requested lifetime. The authenticated user's identity is recorded in the request.

Approvers update `certificatesigningrequests/approval` and need the `approve` verb on the requested `signers` resource or its domain wildcard. Signers update `certificatesigningrequests/status` and need the corresponding `sign` permission when changing certificate data or conditions. Issued certificates are validated as PEM-encoded X.509 data and can be set once. A signer controller can perform issuance using these endpoints.

The controller automatically approves kubelet client requests when the requester has `create` permission on `certificatesigningrequests/selfnodeclient` or `certificatesigningrequests/nodeclient`, as appropriate. The bootstrap roles for both permissions are available for explicit binding. For node certificate rotation, bind the self-client role to the node group.

```sh
kubectl create clusterrolebinding node-client-rotation \
  --clusterrole=system:certificates.k8s.io:certificatesigningrequests:selfnodeclient \
  --group=system:nodes
```

Set `KUBERNETES_CLUSTER_SIGNING_CERT_FILE` and `KUBERNETES_CLUSTER_SIGNING_KEY_FILE` to a CA certificate and matching private key to issue approved kubelet client, kubelet serving and API server client certificates. Set `KUBERNETES_CLUSTER_SIGNING_DURATION_SECONDS` to adjust the maximum lifetime, which defaults to one year. Individual signer CA pairs can be supplied using `KUBERNETES_KUBELET_CLIENT_SIGNING_CERT_FILE` and `KUBERNETES_KUBELET_CLIENT_SIGNING_KEY_FILE`, `KUBERNETES_KUBELET_SERVING_SIGNING_CERT_FILE` and `KUBERNETES_KUBELET_SERVING_SIGNING_KEY_FILE`, or `KUBERNETES_API_SERVER_CLIENT_SIGNING_CERT_FILE` and `KUBERNETES_API_SERVER_CLIENT_SIGNING_KEY_FILE`. The controller reads the CA pair for each issuance, supporting certificate rotation.

## Pod certificate projection

Projected volumes support `podCertificate` with the six Kubernetes v1.37 key types. The node generates a key and PKCS#10 request, then creates a PodCertificateRequest bound to the Pod, ServiceAccount, and Node identities. A signer controller can issue the matching certificate through the request's status subresource.

The node projects a credential bundle, separate key and chain files, or both. It keeps the private key in memory, refreshes credentials at the signer's requested time during Pod reconciliation, and replaces the projected files together. Signers require `sign` permission on the `signers` resource for the signer name or its domain wildcard.

## Pod connection admission

Pod exec, attach, and port-forward requests expose their versioned connection options to CONNECT admission. Mutating policies and webhooks can update the options before validating admission evaluates them. The API server forwards the admitted options to the node streaming endpoint.

## Core API proxies

Pod, Service and Node proxy subresources forward HTTP requests and upgraded connections to their selected endpoints. Both the subresource paths and the legacy `/api/v1/proxy/` paths are supported. Each path uses its Kubernetes authorization verb and exposes the requested path to CONNECT admission.

Root GET and HEAD requests redirect to the trailing-slash path. The proxy rewrites local links and redirect locations in backend responses and removes backend CORS headers. HTTPS Pod and Service targets accept self-signed certificates, following Kubernetes proxy behavior. Kubelet connections use the configured certificate authority and retain verification.

Pod proxies select the first declared container port when the request omits a port. Service proxies resolve ready EndpointSlice entries against the referenced Pod's addresses. Node proxies use the configured kubelet transport for the kubelet port and a separate connection for other ports. Kubelet credentials are scoped to the kubelet connection. Incoming authorization and identity headers are removed before forwarding, and forwarded headers are generated by the API server.

## Pod DNS configuration

The node DNS cache bounds entries and memory, ages record TTLs, and applies the SOA limit to negative responses. It separates transport and forwarding access, skips queries with client specific EDNS options, and clears cluster entries when their API data changes. Forwarding configuration changes clear both caches.

DNS forwarding selects upstreams using random, round robin, or sequential ordering. After a failed exchange, a bounded health tracker checks the resolver until it responds. The forwarder checks the response question and transaction ID before returning it.

Service and headless endpoint SRV responses include the target's A and AAAA records when they fit. The listener omits optional additional records before truncating an answer.

ClusterFirst Pods receive the cluster DNS addresses, namespace and cluster search domains, and the node's search domains. Pod DNS settings add nameservers and searches and override options by name. Host-network Pods use the node resolver with ClusterFirst and use cluster DNS with ClusterFirstWithHostNet. The node applies Kubernetes nameserver and search limits and records a warning when it trims the configuration.

ExternalName Services resolve through CNAME chains. Address responses retain the owner and TTL of each upstream record. Cluster-local aliases resolve from the Service cache, and upstream resolution follows the configured forwarding access rules.

## Mutating admission policies

`MutatingAdmissionPolicy` and `MutatingAdmissionPolicyBinding` resources configure in-process mutations for matching requests. CEL expressions can produce JSON Patch operations or apply configurations. Policies support parameter resources, variables, selectors, failure policies, and reinvocation. Apply configurations merge map and set lists using the resource schema.

The validating admission policy status controller reports the observed generation and expression warnings from schema-based checks of explicitly matched resources. Type warnings are informational and policy evaluation continues through the admission pipeline.

The checker types admission requests, namespace metadata, parameters, and composed variables alongside the matched resource. It uses the same Kubernetes CEL extensions as policy evaluation and reports the source location of each warning.

Admission policies, custom resource rules, device selectors, and JWT authentication share one set of CEL functions. They support Kubernetes quantity parsing, arithmetic, comparisons, and numeric conversion. Semantic version expressions support strict parsing, normalization, component access, and prerelease ordering. IP and CIDR expressions support canonical formatting, address classification, and prefix containment. List expressions support ranges, slices, sorting, flattening, sums, extrema, and element searches. Comprehensions can use one or two variables, and lists and maps can have optional elements.

Every evaluation has the Kubernetes cost limits: 1,000,000 units for one expression, 10,000,000 for all expressions of a policy or custom resource, and 2,500,000 for the match conditions of a webhook or policy. An expression that exceeds its limit counts as failed.

Policies, webhooks, LimitRanges, and quotas also apply to the objects that built-in controllers create, such as the Pods of a ReplicaSet.

String extensions support Unicode character positions, ASCII case conversion, trimming, replacement, splitting, formatting, and quoting. Set expressions support containment, equivalence, and intersection using CEL equality.

CEL matching and custom resource schema patterns use RE2. Keep expressions within the engine’s memory budget to pass validation. CEL expressions can find the first match or collect matches with an optional limit.

URL expressions expose the scheme, host, port, escaped path, and query values using Kubernetes request URL parsing rules.

Named format expressions validate DNS names, labels, UUIDs, base64 values, dates and request URLs. On writes, custom resource schemas evaluate CEL rules for transitions, optional old values, field paths and dynamic messages. Unchanged values support validation ratcheting as schemas evolve.

Rules can read only schema-defined fields. Set and map lists compare independently of order. Rules use fixed evaluation limits, while upstream Kubernetes estimates evaluation cost. Known string formats follow upstream validation. Unknown formats accept every value.

## Pod Security Admission

Namespace labels under `pod-security.kubernetes.io/` select the `enforce`, `audit`, and `warn` levels and their corresponding `-version` labels. Levels are `privileged`, `baseline`, and `restricted`. Versions use `latest` or `v1.x`. Workload templates receive audit and warning evaluations, and Pod creation and significant updates receive enforcement.

Set `KUBERNETES_POD_SECURITY_CONFIG_FILE` to a YAML file to configure cluster-wide defaults and exemptions. The API server also accepts a `podSecurityConfiguration` option when embedded.

```yaml
apiVersion: pod-security.admission.config.k8s.io/v1
kind: PodSecurityConfiguration
defaults:
  enforce: baseline
  enforce-version: latest
  audit: restricted
  warn: restricted
exemptions:
  namespaces: [kube-system]
  usernames: []
  runtimeClasses: []
```

## Component model

The cluster follows Kubernetes' control-plane and worker-node model. The TypeScript control plane coordinates cluster objects through the API server. API requests are validated and persisted, then scheduler and controller loops reconcile observed state toward declared state.

Each worker runs a TypeScript node agent. It registers the Node, maintains its coordination Lease and reported status, watches assigned Pods, and reconciles sandbox and container lifecycle through CRI. RuntimeClass admission merges node selectors and tolerations, applies Pod overhead, and the node resolves the class handler when creating a CRI sandbox. A periodic local-storage pass measures writable layers, container logs, and local volumes, then applies container, Pod, and disk-backed `emptyDir` limits through Pod eviction. Image garbage collection follows v1.37 usage and age policy, protects images referenced by Pods and containers, and runs before image filesystem pressure eviction. Resource pressure reports memory, filesystem bytes and inodes, and configured PID thresholds; eviction ranking follows v1.37 request, priority, and usage ordering. Node status includes ephemeral-storage capacity and allocatable values. The runtime's configured CNI plugin provides Pod networking, while persistent storage integration follows the CSI contract. NetworkPolicy state is loaded before local Pods start; the node watches cluster Pods, Namespaces, and NetworkPolicies to resolve selectors and compiles the selected ingress and egress rules into dual-stack Linux iptables chains. The reconciler installs target Pod rules after CNI assigns sandbox addresses and before containers start. The Linux backend expects Pod traffic to traverse host netfilter hooks; the policy backend interface supports CNI-specific datapaths.

Service IP and NodePort reservations are committed with Service writes through the shared storage transaction, then reconciled from persisted Services during startup. The allocator supports single-stack and dual-stack CIDRs, static and dynamically assigned ClusterIPs and NodePorts, LoadBalancer node ports, and health-check ports. The Service endpoint controller watches Services, Pods, and Nodes and reconciles selector-based Services into `core/v1` Endpoints and `discovery.k8s.io/v1` EndpointSlices. It resolves named target ports, groups Pod addresses by IP family, publishes readiness and termination conditions, and carries Pod hostname and node-zone metadata. A separate Linux service proxy reads Services, EndpointSlices, and its Node topology from the API, resumes each watch from its resource version, and periodically reconciles IPv4 and IPv6 iptables rules. The iptables backend routes ClusterIP, NodePort, ExternalIP, and LoadBalancer ingress traffic to ready endpoints, applies ClientIP affinity and internal and external traffic policies, filters NodePort destinations by configured CIDRs, enforces LoadBalancer source ranges for VIP traffic, and prefers same-zone endpoints when topology hints are complete. For LoadBalancer Services using `externalTrafficPolicy: Local`, it serves `healthCheckNodePort` over HTTP at `/healthz` using local ready endpoint counts. It manages hairpin and external-traffic masquerading and uses local serving endpoints during external-policy termination. Its read-only API client and backend interface keep Service data-plane updates independent from Pod lifecycle management. The API bootstraps `kube-system/kube-dns` with an allocator-assigned ClusterIP; the controller manager publishes ready node addresses in family-specific EndpointSlices, and each node serves DNS over UDP and TCP on those addresses. The node DNS listener answers Service A and AAAA, SRV, headless endpoint, ExternalName, PTR, and DNS-version TXT queries, and forwards other zones through the configured node resolver.

The runtime package includes a CRI v1 client built from the upstream runtime and image service contract. It performs a cached runtime API version check, provides typed sandbox, container, status, image, and synchronous exec calls with deadlines and cancellation, and accepts distinct runtime and image endpoints. The standalone node agent uses this client to create and monitor Pod sandboxes and containers, pull images, evaluate exec, HTTP, TCP, and gRPC startup, readiness, and liveness probes, report Pod and Node status, and renew Node Leases. It runs an authoritative cluster DNS listener on each InternalIP address and injects the `ClusterFirst`, `Default`, `ClusterFirstWithHostNet`, and `None` policies into CRI sandbox configuration, including cluster search domains and explicit Pod DNS settings. Container lifecycle hooks support the v1.37 `exec`, `httpGet`, and `sleep` actions, with `PostStart` restart behavior, `PreStop` grace accounting, and CRI stop-signal propagation. Its init lifecycle preserves ordered completion, retry backoff, restartable init sidecars, readiness, and sidecar shutdown ordering. Pod-local volume support prepares `emptyDir` and `hostPath` paths, refreshes ConfigMap, Secret, Downward API, and projected data through atomic generations, resolves environment and command references, and passes mount, `subPath`, propagation, and recursive read-only settings to CRI. Projected ServiceAccount tokens rotate before expiry, and sandbox IP addresses supply Pod status and Downward API values. Image pulls resolve `imagePullSecrets` in Docker config and legacy dockercfg formats, match registry host and path entries. Pod Secret credentials precede exec-provider responses, and matches within each source follow specificity order. Exec credential providers follow the versioned kubelet request and response API, image patterns, cache keys, and Pod-bound ServiceAccount token options. CSI node plugins register through the kubelet plugin-registration protocol; their NodeGetInfo data updates CSINode drivers and Node topology labels. The node resolves PVC-backed and inline ephemeral CSI volumes, consumes VolumeAttachment publish metadata, sends NodeStageVolume and NodePublishVolume requests, passes driver secrets and configured Pod-bound ServiceAccount tokens, maps block devices through CRI, and sends NodeUnpublishVolume and NodeUnstageVolume during Pod cleanup.

Pod sandbox configuration carries Pod hostnames and optional FQDNs, selects network, IPC, and PID namespace modes, applies namespace-scoped sysctls and `fsGroup`, and sends sandbox CPU and memory resources separately from Pod overhead. CPU shares and quotas use milliCPU quantities. Linux security profiles flow from Pod and container contexts into CRI, including seccomp Localhost references, RuntimeDefault selection, AppArmor profiles, SELinux labels, supplemental group policy, and procMount path settings.

## API server

Field management records ownership for creates, updates, patches, and server-side apply. Ordinary writes transfer changed fields to their field manager. Apply tracks shared ownership, reports conflicts, and supports forced transfers. Associative list identities use the versioned OpenAPI schema, including defaulted keys.

Atomic objects are replaced as a unit during apply. Granular objects merge by
field, using the same schema annotations that determine ownership. Associative
list entries retain their identity while their individual fields can be shared
across managers.

Field ownership follows the write endpoint. Main resource writes leave status
ownership to status writers, and status and approval writes honor their
resource-specific reset fields.

ClusterTrustBundle writes validate CA certificates, signer-linked names, and signer immutability. Signer-linked changes require `attest` permission for the signer or its domain. Node and ServiceAccount roles include read access to trust bundles.

Projected volumes select trust bundles by name or by signer and label selector. Node reconciliation deduplicates and normalizes certificates into PEM files and refreshes the files as the selected bundles change. Optional projections produce an empty file when the set of matching bundles is empty.

The API server is the shared boundary for clients and cluster components. The request path is organized as:

1. TLS and request identity.
2. X.509 or bearer-token authentication.
3. API Priority and Fairness FlowSchema matching, priority-level seat admission, and fair queueing.
4. RBAC authorization and API group, version, resource, and subresource routing.
5. Decoding, defaulting, conversion, and schema validation.
6. Admission and policy.
7. Revisioned storage transaction.
8. Watch publication and audit/event reporting.

The API server evaluates ValidatingAdmissionPolicy bindings after mutations and before validating webhooks. CEL policies receive request and object context, parameters selected through RBAC-checked reads, ordered variables, and authorization checks; bindings apply Deny, Warn, and Audit actions, and policy audit annotations are recorded with the request event.

The server bootstraps the Kubernetes v1.37 FlowSchema and PriorityLevelConfiguration set. It orders matching schemas by precedence and name, allocates concurrency seats from priority-level shares, and queues excess traffic in bounded shuffle-sharded queues with per-flow rotation. FlowSchema and priority-level writes apply the upstream v1.37 defaults for matching precedence, concurrency shares, lendable percentages, and queue settings. Configuration watches apply FlowSchema and priority-level updates while the server is running. The work estimator assigns LIST seats from resource width and estimates mutation event work from per-server watch counts, including namespace and object scope and the Pod `spec.nodeName` index approximation. Final seats remain accounted for during the modeled additional latency after response work ends. Built-in and aggregated watch registrations are removed when their streams close. Responses expose the matched FlowSchema and priority-level UIDs. Shutdown turns `/readyz` off, allows the configured propagation delay, drains requests and watches, then closes remaining connections at the grace deadline.

The API server loads group, version, kind, scope, verbs, and subresources from the upstream v1.37 OpenAPI contract, publishes OpenAPI v2 and hash-addressed OpenAPI v3 documents for each served group/version, and implements generic object operations over the registered resources. OpenAPI v3 schemas are sourced from Kubernetes v1.37 and the discovery cache follows CRD registration, updates, and deletion. Request decoding applies upstream schemas to validate field shapes and handle unknown fields with Kubernetes Warn, Ignore, and Strict field-validation modes. CustomResourceDefinitions dynamically register versioned APIs with structural schemas, defaulting, pruning, shared storage versions, discovery, and OpenAPI v2 and v3 publication. `None` conversion changes API versions while retaining object fields; conversion webhooks exchange ConversionReview v1 or v1beta1 over verified HTTPS, including Service references resolved through EndpointSlices or Endpoints. Mutating and validating admission webhooks process creates, updates, and deletes through AdmissionReview v1 or v1beta1. Rule matching, equivalent-version conversion, namespace and object selectors, CEL match conditions, JSONPatch mutations, reinvocation, failure policies, warning responses, timeout behavior, and dry-run side-effect handling are part of the request pipeline. Webhook URLs and Services use verified HTTPS, with Service endpoints resolved from EndpointSlices or Endpoints. API auditing applies ordered `audit.k8s.io/v1` policy rules, records request stages and selected request/response details, and sends events to rotating JSONL files, a kubeconfig-backed webhook, or both. X.509 client certificates, static bearer tokens, verified ServiceAccount JWTs, and kubeconfig-backed TokenReview webhooks resolve user identities; TokenReview webhooks support audience-aware request and response handling, configurable review versions, TLS credentials, exec credential plugins with expiry and unauthorized-response refresh, bounded calls, and cached decisions. ServiceAccount tokens use configurable issuer and audience values, rotating verification keys, bounded lifetimes, UID checks, and OpenID discovery/JWKS publication. TokenReview performs audience-aware token authentication in memory, and SelfSubjectReview returns username, UID, groups, and extra attributes for the request identity. The RBAC authorizer evaluates Roles, ClusterRoles, and their bindings for resource and non-resource requests, with checks against permission escalation and immutable role references. A ClusterRole aggregation controller watches cluster-role changes, selects matching roles using Kubernetes label-selector semantics, and reconciles deduplicated rule unions into aggregate roles. Bootstrap creates the standard `admin`, `edit`, and `view` roles, plus role sources for their aggregation selectors and authenticated self-review permissions. SubjectAccessReview, LocalSubjectAccessReview, SelfSubjectAccessReview, and SelfSubjectRulesReview create requests return computed authorization results and leave review objects out of persistent storage. The etcd-backed store persists objects through atomic transactions and publishes etcd revision values as Kubernetes resource versions. The shared resource and watch interfaces support continued implementation of the request pipeline and cluster components.

OpenAPI-derived built-in resources and dynamic custom resources use Kubernetes metadata-name validation by default. Create requests validate `metadata.generateName` prefixes under each resource's name rule and apply resource-specific generation strategies, including using an IPAddress's supplied IP literal as its generated name. The default generator clips prefixes to 58 bytes and adds a five-character Kubernetes suffix. IPAddress resources validate IP literal names, ClusterTrustBundles use signer-aware names, and review requests retain optional metadata names.

The garbage collector watches registered built-in and custom resources and maintains an index of owners and dependents by UID. Ownership changes enqueue the affected objects. The collector validates references by API group, kind, storage resource, namespace, and UID, and checks current objects before updating metadata or deleting them. Reconciliation waits for all resource watches to synchronize after a reconnect.

Delete options select background cascading, foreground cascading, or orphaning. Foreground deletion retains its owner until blocking dependents finish. Orphaning removes the owner reference before completing deletion. Internal deletion uses the API server's Service allocation and CRD cleanup paths, and object finalizers continue through the standard update lifecycle.

## Built-in status defaults

The API server initializes status subresources from the versioned Kubernetes API
types. Creation strategies then apply resource-specific values, such as a Pod's
initial phase and a namespace's active phase. Ordinary writes preserve the
stored status, while status writes update it through the status endpoint.

The checked-in defaults for Kubernetes 1.36 and 1.37 can be regenerated with
Go 1.26 using `node scripts/generate-status-defaults.mjs`. Custom resource status
follows its CRD schema and status configuration.

## Storage and resource versions

Resource versions are opaque API values. The etcd v3 backend uses linearizable range reads, transactional creates and compare-and-swap updates, and etcd revisions for resource versions. Storage encryption supports the upstream resource-scoped provider order with `identity`, AES-GCM, and KMS v2 over Unix sockets. AES-GCM values and KMS v2 envelopes bind ciphertext to the etcd key; ordered providers read older formats during rotation, startup migrates readable values to the active provider, and normal writes use the first provider. KMS status, key identifiers, seed encryption, and decryption caching follow the v1.37 protocol behavior. The legacy local AES-256-GCM key files remain available during configuration migration. Watches resume from etcd revisions and report compacted history as an expired resource version. The process-local store uses monotonically increasing revisions and bounded watch history for isolated development.

List pagination uses portable continuation tokens tied to a storage revision. Exact lists read retained storage history. Watch streams begin from a selected resource version and emit Kubernetes watch events, including requested bookmarks in stream order.

## Reconciliation

Controllers and the scheduler consume API watches, read current state, and make idempotent changes through the API. Lease election coordinates the active scheduler and controller-manager processes.

The scheduler and controller manager acquire distinct `coordination.k8s.io/v1` Lease locks in `kube-system`. Their workers start only for the lease holder and stop when leadership changes. Election defaults follow v1.37 at 15 seconds for lease duration, 10 seconds for renewal deadline, and 2 seconds between retries; API servers continue serving requests on every replica.

PriorityClass admission validates user-defined and system-critical classes, enforces default-class uniqueness and immutable values, and resolves each Pod's priority and preemption policy. The scheduler selects pending Pods by descending priority, with creation time breaking ties. When placement requires preemption, the scheduler chooses a minimal lower-priority victim set, prefers nodes with fewer PodDisruptionBudget violations, records the nominated node, and waits for the victims' termination grace periods before binding.

The ResourceQuota controller recalculates each namespaced quota's `status.hard` and `status.used` from stored resources. The API serializes namespaced creates and updates while checking those writes against matching hard limits. Accounting covers object counts, Pod requests and limits, PVC storage requests, and Service NodePort and LoadBalancer usage, including Pod scope and priority-class selectors.

Pod QoS calculation is shared by node status, quota scope matching, and resize validation. VolumeAttributesClass selectors evaluate each referenced class during transitions, and quota evaluators identify built-in resources by API group and resource name.

LimitRange admission reads the namespace's configured ranges when Pods and PVCs are created or PVC specs are updated. It applies missing container request and limit defaults to new Pods, records the applied defaults in the standard annotation, and enforces Container, Pod, and PersistentVolumeClaim minimums and maximums plus container and Pod limit-to-request ratios. The shared admission store also applies these rules to controller-created objects.

The PodDisruptionBudget controller reconciles matching Pods, controller scale, readiness, and pending evictions into policy/v1 status. Pod eviction checks the current disruption allowance, applies unhealthy Pod eviction policy, atomically reserves healthy-Pod disruptions, records the `DisruptionTarget` condition, and passes dry-run and deletion preconditions through the standard deletion path. Scheduler preemption uses budget status to rank candidates and remains available when every candidate would exceed a budget. Scheduled Pods stay stored through their configured termination grace period; unscheduled and terminal Pods complete deletion immediately, and pending graceful deletions resume after server restart.

The namespace controller waits five seconds after observing a namespace enter `Terminating`, then deletes Pods with configured grace periods before other namespaced resources, waits for content finalizers, and releases the `kubernetes` finalizer. Its status conditions report resource discovery, group-version parsing, deletion errors, remaining content, and remaining content finalizers; deletion errors are reported with remaining content so cleanup can retry. Namespace creates start Active with the `kubernetes` finalizer, namespace status updates remain available, and `namespaces/finalize` updates namespace finalizers independently. Creates of namespaced resources are rejected once their namespace is terminating. The ServiceAccount controller watches Namespace and ServiceAccount changes, ensures that active namespaces contain the `default` ServiceAccount, and recreates that account after deletion. Pod creation defaults the ServiceAccount identity to `default` and keeps the deprecated alias aligned. ServiceAccount admission checks that the account exists, copies image pull secrets when needed, and mounts the standard projected token, CA bundle, and namespace volume in init and application containers. Pod-level automount settings take precedence over account settings. Mirror Pods retain their original specs and are checked for ServiceAccount and Secret references. The root CA publisher reconciles `kube-root-ca.crt` in active namespaces when a CA bundle is configured. The ServiceAccount token controller populates explicitly annotated token Secrets and removes tokens for deleted accounts. Legacy token authentication checks the stored token and account identity, records usage dates, and honors invalidation labels. The cleanup controller uses the API tracking ConfigMap and preserves manually created, mounted, or recently used tokens. The persistent-volume controller assigns the newest default StorageClass to eligible claims and binds compatible static volumes to Immediate claims, checking class, capacity, access modes, selectors, and volume mode before recording the PV claim reference and PVC volume name. The scheduler checks bound-volume node affinity, chooses topology-compatible static volumes for `WaitForFirstConsumer` claims, prebinds the selected PV, and sets `volume.kubernetes.io/selected-node` to hand dynamic provisioning to an external provisioner. StorageClass `allowedTopologies` and CSIStorageCapacity records are evaluated with node labels when the CSI driver opts into capacity scheduling. Scheduling resource fit accounts for restartable init-container sidecars, Pod-level CPU, memory, and hugepage requests, Pod overhead, and Node Pod-slot capacity. The scheduler scores preferred node affinity and `PreferNoSchedule` taints with upstream default weights of 2 and 3, alongside resource-fit weight 1. Explicit topology spread constraints filter `DoNotSchedule` skew and score `ScheduleAnyway` rules, honoring `minDomains`, `matchLabelKeys`, and node affinity and taint inclusion policies. Pods that omit spread constraints use the default scheduler's hostname (`maxSkew: 3`) and zone (`maxSkew: 5`) rules with selectors derived from matching Services and supported controller owners. Inter-pod affinity filters required co-location and anti-affinity across topology domains, enforces symmetric hard anti-affinity, supports self-affinity for the first Pod in a group, and scores preferred rules with upstream default weights. Namespace selectors and `matchLabelKeys` and `mismatchLabelKeys` use live Namespace and Pod labels. The scheduler filters host-port collisions across assigned Pods using protocol and host IP, accounts for host-network port defaults, and reserves ports from restartable init-container sidecars. The shared replica controller manages `apps/v1` ReplicaSets and `core/v1` ReplicationControllers by claiming matching orphan Pods, scaling children, releasing Pods outside updated selectors, and reconciling replica readiness and availability status. The Deployment controller creates and adopts versioned ReplicaSets, applies RollingUpdate surge and availability limits or Recreate sequencing, supports pause and resume, publishes progress and availability conditions, and cleans up revision history. The DaemonSet controller evaluates node placement constraints, creates node-bound Pods with standard tolerations, runs RollingUpdate or OnDelete strategies, records ControllerRevision history, and reports per-node readiness and availability. The Service endpoint controller reconciles Pod membership, endpoint ports, readiness, termination, and address families into Endpoints and EndpointSlices.

The StatefulSet controller assigns stable ordinal identities, creates claims from volume templates, applies ordered or parallel scale behavior, rolls ControllerRevision-backed updates, and preserves PVCs according to retention policy.
PVC retention uses owner references on claims and Pods. User-supplied
StatefulSet finalizers remain in place during reconciliation.

The Job controller creates and adopts Pods for indexed and non-indexed completions, tracks indexed outcomes, retries failures with configured global or per-index backoff, applies Pod failure and success policies, enforces active deadlines and suspension, reports terminal status, and cleans completed Jobs by TTL. The CronJob controller parses standard cron fields, names, steps, ranges, lists, and macros; evaluates schedules in IANA time zones; enforces starting deadlines and concurrency policy; creates idempotently named Jobs with the scheduled timestamp; updates active and last-success status; prunes completed Job history; and cleans up child Jobs when CronJobs are deleted.

## Upstream contract

The compatibility baseline is Kubernetes v1.37. Public schemas and behavior follow the upstream Kubernetes API reference and API conventions. The initial built-in registry is derived from the vendored upstream OpenAPI document and records resources by group, version, kind, scope, subresources, and supported verbs.
