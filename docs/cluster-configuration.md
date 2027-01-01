# Cluster configuration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

On this page

- [API behavior](#api-behavior)
- [Etcd connections](#etcd-connections)
- [Node workloads and storage](#node-workloads-and-storage)

## API behavior

Built-in API deprecation warnings follow the v1.37 lifecycle metadata. Requests to
deprecated versions include a `Warning` header and contribute to
`apiserver_requested_deprecated_apis`. Audit events include the `k8s.io/deprecated` and
`k8s.io/removed-release` annotations when applicable.

Label selectors support equality, set membership, existence, and integer comparisons.
Field selectors support equality and inequality with escaped values. Each CRD version
can declare up to eight scalar fields in `spec.versions[].selectableFields`; the API
publishes them in OpenAPI and uses them for lists, watches, and collection deletes.

Set `KUBERNETES_EMULATION_VERSION=1.36` to select v1.36 API lifecycle metadata, OpenAPI
documents, field schemas, and feature gate defaults. The default is `1.37`. Set
`KUBERNETES_RUNTIME_CONFIG_EMULATION_FORWARD_COMPATIBLE=true` to allow explicitly
selected future APIs using their v1.37 schemas. Resource-specific validation and
defaulting also use the control plane's implemented behavior.

The API server supports Kubernetes Protobuf for built-in resources, including lists and
watch streams. Metadata-only responses also support Protobuf for custom resources.
Request YAML objects and lists with `Accept: application/yaml`. For HTTP 415, check the
request’s `Content-Type`. For HTTP 406, choose an available response format in `Accept`.
Request bodies can hold up to 3 MiB. Larger requests receive HTTP 413.
YAML in requests, static Pod manifests, and configuration files is read like Kubernetes
reads it: `0644` is octal, and `yes`, `no`, `on`, and `off` are booleans. Repeated keys
produce a warning in requests, or an error with `fieldValidation=Strict`. Files with
repeated keys are rejected.
Server-side tables support custom resource printer columns and the core and workload
resources listed in the table catalog. Custom resources use JSON or YAML for their full objects.
The server publishes its address through the `default/kubernetes` Service and its
endpoints. Set `KUBERNETES_API_ADVERTISE_ADDRESS` and `KUBERNETES_API_ADVERTISE_PORT` to
select the reachable address and port for each replica. Include the Service IP and
`kubernetes.default.svc` in the API TLS certificate when clients use them.

Pod defaults include container image pull policies, probe settings, volume modes, and
Pod-level resource requests and limits. `PodLevelResourcesFixDefaulting` defaults
Pod-level resources after mutating admission in v1.37. Set `H2CContainerProbe=true` in
`KUBERNETES_FEATURE_GATES` to enable HTTP/2 cleartext probes. The gate also defaults
HTTP probes to `HTTP1` when enabled.

Node status reports each Pod's `qosClass`. Quota scopes and resize validation use the
same QoS calculation, including Pod level resources and the
`PodLevelResourcesFixKubeletQOSClass` gate.

Built-in API versions follow the Kubernetes v1.37 default enablement list. Set
`KUBERNETES_RUNTIME_CONFIG` to select additional versions or resources. For example,
`api/all=false,api/v1/pods=true,apps/v1=true` serves core Pods and the apps v1
resources. Selectors include `api/all`, `api/ga`, `api/beta`, `api/alpha`, and
`api/legacy`, followed by group/version and group/version/resource settings. Specific
resource settings take precedence over version settings. Feature gates continue to
govern availability. Custom resources and registered APIService backends retain their
own availability settings.

## Etcd connections

For private etcd TLS, set `ETCD_CA_FILE` to the trusted CA bundle and optionally set
`ETCD_CERT_FILE` and `ETCD_KEY_FILE` together for client authentication. All configured
endpoints must use HTTPS. The files reload every 60 seconds by default. Set
`ETCD_TLS_RELOAD_INTERVAL_MS` to change the interval. Existing watches reconnect after a
successful rotation, and invalid replacements leave the last working credentials in
place.

Each etcd request has a 30-second deadline by default. Set `ETCD_REQUEST_TIMEOUT_MS` to
adjust the deadline for your environment. Watch streams continue until their
subscription closes or the connection ends.

## Node workloads and storage

The node runtime foundation includes a standalone node agent and a generic CRI v1 client
for upstream RuntimeService and ImageService operations. The agent registers the Node,
renews its Lease, watches Pods assigned to the node, reconciles sandbox and container
lifecycle, evaluates exec, HTTP, TCP, and gRPC startup, readiness, and liveness probes,
and reports Node and Pod status. Static Pods load from a local manifest file or
directory and an optional HTTP source; the agent runs each Pod locally and maintains its
mirror Pod in the API. The CRI client verifies the v1 runtime API, supports separately
configurable runtime and image endpoints, and defaults to the containerd Unix socket.

By default, the node agent also runs the cluster DNS listener on each reported node
address over UDP and TCP port 53. Grant the process permission to bind port 53, such as
`CAP_NET_BIND_SERVICE`. The API bootstraps the `kube-system/kube-dns` ClusterIP Service,
and the controller manager publishes ready node addresses through family-specific
EndpointSlices. DNS answers Service A and AAAA, SRV, headless Service endpoint,
ExternalName, reverse PTR, and DNS-version TXT records, and forwards other names through
the node resolver.

Pods default to `ClusterFirst` and receive the namespace and cluster search domains with
`ndots:5`. `Default` inherits the node resolver, `None` applies the Pod's explicit
`dnsConfig`, and `ClusterFirstWithHostNet` applies cluster DNS to host-networked Pods.

Linux nodes support inline NFS volumes and NFS-backed PersistentVolumeClaims. Install
the host NFS mount utilities and configure access to the export. The node reports
filesystem statistics and unmounts NFS targets during Pod cleanup.

Linux nodes also support native iSCSI volumes and iSCSI-backed PersistentVolumeClaims in
filesystem and raw block modes. Configure open-iscsi, host filesystem mount utilities,
and multipath tools when using redundant target portals. The node applies discovery and
session CHAP credentials from referenced Secrets, recovers volume state after restart,
reports filesystem statistics, and releases sessions after the last Pod using a target
exits.
