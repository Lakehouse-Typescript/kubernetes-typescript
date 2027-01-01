# Service traffic distribution

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Set a Service's `spec.trafficDistribution` to `PreferSameZone` or
`PreferSameNode` to publish topology hints on ready EndpointSlice entries.
`PreferClose` uses the same zone hints. The proxy chooses node hints when
every ready endpoint has them and the local node is represented. It then
considers zone hints and falls back to the full endpoint set.

Annotate a Service with `service.kubernetes.io/topology-mode: Auto` to spread
zone hints in proportion to each zone's allocatable CPU. The annotation takes
precedence over `spec.trafficDistribution`.

`internalTrafficPolicy: Local` and `externalTrafficPolicy: Local` select
local endpoints for their respective traffic. When the set of ready endpoints
in the selected scope is empty, the proxy uses serving, terminating endpoints in that
scope. Health checks count ready local endpoints.

The Linux iptables, nftables, and IPVS backends share endpoint selection.
Windows HCN uses the same selection for its load balancer policies.

The default proxy handles Services that omit the
`service.kubernetes.io/service-proxy-name` label. A labeled Service can be
assigned to an alternative proxy. Load balancer routing uses assigned VIPs
from `status.loadBalancer.ingress`, including entries with the default IP mode.

For ClientIP affinity, iptables and nftables share endpoint state across a
Service port's traffic policies. Port reordering preserves that state. Set
`spec.sessionAffinityConfig.clientIP.timeoutSeconds` to control the sticky
time. The default is 10,800 seconds.

Linux proxy modes reconcile UDP conntrack entries when the set of Service
frontends or serving endpoints changes. Existing flows to serving endpoints
are retained, including endpoints outside the current traffic policy. NodePort
cleanup matches local node addresses and selects ports with serving endpoints.
The proxy uses Python 3 to transport netfilter messages through a Linux socket;
set `KUBERNETES_SERVICE_PROXY_CONNTRACK_PYTHON` to select the executable.
The process needs `CAP_NET_ADMIN`. Cleanup errors are logged and retried on the
next synchronization.

## Service endpoints

The endpoint controller indexes Services, Pods, Nodes, Endpoints and
EndpointSlices from watches. Service changes queue the affected Service.
Pod changes queue Services matching the old or new labels, and Node zone
changes refresh topology information. Managed resources are reconciled
independently for each Service.

A Service being deleted keeps its endpoints current until it is gone, and its
Endpoints object is then removed even if a user created it. When the
controller starts, it also removes orphaned Endpoints. Services
that lose their selector or become ExternalName keep their last slices.

Endpoints objects hold up to 1,000 addresses. Larger sets are truncated and
annotated with `endpoints.kubernetes.io/over-capacity: truncated`.
EndpointSlices always carry the full set.

