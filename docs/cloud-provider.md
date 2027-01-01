# Cloud provider integration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Set `KUBERNETES_CLOUD_PROVIDER_SOCKET` to an absolute Unix socket path to enable the cloud controller. The controller uses its own leader Lease. Set `KUBERNETES_CLOUD_CLUSTER_NAME` to identify the cluster in provider requests. The default is `kubernetes`.

Enable `KUBERNETES_NODE_EXTERNAL_CLOUD_PROVIDER=true` on each node to register with the cloud initialization taint. The cloud controller sets the provider ID, topology labels and addresses, then removes the taint. It checks unready nodes for provider existence and shutdown.

When `KUBERNETES_NODE_IPS` supplies a node address, the node publishes it in the `alpha.kubernetes.io/provided-node-ip` annotation. The cloud controller selects matching provider addresses in the configured order and retains the node hostname when the provider supplies none. A matching address for each configured IP enables initialization.

Load balancers receive the stable set of nondeleting nodes. The `node.kubernetes.io/exclude-from-external-load-balancers` label accepts Kubernetes boolean values, and the cluster autoscaler deletion taint is applied when the backend set is refreshed.

Set `KUBERNETES_CLOUD_CLUSTER_CIDRS` to comma-separated Pod ranges to enable route reconciliation for those ranges. When omitted, the controller uses `KUBERNETES_NODE_CIDR_CLUSTER_CIDRS` if configured. The provider's route list must contain only routes owned by this cluster. Routes outside the configured ranges are preserved.

To allocate Node Pod CIDRs, set `KUBERNETES_NODE_CIDR_ALLOCATION=true` and `KUBERNETES_NODE_CIDR_CLUSTER_CIDRS` to one IPv4 range, one IPv6 range, or a dual-stack pair in the desired order. Node masks default to 24 and 64. Override them with `KUBERNETES_NODE_CIDR_IPV4_MASK` and `KUBERNETES_NODE_CIDR_IPV6_MASK`. Service ranges are reserved using the API server's configured Service CIDRs. The allocator coordinates writes through the `kube-system/kube-node-cidr-allocation` ConfigMap.

## Adapter protocol

The socket serves HTTP POST requests with JSON bodies. Restrict socket access to the controller process. Successful responses use `{"result": ...}`. Operations that return void use `{"result": null}`. Errors use `{"error":{"code":"...","message":"..."}}`. Requests time out after 30 seconds.

| Path | Request fields | Result |
| --- | --- | --- |
| `/v1/describe` | none | `{ "name": "example", "capabilities": { "instances": true, "loadBalancer": true, "loadBalancerUpdate": true, "routes": true } }` |
| `/v1/instances/metadata` | `node` | `providerID`, optional `instanceType`, `nodeAddresses`, `zone`, `region`, `additionalLabels` |
| `/v1/instances/exists` | `node` | boolean |
| `/v1/instances/shutdown` | `node` | boolean |
| `/v1/loadBalancer/get` | `cluster`, `service` | boolean indicating existence |
| `/v1/loadBalancer/ensure` | `cluster`, `service`, `nodes` | Kubernetes LoadBalancerStatus |
| `/v1/loadBalancer/update` | `cluster`, `service`, `nodes` | null |
| `/v1/loadBalancer/delete` | `cluster`, `service` | null |
| `/v1/routes/list` | `cluster` | array of routes |
| `/v1/routes/create` | `cluster`, `route` | null |
| `/v1/routes/delete` | `cluster`, `route` | null |

Routes contain `name`, `targetNode`, `destinationCIDR`, and an optional `blackhole` flag. Create requests include `targetNodeAddresses`. Providers can return `enableNodeAddresses: true` and the addresses used by a route to have the controller refresh it when the node addresses change. Route creation failures set the node's `NetworkUnavailable` condition and are retried on reconciliation.

Ensure and delete operations should be idempotent. Set `loadBalancerUpdate` to enable updates of existing balancer backends when the node set changes. Providers can also use `ensure` for these changes. An `ImplementedElsewhere` error from load-balancer ensure, update, or delete allows another controller to handle that operation. Services with the cleanup finalizer are reconciled before the finalizer is removed, including when their class changes. Set capability fields only for supported operations. A TypeScript integration can also implement the `CloudProvider` interface directly.
