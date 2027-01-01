# Service address allocation

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The API server creates the default `kubernetes` ServiceCIDR from the configured
Service ranges. Additional `networking.k8s.io/v1` ServiceCIDRs can supply
addresses for the cluster's configured IP families. The ServiceCIDR controller
publishes the `Ready` condition and protects ranges with a finalizer.

## Configure ranges

Set these values consistently on every API server:

```sh
KUBERNETES_SERVICE_CLUSTER_IP_RANGES=10.96.0.0/12
KUBERNETES_SERVICE_NODE_PORT_RANGE=30000-32767
```

The first setting accepts one CIDR or a comma-separated IPv4 and IPv6 pair.
IPv6 Service ranges use prefix lengths of 64 or greater. Adding the second
family to an existing primary range upgrades the default ServiceCIDR and
allocation state to dual stack.

Create an additional range with a ServiceCIDR:

```yaml
apiVersion: networking.k8s.io/v1
kind: ServiceCIDR
metadata:
  name: additional-services
spec:
  cidrs:
    - 10.112.0.0/16
```

The controller marks the range ready for allocation. A dual stack ServiceCIDR
can contain one CIDR for each address family. An existing CIDR is immutable;
the second family can be appended to a single stack range.

## Address ownership and cleanup

Each allocated ClusterIP has an IPAddress named for its canonical address.
The object references its Service and carries the
`ipaddress.kubernetes.io/managed-by` and `ipaddress.kubernetes.io/ip-family`
labels. Service changes and their address reservations are committed together.
The API server repairs missing reservations for existing Services and removes
orphaned reservations after the allocation grace period.

Dynamic allocation prefers the upper portion of each range, leaving the lower
portion available for explicit addresses. Explicit ClusterIPs can use any
available address in a ready range. NodePorts and health check ports use the
configured NodePort interval and share the transactional allocation state.

Service requests use the Kubernetes v1.37 defaults for protocols, target ports,
session affinity, and traffic policies. A LoadBalancer allocates NodePorts by
default. Set `spec.allocateLoadBalancerNodePorts` to `false` to manage those
ports explicitly. A LoadBalancer with `externalTrafficPolicy: Local` also
receives a health check NodePort.

Headless Services use `clusterIP: None`. For selectorless Services, the
default IP family policy includes both families so they can represent
externally managed endpoints. Selector-based headless Services follow the
cluster's configured families.

The API validates port names and protocols, selectors, address ranges, and
type-specific fields after mutating admission. Changing a Service type clears
unchanged fields specific to the previous type, while explicit changes remain subject to
validation. LoadBalancer status accepts IPs and DNS hostnames through the
`status` subresource.

Deleting a ServiceCIDR stops new allocations from that range. Its finalizer
retains the range while managed IPAddresses depend on it. Moving Services to
another range or providing an overlapping ready range allows deletion to
finish after the controller's grace period.
