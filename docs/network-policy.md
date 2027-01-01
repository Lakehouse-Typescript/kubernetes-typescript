# NetworkPolicy API

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

NetworkPolicy resources select Pods in their namespace and define allowed
ingress and egress traffic. An empty Pod selector selects all Pods in the
namespace. When `policyTypes` is omitted, the API defaults it to `Ingress`
and includes `Egress` when egress rules are present. Port protocols default
to `TCP`.

The API validates selector keys, values and operators, peer combinations,
protocols, port names and ranges, and IPBlock exception containment. A peer
can combine Pod and namespace selectors. An IPBlock defines a separate peer.
Existing CIDR values and selector expressions receive Kubernetes compatibility
handling on updates.

`StrictIPCIDRValidation` is enabled by default. It checks for network
addresses with zero host bits and excludes IPv4-mapped IPv6 addresses and
leading zeros. The feature gate can be configured with
`KUBERNETES_FEATURE_GATES`. Accepted noncanonical IPv6 values produce
warnings.

The node network-policy service watches policies, Pods, and Namespaces and
applies their combined rules through the configured network backend. See
[architecture](architecture.md#component-model) for the bundled Linux backend.
Each watch resumes from a fresh list after its resource version expires.
Failed rule updates retry with backoff, and Pod startup waits for protection
to be installed. Pod label and port changes refresh the rules.

Rules receive only valid Pod addresses and CIDRs in canonical form.
IPv6 neighbor discovery stays available so isolated Pods keep their gateway.

The API behavior follows the Kubernetes v1.37
[networking validation](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/apis/networking/validation/validation.go)
and [defaulting rules](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/apis/networking/v1/defaults.go).
