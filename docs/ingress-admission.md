# Ingress admission

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The API server assigns the default IngressClass to new Ingress resources when
`spec.ingressClassName` and the legacy class annotation are both absent. An
IngressClass becomes the default by setting
`ingressclass.kubernetes.io/is-default-class: "true"` on its metadata.

When several classes are marked as defaults, the v1.37 admission implementation
selects the most recently created class. Classes with the same creation time
are ordered by name. The selected class is visible to mutating admission
webhooks.

Ingress validation covers service and resource backends, port names and
numbers, HTTP path types, DNS and wildcard hosts, TLS secret names, and class
names. The legacy class annotation must match the class name when both are
specified on creation. Existing Ingress values receive the upstream
compatibility handling during updates.

IngressClass parameter references default to `Cluster` scope. A `Namespace`
reference requires a namespace, while a `Cluster` reference leaves it unset.
The controller field is immutable. Ingress load balancer status is validated
through the status subresource.

The behavior follows the Kubernetes v1.37
[admission plugin](https://github.com/kubernetes/kubernetes/blob/v1.37.0/plugin/pkg/admission/network/defaultingressclass/admission.go),
[networking validation](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/apis/networking/validation/validation.go),
and [API defaults](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/apis/networking/v1/defaults.go).
