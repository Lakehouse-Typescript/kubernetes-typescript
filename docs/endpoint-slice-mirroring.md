# EndpointSlice mirroring

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The controller manager mirrors manually maintained core `Endpoints` into
`discovery.k8s.io/v1` EndpointSlices when a Service with the same name and
namespace omits its selector. Consumers can use the resulting slices for Service
discovery and traffic routing.

Each slice groups addresses by IP family and port set. The controller carries
readiness, hostnames, node names, and target references into the endpoints.
It mirrors up to 1,000 valid addresses per canonical Endpoints subset and
records warning Events for invalid addresses or addresses beyond that limit.

Mirrored slices carry the `endpointslice.kubernetes.io/managed-by` label
`endpointslicemirroring-controller.k8s.io` and an owner reference to the
source Endpoints. The controller copies source labels and annotations, excluding
the last change trigger and last applied configuration annotations. It updates
or recycles its slices as the source changes and removes them when the source
or Service disappears or the Service gains a selector.

Set `endpointslice.kubernetes.io/skip-mirror: "true"` on an Endpoints object
to manage its slices directly. Endpoints carrying the leader election annotation
are also excluded from mirroring.

The controller manager exposes mirroring change counters, sync histograms,
and endpoint and slice counts on `/metrics` under the
`endpoint_slice_mirroring_controller_` prefix.
