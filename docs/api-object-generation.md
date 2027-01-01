# API object generation

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The API server and controllers maintain `metadata.generation` using the
Kubernetes resource strategy for each kind. Workload controllers can use the
generation to associate reported status with the desired state they observed.

Deployments advance the generation when their spec or annotations change.
Most other workload resources advance it when their spec changes. PodTemplates
track their template, webhook configurations track their webhooks, and
EndpointSlices track their contents and labels. Custom resources track changes
outside metadata; when a status subresource is configured, status updates
retain the current generation.

DaemonSets also maintain the
`deprecated.daemonset.template.generation` annotation as their Pod template
changes. A deletion that leaves an object pending finalization advances a
positive generation when deletion begins.

The `HPAGeneration` feature gate controls generation tracking for
HorizontalPodAutoscalers. It defaults to enabled in v1.37. To enable it
with v1.36 emulation, set `KUBERNETES_FEATURE_GATE_VERSION=1.37` and
`KUBERNETES_FEATURE_GATES=HPAGeneration=true`.
