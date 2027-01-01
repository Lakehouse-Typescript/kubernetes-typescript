# Pod garbage collection

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The controller manager checks Pods every 20 seconds. It collects:

- Terminal Pods above the configured cluster threshold, preferring evicted
  Pods and then older Pods.
- Terminating Pods on Nodes in a non-ready state that carry the
  `node.kubernetes.io/out-of-service` taint.
- Pods assigned to a Node that remains absent for 40 seconds.
- Terminating Pods awaiting Node assignment.

The collector marks active Pods as failed before requesting deletion.
Orphaned Pods also receive a `DisruptionTarget` condition. Pod finalizers
continue to govern deletion.

The terminal Pod threshold defaults to 12,500. Set
`KUBERNETES_TERMINATED_POD_GC_THRESHOLD` to another nonnegative integer.
Set it to zero to collect the other categories and disable the terminal Pod limit.

The controller manager's `/metrics` endpoint exposes
`pod_gc_collector_force_delete_pods_total` and
`pod_gc_collector_force_delete_pod_errors_total` by namespace and reason.
