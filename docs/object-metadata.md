# Object metadata

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The API validates labels, annotations, owner references, finalizers, and
managed fields on Kubernetes resources. Namespaced resources use the
namespace from the request path. Annotation keys are case-insensitive for
validation, and their combined keys and values can occupy up to 256 KiB.

An owner reference identifies its owner by API version, kind, name, and UID.
One owner can be marked as the controller. During deletion, clients can
remove existing finalizers as cleanup finishes.

Metadata validation runs after mutating admission. Managed field entries
record the operation and field manager used for each write.

The server owns `uid`, `deletionTimestamp`, and `deletionGracePeriodSeconds`.
A replacement that names another UID returns 409, and a patch that changes one
of these fields returns 422. Leave `resourceVersion` unset when creating an
object.

A server-side apply conflict lists each conflicting manager and the fields it
owns.

## Deleting objects

A delete accepts its options in the query or in a `DeleteOptions` body. A dry
run requested in either place leaves the object stored. Repeat a delete with
another propagation policy to change how dependents are handled.

By default, Jobs and ReplicationControllers orphan their Pods. The Job response
includes a warning. Other resources use background deletion. Delete namespaces
individually. The API protects `default`, `kube-system` and `kube-public` from deletion.

## Managed fields

Ordinary updates can supply decodable managed fields or clear ownership with
an empty list. Live ownership is the fallback for updates and the source for
subresource writes.

Server-side apply follows the Kubernetes field manager. The first apply to an
unowned object records the existing fields under `before-first-apply`,
and an object keeps at most ten separate update entries; older ones are merged.
Fields that an earlier `kubectl apply` set move to the new manager when a client
switches to server-side apply. Applying the same configuration again leaves the
object and its `resourceVersion` unchanged.

If an object fits within the storage limit after removing its managed fields
but exceeds it with those fields included,
ordinary writes omit them. Server-side apply returns HTTP 413 in that case.
