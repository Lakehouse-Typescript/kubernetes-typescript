# Object metadata

The API validates labels, annotations, owner references, finalizers, and
managed fields on Kubernetes resources. Namespaced resources use the
namespace from the request path. Annotation keys are case-insensitive for
validation, and their combined keys and values can occupy up to 256 KiB.

An owner reference identifies its owner by API version, kind, name, and UID.
One owner can be marked as the controller. During deletion, clients can
remove existing finalizers as cleanup finishes.

Metadata validation runs after mutating admission. Managed field entries
record the operation and field manager used for each write.

Ordinary updates can supply decodable managed fields or clear ownership with
an empty list. Live ownership is the fallback for updates and the source for
subresource writes.
