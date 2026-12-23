# API lists and watches

Lists return a resource version for their snapshot. Set `limit` to page
through that snapshot and pass the returned `metadata.continue` value to the
next request with the same resource, namespace, and selectors. Cursors work
across API servers sharing the same storage. Storage history determines how
long a snapshot remains available.

Use `resourceVersionMatch=Exact` with a nonzero resource version to read a
historical snapshot. `NotOlderThan` returns a snapshot at least as recent as
the requested version. A paginated list with a nonzero resource version and no
match option uses the exact version. A compacted snapshot returns HTTP 410
with a replacement continuation token for resuming at the latest version.
Start a new list when a single consistent snapshot is required.

For a named GET, `resourceVersion` is a minimum version. A request for a
future version retries for up to three seconds, then returns HTTP 504 with a
`ResourceVersionTooLarge` cause. Closing the request stops the retry.

Watches accept `sendInitialEvents=true` with
`resourceVersionMatch=NotOlderThan`. The stream begins with synthetic
`ADDED` events. With `allowWatchBookmarks=true`, the initial completion
bookmark carries the `k8s.io/initial-events-end` annotation. Later bookmarks
carry storage progress in stream order. Their timing depends on the storage
backend. Set `sendInitialEvents=false` to start watching without an initial
list, including when the resource version is empty or zero.

A watch that reads too slowly ends with a 410 `ERROR` event once 4,096 events
or 8 MiB are waiting. Relist and start a new watch.

An update that changes nothing returns the stored object with its current
resource version. It sends no watch event. An object encrypted with an old key
is still rewritten, so replacing Secrets with themselves completes a key
rotation. Objects larger than the etcd request limit, 1.5 MiB by default, are
rejected with HTTP 413.
