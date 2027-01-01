# API lists and watches

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Embedded storage and client transport](#embedded-storage-and-client-transport) · [Keeping a local cache](#keeping-a-local-cache) · [Resuming a watch](#resuming-a-watch) · [Memory watch metrics](#memory-watch-metrics)

Lists return a resource version for their snapshot. Set `limit` to page
through that snapshot and pass the returned `metadata.continue` value to the
next request with the same resource, namespace, and selectors. Cursors work
across API servers sharing the same storage. Storage history determines how
long a snapshot remains available.

Use `resourceVersionMatch=Exact` with a nonzero resource version to read a
historical snapshot. `NotOlderThan` returns a snapshot at least as recent as
the requested version. For a paginated list with a nonzero resource version,
the match option defaults to the exact version. A compacted snapshot returns HTTP 410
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
backend. Set `sendInitialEvents=false` to skip the initial list and start
watching directly, including when the resource version is empty or zero.

An update that preserves all field values returns the stored object and
its current version. The watch stream stays unchanged. An object encrypted with an old key
is still rewritten, so replacing Secrets with themselves completes a key
rotation. Objects larger than the etcd request limit, 1.5 MiB by default, are
rejected with HTTP 413.

In a storage transaction, changed objects share one revision and unchanged
objects keep their own versions. The memory store commits the whole batch
before calling watch projections. A failed batch leaves the previous snapshot
and its watch history intact.

## Embedded storage and client transport

Use the public storage entry point to keep API objects and their watch history
in an etcd v3 store. An API-only process can reuse the same prefix across restarts.

```ts
import { startApiServer } from "kubernetes-typescript/server";
import { EtcdV3ObjectStore } from "kubernetes-typescript/storage";

const store = new EtcdV3ObjectStore({
  endpoints: ["http://127.0.0.1:2379"],
  prefix: "/example",
  compactionIntervalMs: 0,
});
const api = await startApiServer({ host: "127.0.0.1", port: 0, store });
try {
  console.log(api.address);
} finally {
  await api.close();
  await store.close();
}
```

The third argument to `KubernetesApiClient` accepts a timeout in milliseconds or
an options object with `requestTimeoutMs` and `fetch`. A client-specific fetch
function handles ordinary requests, all list pages and watch reconnects.
Use it to share the connection pool configured for a particular cluster.

The watch reader assembles each UTF-8 event across network chunks. A truncated
final character restarts the stream from its saved position. A malformed byte
inside an event reports a decoding error so a consumer can keep its current state.

## Keeping a local cache

`KubernetesApiClient.listAndWatch<T>(path, signal)` returns an async iterator
of `KubernetesListWatchEvent<T>`. Start with a collection path. You can set
`labelSelector`, `fieldSelector` and `limit` once each. The client sends the
same selectors to the list and the watch. The limit applies only to list
pages. The client manages continuation tokens and resource versions.

- `SNAPSHOT` contains the complete `items` array at one resource version.
  Replace the whole cache, even when the array is empty.
- `ADDED`, `MODIFIED` and `DELETED` carry an `object`. Update or remove it by
  key. Include the namespace in the key for a cross-namespace cache.
- `BOOKMARK` reports progress and preserves the cache.

Each event includes a `resourceVersion`. Several changes can share one
version. Reconnects can replay those changes, so applying one twice must
be safe. HTTP 410 during paging or watching discards the expired snapshot
and starts a fresh list after a short backoff. Other list errors and
permanent watch errors reach the caller. Abort the signal to stop.

The complete snapshot must fit in memory. For incremental processing,
use `listPages(path, signal)`. When resuming from a saved `continue` token,
the client omits `resourceVersion` and `resourceVersionMatch` because the
token already identifies the snapshot.

## Resuming a watch

`watch(path, query, signal)` keeps selectors from the path across reconnects.
Values in `query` take precedence over matching path parameters. The client
sets `watch=true`, `allowWatchBookmarks=true` and `timeoutSeconds=300`.

During initial delivery, synthetic `ADDED` events arrive in key order. Each
object carries its own version, so the first bookmark marks the snapshot's
version. An interruption before that bookmark restarts initial delivery and
can repeat objects. Use `listAndWatch()` when a cache needs a single complete
snapshot before applying live changes.

Start a watch from the `metadata.resourceVersion` of a completed list. The
memory store reads retained changes on demand in commit order, including
each change that shares a transaction revision. It buffers new live events
separately and delivers them after the replay.

The node agent and `listAndWatch()` replay the last unconfirmed revision on
reconnect. For example, if Pods A and B changed at version 12 and the stream
ends after A, the client resumes from the previous complete version. It can
receive A again before B. A bookmark confirms all changes through its version.
For the lower-level `watch()` method, set `replayLastRevision: true` and pass
a starting resource version to opt in.

The client retries watch interruptions, HTTP 429 and server errors with
backoff. The newline after a complete final event is optional. If the stream
ends partway through a JSON object, the client reconnects at the last
complete event’s version. A malformed newline-terminated event raises an error.
Aborting the signal discards unread events, including those already buffered.

A watch can return HTTP 410 when its starting version has expired. During
streaming, a 410 `ERROR` event means that unread history expired or the
live queue filled. In either case, list again with the same scope and
selectors, replace the local snapshot, and watch from the new list version.

Each memory watch can queue up to 4,096 live events or 8 MiB by default.
Embedded servers can tune both limits independently of history retention
with the fourth argument to `MemoryObjectStore`. Each limit takes a positive
integer. For example, this store retains up to 100,000 changes within the
default history byte budget and gives each live queue room for 2,048 events
or 4 MiB.

```ts
const store = new MemoryObjectStore(100_000, undefined, undefined, {
  maxBufferedEvents: 2_048,
  maxBufferedBytes: 4 * 1024 * 1024,
});
```

## Memory watch metrics

The API server exposes these metrics at `/metrics` with the prefix
`api_server_memory_watch_`. Embedded applications can also call
`store.watchMetrics()`.

| Metric suffix | Meaning |
| --- | --- |
| `active` | Open memory store subscriptions, including internal consumers |
| `buffered_events`, `buffered_bytes` | Live events and estimated bytes waiting across active queues |
| `pending_history_entries` | Retained entries left to scan across subscriptions, before filtering |
| `replayed_events_total` | Historical events yielded by the store, before HTTP response filtering |
| `replay_duration_seconds_count`, `replay_duration_seconds_sum` | Completed replays and their total elapsed seconds, including time waiting for readers |
| `relists_total` | Watches requiring a relist, grouped by `reason="expired"` for lost history and `reason="overflow"` for a full live queue |

For writes interrupted by a disconnect, see [reconciling an uncertain write](etcd-recovery.md#reconciling-an-uncertain-write).
