# Etcd backup and recovery

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[History compaction](#history-compaction) · [Save and verify](#save-and-verify) · [Restore into a new directory](#restore-into-a-new-directory) · [Endpoint failures](#endpoint-failures) · [Reconciling an uncertain write](#reconciling-an-uncertain-write)

## History compaction

The API server coordinates history compaction through etcd’s `compact_rev_key` and retains approximately five minutes of revisions by default. Set `ETCD_COMPACTION_INTERVAL_MS` to change the interval or to `0` to let the etcd operator manage compaction. Compaction applies to the entire etcd database. Use a dedicated etcd cluster or coordinate the policy with its operator.

Compacted list snapshots return HTTP 410 with a replacement continuation token. Clients can restart the list for a consistent snapshot or use the token to resume from the last key with an updated snapshot.

The backup command saves a complete point-in-time snapshot of one etcd member. It includes all keys in that member's database, including data outside the Kubernetes storage prefix. Use a dedicated etcd cluster for Kubernetes when independent recovery is important.

## Save and verify

Build the project, then select one healthy etcd endpoint and a new file path in an existing directory.

```sh
npm run build
npm run backup -- save --endpoint https://etcd.example.com:2379 \
  --ca /etc/etcd/ca.crt --cert /etc/etcd/client.crt --key /etc/etcd/client.key \
  --file /secure-backups/cluster-2026-12-15.db
npm run backup -- verify --file /secure-backups/cluster-2026-12-15.db
```

For token authentication, provide `ETCD_AUTH_TOKEN` through the environment. The token is sent as gRPC metadata. HTTPS uses the system trust store when `--ca` is omitted. The client certificate and key must be supplied together. Use `--timeout-ms` to adjust the default five-minute download deadline.

The command streams the database to a private temporary file, verifies its SHA-256 checksum, and publishes it only at a new destination. Existing backups stay intact. The destination filesystem must support hard links. The checksum detects accidental corruption. Protect backups and their storage with access controls and encryption. Keep the encryption-provider configuration, local encryption keys, KMS access, and required certificates available through a separate secure recovery process.

## Restore into a new directory

Install an `etcdutl` version compatible with the snapshot and etcd servers. The command checks the checksum and database structure, then uses `etcdutl` to create a new member directory. It requires an explicit positive revision bump and marks the restored revision compacted so Kubernetes watches can relist.

```sh
npm run backup -- restore --file /secure-backups/cluster-2026-12-15.db \
  --data-dir /var/lib/etcd-restored --name etcd-1 \
  --peer-url https://etcd-1.example.com:2380 --revision-bump 1000000000 \
  --cluster-token recovery-2026-12-15 --etcdutl /usr/local/bin/etcdutl
```

Choose a bump large enough to exceed the highest revision clients could have observed since the snapshot. Estimate the write rate and snapshot age, then allow a margin. The example value is illustrative. For a multi-member cluster, restore the same snapshot separately on each member with the same `--initial-cluster` configuration, `--cluster-token`, and revision bump. Give each member its own name, peer URL, and new data directory. For example, `--initial-cluster 'etcd-1=https://etcd-1.example.com:2380,etcd-2=https://etcd-2.example.com:2380,etcd-3=https://etcd-3.example.com:2380'`.

Before starting the restored cluster, stop or isolate the original members and clients. Start the new members with matching names, peer URLs, cluster configuration, and data directories. Configure their TLS credentials and client endpoints, verify cluster health and restored API objects, then reconnect the control plane. Retain the original data directories for recovery until the restored cluster is verified. A failed restore can leave the new directory behind for inspection.

For recovery details and version guidance, see the [etcd recovery guide](https://etcd.io/docs/v3.6/op-guide/recovery/).

## Endpoint failures

List every etcd member in `ETCD_ENDPOINTS`. The API server prefers members that answer and checks unresponsive members in the background. During idle periods, it checks each member serving a watch with a linearizable read every 30 seconds. If the member stops, becomes partitioned or loses quorum, the check fails within ten seconds and its watches move to another member.

Etcd watch streams stay open while resources are idle and close when the caller cancels. After an interruption, a watch resumes at the next event and delivers each event exactly once. When compaction has removed those events, clients receive HTTP 410 and relist. Start etcd with `--watch-progress-notify-interval=60s` to keep quiet watches ahead of compaction and to send clients regular bookmarks. The etcd default is ten minutes, which is longer than the default compaction interval.

After a disconnect during a write, the API server reads the object back to check whether etcd applied the change. It retries only when it can guarantee a single application of the write. HTTP 504 indicates an uncertain outcome. Read the object before trying again.

## Reconciling an uncertain write

A leader change or disconnect can interrupt the response after a write
commits. After a timeout, HTTP 504, or a lost connection, read the object
by namespace and name and compare it with the intended state.

- **Create.** Pick a stable `metadata.name` and include an operation ID in
  an annotation. A matching ID and desired fields confirm the result. If
  the name is free and creation is still needed, retry with the same name
  and ID. On `AlreadyExists`, read and compare again. For `generateName`,
  use a unique operation label to find existing results before retrying.
- **Update.** Check `metadata.uid` to identify the original object. If the
  desired fields are present, the operation is complete. Otherwise, merge
  the intended change into the latest state and use its
  `metadata.resourceVersion` for the next update. Reconcile again on conflict.
- **Delete.** A missing object or a different UID confirms that the original
  object is gone. A `deletionTimestamp` signals deletion in progress. When
  retrying, set `DeleteOptions.preconditions.uid` to the original UID and
  include `resourceVersion` when the operation depends on a specific version.

Bound retries by an attempt limit and a deadline. Use exponential backoff
with jitter between reads and surface unresolved identity or ownership
conflicts to the caller.
