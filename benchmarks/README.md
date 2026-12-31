# Performance benchmarks

The [design choices](decisions.md) include ranked approaches and local measurements.

Run each scenario in its own process with Node.js 22.13 or newer and the project dependencies installed.

Measure batches of Pod updates with one storage watch per namespace. Use
`--http` to watch individual Nodes by `metadata.name`, as the service proxy does.
Each batch updates one object per watcher and waits for every event. The
benchmark checks each object's name, namespace and revision, skips two warmup
batches and reports elapsed time and process CPU time. Use `--build /path/to/project`
to test a compiled revision.

```sh
node --expose-gc --import tsx benchmarks/watch-routing.mjs --watchers 5000
node --expose-gc --import tsx benchmarks/watch-routing.mjs --http --watchers 100
```

Measure repeated Pod lists with a different value of the same label on each request.
Use `--width 2` to select two values with `in`. Add `--compound` to put a label
that matches every Pod first in the selector.
The benchmark warms up with ten lists, then checks every returned name, its order
and whether another page is available. Use `--http` for the local API server or
`--build /path/to/project` to compare compiled revisions.

```sh
node --expose-gc --import tsx benchmarks/label-lists.mjs --pods 30000 --buckets 1000 --iterations 100
node --expose-gc --import tsx benchmarks/label-lists.mjs --pods 30000 --buckets 1000 --iterations 100 --http
node --expose-gc --import tsx benchmarks/label-lists.mjs --width 2 --compound --http
node --expose-gc --import tsx benchmarks/label-lists.mjs --pods 30000 --buckets 2 --limit 10 --iterations 1000
```

Measure the heap retained by the DNS Pod cache after one refresh from a local
HTTP fixture. The benchmark checks the snapshot version, cache size and every
Pod address. Run it in separate processes to compare revisions.

```sh
node --expose-gc --import tsx benchmarks/dns-pod-cache.mjs --pods 10000 --bytes 4096
```

Compare filtered and unrestricted HTTP watches with a replay from the
same resource version. Each cycle updates, deletes and recreates ConfigMaps,
verifies the original paginated snapshot and checks delivery of a live
update after replay. Use a multiple of three for `--changes`.

```sh
node --expose-gc --import tsx benchmarks/watch-replay.mjs --objects 12000 --changes 18000 --cycles 2
```

Each line reports replay time, heap and resident bytes, event-loop delay
and cumulative memory watch metrics. Increase `--cycles` for a local soak.
The store retains up to 100,000 changes within its default history byte
budget.

Measure HTTP Pod status updates with or without existing field ownership.

```sh
node --expose-gc --import tsx benchmarks/api-status-updates.mjs --updates 200 --pods 64 --env 32 --clients 8
node --expose-gc --import tsx benchmarks/api-status-updates.mjs --updates 200 --pods 64 --env 32 --clients 8 --managed
```

Use `--build /path/to/project` for compiled revisions. Timing excludes fixture
creation. Each response is checked for its Pod identity and status.

Measure Pod normalization separately with configurable environment size and
warmup.

```sh
node --expose-gc --import tsx benchmarks/pod-normalization.mjs --iterations 150 --env 64
```

The result includes a signature and checks that the input remains unchanged.
Use `--build /path/to/project` to compare compiled revisions.

Measure status merge patches against full-object merging. The `--full` mode
merges the whole Pod and selects the fields used by status preparation.

```sh
node --expose-gc --import tsx benchmarks/status-merge-patches.mjs --iterations 1000 --env 64 --managed
node --expose-gc --import tsx benchmarks/status-merge-patches.mjs --iterations 1000 --env 64 --managed --full
```

Both modes check the result and confirm that the input remains unchanged.

```sh
node --expose-gc --import tsx benchmarks/performance.mjs --scenario pages --pods 30000
node --expose-gc --import tsx benchmarks/performance.mjs --scenario list-full --pods 12000
node --expose-gc --import tsx benchmarks/performance.mjs --scenario list-projected --pods 12000
node --expose-gc --import tsx benchmarks/performance.mjs --scenario cache-list-full --pods 4000 --iterations 5
node --expose-gc --import tsx benchmarks/performance.mjs --scenario cache-list-projected --pods 12000
node --expose-gc --import tsx benchmarks/performance.mjs --scenario watch-full
node --expose-gc --import tsx benchmarks/performance.mjs --scenario watch-projected
node --expose-gc --import tsx benchmarks/performance.mjs --scenario node-list --pods 30000 --nodes 300 --page-size 100
node --expose-gc --import tsx benchmarks/performance.mjs --scenario node-cache-list --pods 20000 --nodes 200
node --expose-gc --import tsx benchmarks/performance.mjs --scenario node-watch --pods 30000 --nodes 300
node --expose-gc --import tsx benchmarks/performance.mjs --scenario node-churn --pods 1000 --nodes 1000 --iterations 10
node --expose-gc --import tsx benchmarks/performance.mjs --scenario history-churn --pods 1000 --iterations 10
node --expose-gc --import tsx benchmarks/performance.mjs --scenario scheduler --pods 5000 --nodes 100
node --expose-gc --import tsx benchmarks/performance.mjs --scenario scheduler-backlog --pods 10000 --nodes 400 --iterations 25
node --expose-gc --import tsx benchmarks/scheduler-snapshot-churn.mjs --pods 10000 --changes 24 --cycles 10
node --expose-gc --import tsx benchmarks/scheduler-snapshot-churn.mjs --pods 10000 --changes 0 --cycles 100 --cached-store
node --expose-gc --import tsx benchmarks/scheduler-snapshot-churn.mjs --pods 5000 --changes 8 --cycles 20 --cached-store --read-latency-ms 5
node --expose-gc --import tsx benchmarks/scheduler-candidates.mjs --nodes 200 --volumes 8 --mode claims --cycles 200
node --expose-gc --import tsx benchmarks/scheduler-candidates.mjs --nodes 200 --assigned-pods 10000 --nominated-pods 20 --cycles 300
node --expose-gc --import tsx benchmarks/scheduler-candidates.mjs --nodes 200 --assigned-pods 10000 --cycles 100 --matching-service --services 1000 --assign-each-cycle
node --expose-gc --import tsx benchmarks/scheduler-candidates.mjs --nodes 1000 --assigned-pods 10000 --cycles 100 --hard-topology hostname --assign-each-cycle
node --expose-gc --import tsx benchmarks/scheduler-candidates.mjs --nodes 1000 --assigned-pods 10000 --cycles 100 --hard-topology zone --assign-each-cycle
node --expose-gc --import tsx benchmarks/scheduler-volume-filters.mjs --scenario csi --nodes 200 --pods 10000 --cycles 30 --assign-each-cycle
node --expose-gc --import tsx benchmarks/scheduler-volume-filters.mjs --scenario rwop --nodes 200 --pods 10000 --cycles 30 --assign-each-cycle
node --expose-gc --import tsx benchmarks/scheduler-volume-filters.mjs --scenario csi --attachments-per-node 2
node --expose-gc --import tsx benchmarks/scheduler-volume-filters.mjs --scenario inline
node --expose-gc --import tsx benchmarks/scheduler-workloads.mjs --case preemption --nodes 300 --pods 3000 --pending 300
node --expose-gc --import tsx benchmarks/pod-binding.mjs --pods 500 --env 32
node --import tsx benchmarks/watch-fan-out.mjs --watchers 100 --changes 200
node --expose-gc --import tsx benchmarks/performance.mjs --scenario json-times --pods 12000 --iterations 20
node --expose-gc --import tsx benchmarks/api-lists.mjs --objects 12000 --clients 3 --bytes 4096
node --expose-gc --import tsx benchmarks/api-lists.mjs --representation metadata --selector app=even
node --expose-gc --import tsx benchmarks/api-lists.mjs --resource pods --representation metadata --objects 3000 --bytes 4096
node --expose-gc --import tsx benchmarks/api-lists.mjs --resource pods --label-buckets 100 --selector app=0
node --expose-gc --import tsx benchmarks/api-lists.mjs --resource pods --objects 10000 --field-selector metadata.name=item-00009999 --limit 1
node --expose-gc --import tsx benchmarks/api-lists.mjs --resource pods --objects 10000 --label-buckets 100 --selector app=1 --limit 500
node --expose-gc --import tsx benchmarks/api-lists.mjs --representation protobuf --objects 6000 --clients 2
node --expose-gc --import tsx benchmarks/api-lists.mjs --method HEAD --objects 12000 --clients 3
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario discovery
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario registry
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario schema
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario v3-schema --version 1.36
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario v3-schema --resource deployments
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario v3-cycle --iterations 3
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario crd
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario validation --objects 5000 --iterations 2
node --expose-gc --import tsx benchmarks/openapi.mjs --scenario cycle
node --expose-gc --import tsx benchmarks/openapi-aggregation.mjs --documents 3 --iterations 3
node --expose-gc --import tsx benchmarks/normalize.mjs --objects 100 --managed-fields 200 --fields 40
node --expose-gc --import tsx benchmarks/json-times.mjs --kind Pod --items 100000
node --expose-gc --import tsx benchmarks/service-endpoints.mjs --services 1000 --pods-per-service 10 --payload 0 --changes 500
node --expose-gc --import tsx benchmarks/service-endpoints.mjs --services 500 --pods-per-service 10 --payload 32
node --expose-gc --import tsx benchmarks/endpoint-node-routing.mjs --services 1000 --nodes 100
node --expose-gc --import tsx benchmarks/endpoint-watch.mjs --mode endpoint --updates 1000 --env 32 --statuses 50
node --expose-gc --import tsx benchmarks/endpoint-watch.mjs --mode full --updates 1000 --env 0 --statuses 0 --relevant-every 1
node --expose-gc --import tsx benchmarks/endpoint-pod-comparison.mjs --mode inputs --iterations 150000
node --expose-gc --import tsx benchmarks/endpoint-pod-comparison.mjs --mode full --iterations 150000 --relevant-every 100
node --expose-gc --import tsx benchmarks/node-pod-checks.mjs --pods 10000 --iterations 30 --probe-every 100 --due-every 1000
node --expose-gc --import tsx benchmarks/node-pod-checks.mjs --scenario both --probe-every 1 --restart-every 1000 --deadline-every 1000
node --expose-gc --import tsx benchmarks/node-stats-summary.mjs --mode cpu --pods 1000 --containers 8
node --expose-gc --import tsx benchmarks/node-stats-summary.mjs --mode full --pods 1000 --containers 8
node --expose-gc --import tsx benchmarks/node-stats-cache.mjs --mode cpu --pods 10000 --idle-ms 5500
node --expose-gc --import tsx benchmarks/node-image-status.mjs --images 50000 --limit 50 --layout random
node --expose-gc --import tsx benchmarks/node-storage-checks.mjs --pods 1000 --containers 3 --status-latency-ms 1
node --expose-gc --import tsx benchmarks/volume-disk-usage.mjs --files 10000 --directories 100
node --expose-gc --import tsx benchmarks/endpoint-node-index.mjs --pods 200000 --nodes 1000 --iterations 1000
node --expose-gc --import tsx benchmarks/network-policy-plan.mjs --local 200 --remote 10000 --rules 2
node --expose-gc --import tsx benchmarks/network-policy-plan.mjs --local 100 --remote 5000 --namespaces 5 --ports numeric
node --expose-gc --import tsx benchmarks/network-policy-plan.mjs --local 100 --remote 5000 --direction egress --family 6
node --expose-gc --import tsx benchmarks/network-policy-plan.mjs --local 100 --remote 10000 --direction both --port-variants 1 --share --render nft
node --expose-gc --import tsx benchmarks/network-policy-runtime.mjs --scenario list --pods 12000 --payload 32
node --expose-gc --import tsx benchmarks/network-policy-runtime.mjs --scenario burst --pods 2500 --local 50 --changes 100
node --expose-gc --import tsx benchmarks/network-policy-runtime.mjs --scenario relist --pods 12000 --payload 32 --hours 1
```

Use `--iterations` to change the sample count. Each run prints JSON with elapsed time, CPU time, median and 95th-percentile latency, retained heap change, and peak process RSS. Peak RSS includes fixture construction. List measurements retain the final result. Watch measurements retain the open watch after its initial snapshot. Scheduler measurements include a separate startup and binding duration.

The page scenario reads a historical snapshot after updating objects in that snapshot. The scheduler scenario binds pending Pods against an existing set of assigned Pods. The backlog scenario starts with all pending Pods present and reports the first binding time alongside binding intervals. Use the same Node.js version and workload settings when comparing revisions.

The node scenarios exercise Pod lists, initial watch snapshots, and updates across node-scoped subscriptions. A page size of zero reads each node's full list. Each churn iteration updates every Pod once.

The scheduler snapshot churn benchmark delays watch delivery and measures snapshot
and resource accounting after each batch. Use `--build /path/to/project` to
compare compiled revisions and `--payload` to vary container environment size.
The cached-store option simulates backing read latency and reports backing reads.

The scheduler workload benchmark schedules a backlog of Pods that use one feature
each. Select it with `--case plain|spread|affinity|unschedulable|preemption|local-volumes|devices`,
or leave the option out to run them all.

The watch fan-out benchmark measures the time until every HTTP client has every
change. Use `--dist /path/to/project/dist` to compare compiled revisions.

The cached node list scenario measures projected lists and includes the retained node index in its heap change.

The cached list scenarios warm the collection cache before measuring full or projected reads.

The history scenario retains Pod versions across status updates and reports the heap change after the final update.

The API list benchmark measures concurrent HTTP responses while consuming each response as a stream. Its peak memory samples cover the request phase after fixture creation. Use `--resource configmaps|pods` and `--representation full|metadata|table|protobuf|metadata-protobuf` to compare resources and response formats.

JSON HEAD lists measure snapshot selection. Protobuf HEAD lists also calculate
the exact encoded response length.

The OpenAPI benchmark measures registry initialization, first requests, and repeated requests. Use `--scenario registry|schema|v3-schema|v3-cycle|crd|validation|discovery|core|cycle` and `--iterations` to select the workload. The v3 schema, cycle and CRD scenarios support `--version 1.36|1.37`. The v3 schema scenario accepts `--resource pods|deployments`. The validation scenario uses `--objects` Pods per iteration. Pass `--build /path/to/project` to measure compiled output. Peak RSS includes module loading.

The aggregation benchmark merges versioned OpenAPI documents. Add `--conflict`
to measure component renaming. Peak RSS includes document construction.

The normalization benchmark measures ConfigMap writes with configurable managed
fields. Add `--skip-schema` to measure normalization without schema validation.

The JSON timestamp benchmark measures cold initialization and per-item processing.
Use `--kind Pod|ConfigMap|Event` and `--build /path/to/project` to select the workload
and compiled output. The `--codec` option selects the Protobuf module for comparisons
with builds that use the earlier timestamp implementation.

The Service endpoint benchmark measures initial reconciliation, a Pod selector
change, and a batch of Pod status changes. `--payload` controls the number of
environment variables per container. Retained heap is measured after initial
reconciliation. Peak RSS includes fixture construction. Use `--build` to compare
compiled revisions in separate processes.

The node Pod check benchmark measures probe, restart and active deadline scans.
Use `--scenario probes|deadlines|both`, `--probe-every`, `--due-every`,
`--restart-every` and `--deadline-every` to select the workload. A zero value
disables the corresponding fixture. Use `--build /path/to/project` for compiled
revisions. The benchmark checks the number of selected Pods on each pass.

The node stats benchmark measures runtime summary construction. CPU mode uses
the resource metrics sample shared by CPU and memory requests. Full mode
includes filesystem and network statistics. Use `--build /path/to/project` to
compare compiled revisions and `--containers` to vary the status lookup size.
Use `--rpc-latency-ms` to simulate runtime request latency.
The cache benchmark measures retained heap before and after an idle period.
The image status benchmark supports `--layout random|ascending|descending|ties`
and `--build` for compiled revisions.
The storage check benchmark counts runtime status requests. Use
`--status-latency-ms` to simulate their latency and `--build` to compare revisions.
The disk usage benchmark creates and removes a temporary directory of files.
Use `--compare-build` to compare two revisions on the same fixture and `--runs`
to control the number of paired runs. Set `TMPDIR` to choose the filesystem.

The endpoint comparison benchmark uses independently copied Pod specifications.
Use `--mode full|inputs`, `--containers`, `--ports`, `--env` and
`--relevant-every` to vary the input. A value of zero for `--relevant-every`
measures status-only changes. The full mode projects every Pod for comparison.
Use `--build /path/to/project` to measure compiled revisions.

For a live etcd stream, run the endpoint watch benchmark against an isolated
instance. It uses a unique prefix and removes its Pod on exit. The reported
CPU includes the writer and reader in the benchmark process.

```sh
node --expose-gc --import tsx benchmarks/etcd-endpoint-watch.mjs --endpoint http://127.0.0.1:2379 --mode endpoint --updates 300 --statuses 50
node --expose-gc --import tsx benchmarks/etcd-endpoint-watch.mjs --endpoint http://127.0.0.1:2379 --mode full --updates 300 --statuses 50
```

The horizontal autoscaling benchmark measures complete reconciliation cycles and
counts Pod lists. Use `--layout app` for a shared label key or `--layout key` for
distinct selector keys. Configure `--autoscalers`, `--pods-per-target`,
`--other-pods`, `--payload` and `--cycles` to vary the workload. Peak RSS includes
fixture construction. For example

```sh
node --expose-gc --import tsx benchmarks/horizontal-autoscaling.mjs --autoscalers 400 --pods-per-target 10 --other-pods 6000 --layout key
```

The Job benchmark measures Pod lists and reads during reconciliation. Use
`--initial running|empty` to measure stable Jobs or initial Pod creation. The
`--jobs`, `--pods-per-job`, `--other-pods`, `--payload` and `--cycles` options
control the workload. Use `--build` to compare compiled revisions.

```sh
node --expose-gc --import tsx benchmarks/job-reconciliation.mjs --jobs 60 --pods-per-job 5 --other-pods 1200 --initial empty
```

The StatefulSet benchmark measures stable reconciliation, including resource
lists and individual reads. Configure `--sets`, `--replicas`, `--other`,
`--payload` and `--cycles` to vary the workload. Use `--build` to compare
compiled revisions.

```sh
node --expose-gc --import tsx benchmarks/stateful-reconciliation.mjs --sets 60 --replicas 3 --other 500
```

The disruption budget benchmark counts controller-scale reads. Use `--layout
separate|shared` to vary owner sharing and `--read-delay-ms` to simulate storage
latency. Use `--build` to compare compiled revisions.

```sh
node --expose-gc --import tsx benchmarks/disruption-budgets.mjs --budgets 20 --pods 15 --read-delay-ms 1
```

CronJob and DaemonSet benchmarks measure complete stable reconciliation passes.
Use `--schedules` to vary CronJob schedule diversity and `--payload` to vary
DaemonSet Pod template size. Both accept `--build` for compiled revisions.

```sh
node --expose-gc --import tsx benchmarks/cron-job-reconciliation.mjs --cronjobs 500 --jobs 8
node --expose-gc --import tsx benchmarks/daemon-set-reconciliation.mjs --sets 40 --nodes 80 --payload 8
```

The Deployment benchmark measures stable revisions and counts reads and writes.
Use `--revisions` and `--payload` to vary revision history and template size.
The ReplicaSet benchmark scales down one Pod per set. Use `--siblings` to group
sets under shared Deployments and `--other` to add unrelated Pods.

```sh
node --expose-gc --import tsx benchmarks/deployment-reconciliation.mjs --deployments 150 --replicas 3 --revisions 6 --payload 200
node --expose-gc --import tsx benchmarks/replica-scale-down.mjs --sets 1000 --pods 3 --other 10000
```

The PersistentVolume benchmark measures stable bindings and counts individual
reads and lists. The ResourceQuota benchmark measures namespace usage accounting
or active usage watches. Use `--profile compute` for request and limit accounting
and `--payload` to add environment entries per Pod. Both benchmarks accept
`--build` to compare compiled revisions.

```sh
node --expose-gc --import tsx benchmarks/persistent-volume-reconciliation.mjs --pairs 5000 --other 1000
node --expose-gc --import tsx benchmarks/resource-quotas.mjs --namespaces 50 --pods 10 --other 500
node --expose-gc --import tsx benchmarks/resource-quotas.mjs --profile compute --payload 200 --namespaces 10 --pods 30 --other 0
node --expose-gc --import tsx benchmarks/resource-quotas.mjs --scenario watch --namespaces 1 --pods 1 --other 0
```

The Node routing benchmark measures a zone change and the addition of an
unrelated Node. It reports endpoint reads, CPU time, and the retained heap
change after the first zone update. Each Service has two Pods distributed
across the Nodes. Use `--build /path/to/project` for compiled revisions.
The Node index benchmark compares scans with the lookup and reports the heap
retained by the index. Its iteration count controls repeated lookups.

The NetworkPolicy plan benchmark measures complete rule generation and prints
the SHA-256 hash of the generated chains. Use `--direction ingress|egress|both`,
`--ports named|numeric|none`, `--family 4|6` and `--namespaces` to vary the plan.
Use `--share` to measure identical-chain sharing and `--render nft` to include
nftables rendering and its output size. `--port-variants` controls how many
named-port configurations the fixture uses.
The runtime benchmark measures paged Pod snapshots or a burst of watch changes.
List payloads include container environment variables. The burst runs the full
planner and checks that the final change reaches the backend. Use
`--projection full|policy` to select the backend's Pod projection and
`--build /path/to/project` to measure compiled revisions. Each comparison runs
in a fresh process. Retained heap is measured after garbage collection.
The relist scenario advances the watch safety timers by virtual hours and
reports the number of Pod relists and their processing cost.

For an isolated etcd instance, measure node-scoped Pod lists and watches with the following command. The benchmark uses a unique storage prefix and removes its objects on exit.

```sh
node --expose-gc --import tsx benchmarks/etcd-pods.mjs --endpoint http://127.0.0.1:2379 --watchers 50 --events-per-watch 10
node --expose-gc --import tsx benchmarks/etcd-pods.mjs --endpoint http://127.0.0.1:2379 --scenario snapshot --watchers 50 --events-per-watch 100
node --expose-gc --import tsx benchmarks/etcd-pods.mjs --endpoint http://127.0.0.1:2379 --scenario snapshot --watchers 30 --events-per-watch 200 --shared-node
node --expose-gc --import tsx benchmarks/etcd-pods.mjs --endpoint http://127.0.0.1:2379 --scenario list --watchers 50 --events-per-watch 100
node --expose-gc --import tsx benchmarks/etcd-pods.mjs --endpoint http://127.0.0.1:2379 --scenario page --watchers 50 --events-per-watch 100 --page-size 50
node --expose-gc --import tsx benchmarks/etcd-pods.mjs --endpoint http://127.0.0.1:2379 --scenario continuation --watchers 50 --events-per-watch 100 --page-size 50
node --expose-gc --import tsx benchmarks/etcd-pods.mjs --endpoint http://127.0.0.1:2379 --scenario continuation --watchers 50 --events-per-watch 100 --page-size 50 --cache
```

The snapshot, list, page and continuation scenarios create the Pods before measuring concurrent requests. The continuation scenario also prepares the first page before measuring.

Use `--shared-node` with snapshot or live to measure multiple subscribers on one node.

The `--cache` option warms the Pod cache and node index before measuring page or continuation requests. Peak RSS includes this warmup.

Measure garbage collection of dangling owners or a sweep of healthy dependents.
The benchmark verifies the deletion count and reports storage reads and queued entries.

```sh
node --expose-gc --import tsx benchmarks/garbage-collection.mjs --scenario dangling --children 1000 --owner-fields 2000
node --expose-gc --import tsx benchmarks/garbage-collection.mjs --scenario sweep --children 50000 --owner-fields 0
```

Use `--build /path/to/project` to compare compiled revisions and `--child-fields`
to vary dependent payload size.

The scheduler volume benchmark covers CSI limits, ReadWriteOncePod claims and
inline conflicts. It reports first-pass CPU and retained heap alongside warm
pass times. Use `--assign-each-cycle` to include Pod index updates and
`--limited` to use the scheduler's normal candidate limit. Use
`--build /path/to/project` to compare compiled revisions.

Measure a full scheduler reconciliation with bound volumes and waiting Pods.
The benchmark checks every binding and reports a signature of the assignments.

```sh
node --expose-gc --import tsx benchmarks/scheduler-volume-reconcile.mjs --scenario csi
node --expose-gc --import tsx benchmarks/scheduler-volume-reconcile.mjs --scenario rwop --nodes 50 --assigned 1000 --waiting 50
```

Use `--build /path/to/project` for compiled revisions. Timing starts after
fixture creation. Peak RSS includes fixture creation.

Measure in-memory Event retention and update costs with a shared expiration timer.

```sh
node --expose-gc --import tsx benchmarks/event-expiration.mjs --count 30000 --ttl 3600 --updates 1
node --expose-gc --import tsx benchmarks/event-expiration.mjs --count 30000 --ttl 1 --expire
```

Use `--ttl 0` for the retention baseline and `--build /path/to/project` to compare revisions.
The expiry run watches and verifies every deletion.

Measure Pod garbage collection snapshots and terminated-Pod selection.

```sh
node --expose-gc --import tsx benchmarks/pod-garbage-collection.mjs --pods 12000 --nodes 100 --env 16
node --expose-gc --import tsx benchmarks/pod-garbage-collection.mjs --pods 50000 --env 0 --finished --threshold 49990
```

Use `--delete-every` for deleting Pods and `--build /path/to/project` to compare
compiled revisions. The heap delta includes changes to the stored objects during deletion.

Measure Node lifecycle Lease reads and retained scan data. Use `--latency` for
simulated storage latency in milliseconds and `--images` for Node image entries.
Measure taint scans or add `--evict` to exercise current-object validation. Use
`--latency` and `--concurrency` to compare eviction read throughput.

```sh
node --expose-gc --import tsx benchmarks/node-lifecycle.mjs --nodes 2000 --latency 2
node --expose-gc --import tsx benchmarks/node-lifecycle.mjs --nodes 2000 --latency 0 --images 64
node --expose-gc --import tsx benchmarks/taint-eviction.mjs --pods 12000 --nodes 100 --env 16
node --expose-gc --import tsx benchmarks/taint-eviction.mjs --pods 3000 --nodes 1 --env 16 --evict
node --expose-gc --import tsx benchmarks/taint-eviction.mjs --pods 1000 --nodes 1 --evict --latency 2 --concurrency 16
```

Both benchmarks accept `--build /path/to/project` for compiled revisions.
