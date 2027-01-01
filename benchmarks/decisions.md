# Performance design choices

Scores are estimates from 0 to 100, with higher values preferred. Overall scores
weight cold CPU at 25%, warm CPU at 20%, retained memory at 30%, API compatibility
at 20% and maintenance at 5%. Measurements below describe the local runs.

## Comparison with the original revision

Three interleaved runs compared commit `327c178` with the working build on
Node.js 24.16.0. The table shows median process CPU in milliseconds.

| Workload | Original | Working build | CPU reduction |
| --- | ---: | ---: | ---: |
| Full Pod lists | 852 | 274 | 68% |
| Pod metadata lists | 546 | 87 | 84% |
| Scheduler candidates with volume claims | 1,006 | 308 | 69% |
| Pod normalization | 333 | 303 | 9% |
| Managed Pod status updates | 2,768 | 883 | 68% |

The list runs used 1,200 Pods and three clients. Scheduling used 200 nodes,
eight claims and 80 cycles. Normalization used 300 iterations and 64 environment
variables per container. Status updates used 120 requests, 48 Pods and six
clients. Response sizes and workload signatures matched. Process CPU includes
the HTTP clients and server. Host load varied substantially across runs, with
some large outliers.

The benchmark scripts accept `--build /path/to/project` to compare compiled
revisions. Build each revision with its dependencies installed before running
the scenarios in [the benchmark guide](README.md).

## OpenAPI schemas

The selected index loads each group’s offsets and referenced schemas on demand.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Packed group indexes | 96 | 95 | 96 | 100 | 88 | 96.2 |
| Separate group index files | 98 | 95 | 96 | 100 | 70 | 95.8 |
| Core index and full group documents | 78 | 84 | 73 | 100 | 93 | 82.9 |
| Full documents with a bounded cache | 60 | 74 | 54 | 100 | 98 | 70.9 |

Across 104 resources on v1.37, the first schema cycle used 13.5 ms CPU and
retained 1,280 KiB. The earlier build used 77.3 ms and retained 4,004 KiB.
The next two cycles used 2.2 ms and 108.5 ms CPU respectively.

## JSON timestamps

The selected catalog uses numeric references for reachable timestamp plans.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Compact generated plans | 98 | 97 | 98 | 100 | 87 | 97.7 |
| Reachable plans with names | 97 | 96 | 96 | 100 | 93 | 96.9 |
| All plans with names | 96 | 95 | 93 | 100 | 94 | 95.6 |
| Runtime Protobuf reflection | 55 | 90 | 50 | 100 | 98 | 71.7 |

For 100,000 Pods, the generated implementation reduced median first-use time
from 85.9 ms to 0.7 ms and retained about 0.09 MiB versus 6 MiB after first use.

## JSON HEAD lists

The selected path reads and selects the snapshot, then releases the items.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Read and select only | 98 | 98 | 95 | 99 | 90 | 96.9 |
| Return after opening the snapshot | 100 | 100 | 100 | 65 | 85 | 92.3 |
| Read and render only | 82 | 83 | 83 | 99 | 94 | 86.5 |
| Read and serialize the response | 50 | 55 | 55 | 100 | 100 | 65.0 |

For three concurrent lists of 12,000 ConfigMaps, full JSON HEAD CPU fell from
852 ms to 150 ms. Peak RSS fell from 317 MiB to 263 MiB. Table HEAD CPU fell
from 521 ms to 150 ms.

## Protobuf HEAD lists

The selected path calculates the exact encoded length using the Protobuf writer.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Calculate encoded length | 88 | 90 | 92 | 100 | 90 | 92.1 |
| Encode item buffers | 70 | 75 | 72 | 100 | 100 | 79.1 |
| Omit Content-Length | 100 | 100 | 100 | 55 | 93 | 90.7 |

The same HTTP workload reduced peak RSS from 372 MiB to 317 MiB.

## Storage lists

The selected path combines paged snapshots with node indexes.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Paged snapshots and node indexes | 97 | 96 | 95 | 99 | 82 | 95.9 |
| Paged snapshots | 85 | 75 | 88 | 100 | 95 | 87.4 |
| Full list materialization | 60 | 70 | 50 | 100 | 98 | 68.9 |

## Scheduler planning

The selected path shares read-only object versions between planning branches.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared snapshots and cached accounting | 94 | 97 | 95 | 99 | 85 | 95.5 |
| Recompute each branch | 75 | 65 | 80 | 100 | 90 | 80.3 |
| Copy each branch | 70 | 70 | 65 | 100 | 95 | 75.8 |

## Horizontal autoscaling

The controller shares a namespace Pod snapshot for one cycle. Bounded label
indexes narrow Pod candidates, and the selector index checks overlap against
the complete selector. Scores reflect the expected tradeoffs.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared snapshots and batched label indexes | 98 | 98 | 90 | 97 | 80 | 94.5 |
| Shared snapshots and lazy indexes | 90 | 90 | 90 | 97 | 82 | 91.0 |
| Shared snapshots with scans | 85 | 78 | 88 | 97 | 94 | 87.4 |
| Persistent Pod watch cache | 95 | 100 | 65 | 90 | 65 | 84.5 |
| Per-autoscaler lists and scans | 45 | 45 | 40 | 100 | 98 | 57.2 |

For 60 autoscalers and 2,000 Pods, median cycle CPU fell from 623 ms to
35 ms. Pod lists fell from 60 to one per cycle, and peak RSS fell from 139 MiB
to 97 MiB. With 400 distinct selector keys and 10,000 Pods, batched indexing
used 108–138 ms of warm cycle CPU in the local run.

## Job reconciliation

The controller groups owned Pods by UID, narrows orphan candidates by label,
and includes its own Pod creations in the pass. Active deletions refresh the
namespace snapshot before status is calculated.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Indexed snapshots and local writes | 97 | 98 | 95 | 97 | 82 | 95.9 |
| Shared snapshots with scans | 82 | 84 | 90 | 97 | 94 | 88.4 |
| UID index and per-Job lists | 75 | 75 | 65 | 100 | 90 | 77.8 |
| Persistent Pod watch cache | 98 | 99 | 70 | 95 | 65 | 87.6 |
| Per-Job lists and scans | 45 | 45 | 45 | 100 | 98 | 58.7 |

For 60 stable Jobs and 1,500 Pods, median cycle CPU fell from 1,021 ms to
21 ms. Pod lists fell from 61 to one per cycle, and peak RSS fell from
144 MiB to 92 MiB. Initial creation used 44 ms CPU versus 275 ms and one
Pod list versus 61 in the local run.

## StatefulSet reconciliation

The controller groups stable Pod and claim names and revision owners for each
pass. Resource writes trigger a fresh namespace snapshot before status is
calculated. Stable claims use the ownership references in the snapshot.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Indexed snapshots with write refresh | 96 | 98 | 94 | 98 | 78 | 95.3 |
| Shared snapshots with scans | 82 | 85 | 90 | 98 | 93 | 88.8 |
| Index with per-set refresh | 70 | 72 | 65 | 100 | 88 | 75.8 |
| Persistent resource watch cache | 96 | 99 | 65 | 94 | 65 | 85.4 |
| Per-set lists and reads | 45 | 45 | 40 | 100 | 98 | 57.2 |

For 60 stable StatefulSets and 680 Pods, median cycle CPU fell from 886 ms
to 29 ms. Pod and claim lists fell from 61 to one each, revision lists fell
from 121 to one, and peak RSS fell from 143 MiB to 104 MiB. For 30 sets with
10 replicas each, stable claim reads fell from 900 to zero per cycle.

## Disruption budget scale lookups

The controller shares scale results by namespace and owner identity for one pass.
Each budget counts a controller once, including the Deployment behind a ReplicaSet.
The next pass reads the current scales again.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Per-pass scale lookups | 96 | 98 | 94 | 97 | 82 | 95.3 |
| Per-budget scale lookups | 92 | 94 | 95 | 99 | 92 | 94.7 |
| List all controller types | 75 | 76 | 70 | 100 | 93 | 79.6 |
| Persistent controller cache | 95 | 99 | 70 | 92 | 64 | 86.2 |
| Per-Pod scale lookups | 45 | 45 | 45 | 100 | 98 | 58.6 |

For 20 budgets and 300 Pods with a simulated 1 ms read delay, median cycle
time fell from 670 ms to 80 ms. Controller reads fell from 600 to 60.
For 60 budgets and 1,800 selected Pods, median CPU fell from 40 ms to 34 ms.

## CronJob reconciliation

The controller indexes CronJob-owned Jobs and shares parsed schedules and
validated time zones within a pass. The parsing cache holds up to 128 entries.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Owner index and bounded parsing | 97 | 98 | 95 | 99 | 82 | 96.2 |
| Owner index only | 90 | 93 | 96 | 99 | 90 | 94.2 |
| Bounded parsing with Job scans | 80 | 84 | 98 | 100 | 93 | 90.8 |
| Persistent resource cache | 96 | 99 | 70 | 94 | 65 | 86.8 |
| Job scans and parsing per CronJob | 45 | 45 | 45 | 100 | 98 | 58.6 |

For 500 CronJobs and 4,500 Jobs, median cycle CPU fell from 220 ms to 20 ms.
Peak RSS fell from 192 MiB to 117 MiB. With 500 distinct schedules and one
Job per CronJob, median CPU fell from 202 ms to 18 ms.

## DaemonSet reconciliation

The controller indexes owned and orphan dependents, prepares each Pod template
once per set, and shares node placement results between rollout and status.
Ownership changes update the pass index in list order.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Ownership indexes and shared placements | 98 | 99 | 97 | 99 | 84 | 97.4 |
| Shared placements with scans | 96 | 92 | 98 | 100 | 92 | 96.4 |
| Persistent placement cache | 95 | 99 | 65 | 94 | 65 | 85.1 |
| Ownership indexes with per-node cloning | 75 | 75 | 70 | 100 | 90 | 79.3 |
| Per-node template cloning and scans | 45 | 45 | 40 | 100 | 98 | 57.1 |

For 40 DaemonSets and 80 Nodes, median cycle CPU fell from 461 ms to 38 ms.
Peak RSS fell from 225 MiB to 160 MiB.

## ReplicaSet scale-down

Scale-down groups sibling controllers by owner and uses a bounded Pod label index
to find related Pods. The pass updates the index as Pods are adopted or removed.
Selectors with expressions still receive a complete match check.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Sibling groups and bounded label index | 98 | 99 | 95 | 100 | 82 | 96.9 |
| Sibling groups with Pod scans | 91 | 93 | 99 | 100 | 92 | 95.7 |
| Label index with controller scans | 94 | 95 | 95 | 100 | 90 | 95.5 |
| Persistent label cache | 96 | 99 | 65 | 94 | 65 | 85.4 |
| Controller and Pod scans | 45 | 45 | 40 | 100 | 98 | 57.1 |

For 1,000 ReplicaSets scaling down one Pod each, with 10,000 unrelated Pods,
cycle CPU fell from 2,752 ms to 340 ms. Peak RSS remained near 171 MiB.

## Deployment reconciliation

Template comparisons share the Deployment's normalized template for the pass.
They copy the metadata and labels used to remove the revision hash. ReplicaSet
and Deployment objects are copied when their state changes.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Read-only comparisons and copies on change | 98 | 98 | 97 | 100 | 85 | 97.5 |
| Read-only comparisons per candidate | 94 | 94 | 96 | 100 | 91 | 95.7 |
| Copies on change with deep comparisons | 91 | 92 | 85 | 100 | 93 | 91.3 |
| Persistent template cache | 95 | 99 | 70 | 95 | 65 | 86.8 |
| Deep copies for each comparison | 45 | 45 | 40 | 100 | 98 | 57.1 |

For 150 Deployments with six revisions and 200 environment entries per template,
median cycle CPU fell from 368 ms to 188 ms. Peak RSS fell from 285 MiB to
263 MiB. Stable cycles performed zero writes in both runs.

## PersistentVolume reconciliation

The controller indexes volume names and claim reservations within a pass.
Bound pairs use the same binding checks as writes, and changes trigger fresh
snapshots before reclamation.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Pass indexes and shared binding checks | 98 | 98 | 96 | 98 | 80 | 96.5 |
| Volume name index only | 92 | 92 | 97 | 100 | 93 | 95.2 |
| Shared snapshots with volume scans | 82 | 84 | 90 | 100 | 92 | 88.9 |
| Persistent volume cache | 95 | 99 | 65 | 94 | 65 | 85.1 |
| Per-pair reads and volume scans | 45 | 45 | 40 | 100 | 98 | 57.1 |

For 5,000 bound pairs and 1,000 available volumes, median cycle CPU fell
from 2,869 ms to 132 ms. Individual reads fell from 10,000 to zero, lists
from two to one per resource, and peak RSS from 197 MiB to 152 MiB.

## ResourceQuota reconciliation

Namespace snapshots include the resource types tracked by their quotas.
Usage watches follow the union of active quotas and refresh when quota specs
or the resource registry change. Opening a usage watch requests a fresh pass.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Tracked snapshots and watches | 98 | 98 | 98 | 97 | 78 | 96.8 |
| Tracked snapshots with all watches | 93 | 92 | 90 | 100 | 90 | 93.2 |
| Tracked watches with full snapshots | 90 | 92 | 85 | 98 | 82 | 90.1 |
| Persistent usage cache | 95 | 99 | 65 | 94 | 65 | 85.1 |
| Full snapshots and all watches | 45 | 45 | 40 | 100 | 98 | 57.1 |

For 50 namespaces with ten Pods and 500 unrelated ConfigMaps each, median
cycle CPU fell from 220 ms to 129 ms. Lists fell from 1,951 to 51 and listed
objects from 25,600 to 550. A single Pod quota opened four watches instead
of 39.

## Pod quota resource vectors

Each Pod evaluation calculates requested and limited resources on demand and
shares the vectors across quota limits. Resource calculations copy the fields
they replace and read the remaining Pod data directly.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared vectors and shallow copies | 98 | 99 | 98 | 100 | 85 | 98.0 |
| Shallow copies per limit | 90 | 92 | 98 | 100 | 92 | 94.9 |
| Shared vectors and deep copies | 96 | 97 | 75 | 100 | 90 | 90.4 |
| Persistent vector cache | 97 | 99 | 65 | 95 | 65 | 85.8 |
| Deep copies per limit | 45 | 45 | 40 | 100 | 98 | 57.1 |

For 300 Pods with 200 environment entries each, two runs measured median cycle
CPU of 1,482–1,643 ms with shared vectors and deep copies, and 208–237 ms with
shallow copies. Peak RSS fell from 171–173 MiB to 148 MiB.

## Service endpoint Pod matching

The selected approach builds bounded label indexes on demand and checks the
complete selector against the smallest candidate set.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded label indexes | 98 | 98 | 97 | 100 | 84 | 97.4 |
| Index every Pod label | 96 | 99 | 72 | 100 | 87 | 89.8 |
| Scan labels directly | 72 | 78 | 100 | 100 | 98 | 88.5 |
| Convert labels during each scan | 40 | 40 | 100 | 100 | 100 | 73.0 |

For 200 Services and 2,000 Pods with 32 environment variables per container,
three interleaved runs gave median startup CPU of 2,174 ms before and 675 ms
after. Retained heap fell from 21.31 MiB to 6.95 MiB. A 1,000-Service workload
also exercised the bounded indexes at 10,000 Pods.

## Service endpoint change routing

The selected approach groups Services by selector keys and looks up each Pod’s
matching values. The index follows selector updates and uses a bounded cache.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Grouped selector lookup | 95 | 97 | 98 | 100 | 82 | 96.7 |
| Scan Services for each Pod | 95 | 72 | 100 | 100 | 98 | 93.1 |
| Index every selector pair | 92 | 91 | 84 | 100 | 80 | 90.4 |

For 1,500 Pod changes across 3,000 Services, three interleaved runs gave median
CPU of 6,038 ms before and 2,158 ms after. Retained heap remained approximately
34 MiB in both runs.

## Endpoint Pod snapshots

The selected approach projects routing fields while reading the initial snapshot.
Live watch events retain their full shape.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Project while reading | 94 | 96 | 98 | 100 | 82 | 96.2 |
| Project after snapshot | 89 | 94 | 97 | 100 | 95 | 94.9 |
| Retain full Pods | 94 | 100 | 55 | 100 | 100 | 85.0 |

For 5,000 Pods with larger specifications, streaming projection reduced median
peak RSS from 343 MiB to 283 MiB. Retained heap was about 17 MiB with projection.

## Legacy endpoint deduplication

The selected approach creates a temporary set once an address group reaches
32 entries.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Set above 32 entries | 95 | 99 | 98 | 100 | 90 | 97.5 |
| Set for every group | 92 | 99 | 93 | 100 | 96 | 95.5 |
| Scan each address group | 95 | 35 | 100 | 100 | 100 | 85.8 |

For two Services with 20,000 Pods each, median startup CPU fell from 10,663 ms
to 1,796 ms. Retained heap stayed near 91 MiB.

## Node changes and endpoint routing

The selected approach builds a Pod-by-Node lookup on the first Node
change. It reconciles Services selected by Pods on that Node.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Lazy Node lookup | 95 | 99 | 92 | 100 | 87 | 95.5 |
| Eager Node lookup | 90 | 99 | 92 | 100 | 90 | 94.4 |
| Scan Pods on each Node change | 98 | 70 | 100 | 100 | 95 | 93.3 |
| Reconcile every Service | 85 | 45 | 100 | 100 | 98 | 85.2 |

For 1,000 Services, 2,000 Pods and 100 Nodes, a zone update reduced endpoint
reads from 2,040 to 80. Adding an unrelated Node reduced reads from 2,000 to
zero. The first zone update retained approximately 0.3 MiB of additional heap.
In a synthetic 200,000-Pod lookup, the index retained 5 MiB. Across 1,000
repeated lookups, median CPU was 15.2 s for scans and 129 ms for the index.

## NetworkPolicy planning

The selected approach resolves peers once per plan, groups policies and Pods by
namespace on demand, and shares rule output for equal named-port results. The
plan limits retained rules, peer matches and named-port variants.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded plan-local reuse | 95 | 98 | 95 | 100 | 84 | 96.0 |
| Persistent result cache | 97 | 99 | 75 | 91 | 65 | 88.0 |
| Unbounded plan-local reuse | 97 | 99 | 60 | 100 | 88 | 86.5 |
| Resolve for every target | 75 | 40 | 100 | 100 | 98 | 81.7 |

For 200 local Pods, 10,000 remote Pods and two named ingress rules, median CPU
fell from 2,259 ms to 62 ms and retained plan heap from 5.81 MiB to 1.12 MiB.
The generated chain hashes matched across the builds. For 100 local Pods and
5,000 remote Pods, named egress CPU fell from 639 ms to 36 ms.

## NetworkPolicy watch reconciliation

The selected approach combines pending changes while a reconciliation is active.
Pod protection waits for a reconciliation that includes the latest overlays.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Coalesce pending changes | 94 | 98 | 96 | 100 | 87 | 96.3 |
| Timed debounce | 90 | 96 | 95 | 85 | 82 | 91.3 |
| Reconcile each event | 95 | 40 | 98 | 100 | 98 | 86.1 |

For 100 changes across 2,550 Pods, backend calls fell from 100 to 2. Three
interleaved runs gave median CPU of 405 ms before and 41 ms after.

## NetworkPolicy Pod snapshots

The selected approach projects policy fields as each page is read. Built-in
backends opt in to the projection. Custom backends retain full Pods by default.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Project each page | 94 | 96 | 99 | 100 | 85 | 96.7 |
| Project after listing | 93 | 94 | 96 | 100 | 94 | 95.6 |
| Retain full Pods | 95 | 99 | 55 | 100 | 100 | 85.0 |

For 12,000 Pods with 32 environment variables per container, median retained
heap fell from 131.3 MiB to 13.4 MiB. Peak RSS varied across runs because the
fixture and module loading contribute to the process high-water mark.

## NetworkPolicy watch safety relists

The API client resumes healthy watches from a completed resource version and
replays the latest revision when needed. Safety relists run at a randomized
interval of 45 to 60 minutes. Expired versions and partial events trigger an
earlier relist.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Resume with a safety relist | 95 | 98 | 95 | 99 | 86 | 96.0 |
| Five-minute safety relist | 95 | 45 | 90 | 100 | 98 | 84.7 |
| Continuous resume | 95 | 100 | 95 | 75 | 92 | 91.9 |

In one virtual hour with 12,000 Pods, the benchmark performed 12 Pod relists
before and one after. Median CPU across three runs fell from 3,047 ms to 225 ms.
The safety interval bounds the time between full state refreshes.

## NetworkPolicy kernel chains

Built-in backends share chains with identical ordered rules and direction.
The smallest chain name provides a stable representative. A signature match
is followed by an exact rule comparison.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Share equal rules per plan | 94 | 98 | 99 | 98 | 80 | 96.4 |
| Group by policy and port signature | 97 | 98 | 98 | 98 | 65 | 96.1 |
| Persistent chain identities | 90 | 99 | 98 | 94 | 65 | 93.8 |
| Share arrays in memory | 96 | 78 | 75 | 100 | 90 | 86.6 |
| Keep per-Pod chains | 97 | 70 | 65 | 100 | 98 | 82.7 |

For 100 local Pods and 10,000 remote Pods, sharing reduced the rendered
nftables script from 8.75 MB to 127 KB. Three runs gave median CPU of 233 ms
before and 84 ms after, with retained heap of 9.32 MiB and 0.48 MiB.
With 100 distinct named-port configurations, five planning runs gave median CPU
of 108 ms with per-Pod chains and 110 ms with sharing.

## Garbage collection owner reads

The collector requests ownership metadata for fresh owner checks and keeps full
objects for updates and deletions.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Project fresh owner reads | 98 | 99 | 97 | 100 | 85 | 97.7 |
| Reuse full reads | 90 | 93 | 90 | 100 | 92 | 92.7 |
| Cache owner metadata | 96 | 99 | 65 | 90 | 65 | 84.6 |
| Read full objects | 45 | 45 | 40 | 100 | 98 | 57.2 |

For 1,000 dangling dependents and an owner with 2,000 data fields, three
interleaved runs reduced median CPU from 311 ms to 30 ms and reads from 3,000
to 2,000. Peak RSS was approximately 89 MiB in both builds. Etcd decodes the
stored value before projection, so the measured cloning savings apply to the
in-memory store.

## Garbage collection sweeps

Periodic sweeps use the ownership graph to queue dependents that need work.
Owner changes continue to enqueue affected dependents through the watch.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Filter using the ownership graph | 98 | 99 | 98 | 100 | 90 | 98.2 |
| Queue all dependents | 75 | 70 | 65 | 100 | 98 | 77.2 |
| Maintain a separate work index | 95 | 99 | 85 | 98 | 72 | 92.3 |

For 50,000 healthy dependents, three interleaved runs reduced median sweep CPU
from 297 ms to 59 ms and queued entries from 50,000 to zero. Both builds kept
the same ownership graph.

## Event expiration

The in-memory store shares a timer across Events and tracks deadlines in an
indexed heap. Expiration deletes are processed in batches of 256.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Indexed deadline heap | 92 | 90 | 96 | 100 | 75 | 93.6 |
| Time buckets | 95 | 93 | 92 | 90 | 78 | 91.9 |
| Individual timers | 94 | 85 | 55 | 100 | 98 | 81.9 |
| Periodic full scan | 90 | 50 | 88 | 80 | 95 | 79.7 |

For 30,000 Events, three interleaved runs reduced retained heap from 32.05 MiB
to 25.41 MiB. With expiration disabled, the same fixture retained 16.67 MiB.
One update per Event reduced median update CPU from 415 ms to 381 ms.
With a live watch and a one-second TTL, median expiration CPU was 315 ms before
and 318 ms after. Median elapsed time from the end of creation was 968 ms and
1,012 ms respectively.

## Pod garbage collection snapshots

Pod and Node lists contain the fields used for selection. Deletions fetch the
current full Pod and check its identity and resource version.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Project selection fields | 96 | 97 | 99 | 100 | 88 | 97.5 |
| Stream full pages | 94 | 90 | 96 | 100 | 75 | 94.1 |
| Maintain a watch index | 95 | 99 | 85 | 95 | 65 | 91.3 |
| List full objects | 95 | 75 | 55 | 100 | 98 | 80.2 |

For 12,000 Pods with two containers and 16 environment variables per container,
median retained snapshot heap fell from 37.21 MiB to 5.57 MiB across three runs.
Etcd still reads and decodes the stored values before projection.

## Terminated Pod selection

Small backlogs use a bounded heap. Larger backlogs sort Pods with their eviction
and creation-time values computed once. Both paths preserve the existing order.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded selection and ranked sort | 96 | 98 | 95 | 100 | 75 | 95.9 |
| Rank and sort every Pod | 93 | 95 | 90 | 100 | 90 | 93.8 |
| Use a heap for every backlog | 90 | 93 | 75 | 100 | 75 | 87.4 |
| Parse timestamps during sorting | 65 | 55 | 98 | 100 | 98 | 81.6 |

For 50,000 terminated Pods and ten deletions, median CPU fell from 2,887 ms to
1,220 ms. With 10,000 deletions, it fell from 1,162 ms to 983 ms. Both comparisons
used three interleaved runs and verified the selected Pods.

## Node lifecycle

The controller reads Leases in a consistent paged snapshot. Before marking a
Node unknown, it reads that Lease again to confirm it is still stale.
Node and Pod scans select the fields used for reconciliation, with full reads
before updates.

| Lease lookup approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Paged snapshots | 95 | 98 | 94 | 99 | 82 | 95.5 |
| Bounded parallel reads | 92 | 93 | 96 | 100 | 93 | 95.1 |
| Persistent watch index | 97 | 99 | 75 | 92 | 65 | 88.2 |
| Serial reads | 95 | 20 | 99 | 100 | 98 | 82.4 |

| Scan approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Project reconciliation fields | 95 | 98 | 98 | 100 | 85 | 97.0 |
| Stream full pages | 94 | 95 | 99 | 100 | 73 | 95.9 |
| List full objects | 95 | 80 | 55 | 100 | 98 | 81.2 |

For 2,000 Nodes with 2 ms of simulated storage latency, median cycle time fell
from 4,339 ms to 37 ms. Lease reads changed from 2,000 individual reads to two
pages. With 64 images per Node, retained heap fell from 15.41 MiB to 1.46 MiB.
Both measurements used three interleaved runs.

## Taint eviction

The controller projects Node and Pod fields for scans. Callbacks that validate
current objects can read them directly. Other callbacks receive full objects
after the controller checks their identities and resource versions.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Project scan fields | 95 | 98 | 99 | 100 | 86 | 97.4 |
| Stream full pages | 94 | 92 | 96 | 100 | 75 | 94.5 |
| Persistent watch index | 95 | 99 | 82 | 95 | 65 | 90.4 |
| List full objects | 95 | 75 | 55 | 100 | 98 | 80.2 |

For 12,000 Pods with 16 environment entries each, retained snapshot heap fell
from 18.15 MiB to 4.01 MiB and median scan CPU fell from 97 ms to 90 ms.
For 3,000 evictions, retained snapshot heap fell from 4.53 MiB to 1.02 MiB.
Median CPU was 66 ms before and 67 ms after. Each comparison used three
interleaved runs.

## Taint eviction concurrency

The server processes up to 16 evictions at once. Custom callbacks default to
one at a time and can set `evictionConcurrency`. In-flight callbacks finish
before the controller retries a pass.

These estimates weight elapsed time at 35%, CPU at 20%, memory at 20%, storage
load at 20% and maintenance at 5%. Higher scores are preferred.

| Concurrency | Elapsed | CPU | Memory | Storage load | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 95 | 95 | 97 | 75 | 100 | 91.7 |
| 4 | 30 | 65 | 99 | 90 | 100 | 66.3 |
| 1 | 5 | 20 | 100 | 100 | 100 | 50.8 |

For 1,000 evictions with 2 ms of simulated read latency, median time fell from
2,219 ms at concurrency 1 to 560 ms at 4 and 149 ms at 16. Each run made
2,000 reads. Peak simultaneous reads were 2, 8 and 32 respectively. The
benchmark measures validation reads and excludes deletion writes.

## Endpoint Pod watch changes

Endpoint watches compare the fields used to build endpoints before queuing a
compact change. Selector changes retain the previous labels for routing.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Compare endpoint inputs and project changes | 95 | 97 | 98 | 100 | 76 | 96.4 |
| Project and compare every change | 88 | 88 | 96 | 100 | 90 | 92.9 |
| Project every change | 92 | 92 | 80 | 100 | 92 | 90.0 |
| Deliver full Pod changes | 90 | 72 | 55 | 100 | 98 | 78.3 |

For 1,001 updates with 50 container statuses and one endpoint change, queued
heap fell from 14.07 MiB to 0.28 MiB. Median total CPU fell from 341 ms to
196 ms. When every update changed an endpoint and the Pods were small, median
total CPU fell from 60 ms to 52 ms, while publish CPU rose from 35 ms to 42 ms
and queued heap rose from 1.06 MiB to 1.47 MiB. Each comparison used three
interleaved runs with an in-memory store and history disabled.

For separately decoded Pod specifications, the port comparison reads the
projected fields directly. Unusual shapes produce a projected change for the
controller to compare. The live etcd watch can reuse the last decoded value for
the same key and revision when the projection owns its output. The cache holds
one value of at most 64 KiB encoded and applies to plaintext storage.

| Decode approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| One bounded decoded value | 94 | 96 | 100 | 88 | 95.2 |
| Decode each previous value | 65 | 100 | 100 | 100 | 89.5 |
| Retain a larger decoded cache | 98 | 72 | 98 | 70 | 86.0 |

These estimates weight CPU at 30%, memory at 30%, compatibility at 25% and
maintenance at 15%. A sequence of three small updates and a deletion needs four
decodes with reuse and seven with independent decoding.

For 101 live updates against isolated etcd, decoded values fell from 202 to
102. Median process CPU was 717 ms before and 691 ms after across three
interleaved runs. The benchmark includes both writer and reader work.

## Node Pod probe and restart checks

The node checks inspect container status only for containers with probes.
Restart checks use the existing retry state and skip the scan when it is empty.
The one-second check cadence remains unchanged.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Read probe status on demand | 96 | 98 | 99 | 100 | 87 | 97.7 |
| Schedule every check in a deadline heap | 94 | 99 | 94 | 95 | 65 | 93.8 |
| Build status lists for every Pod | 95 | 60 | 65 | 100 | 98 | 80.2 |

Across 10,000 Pods with four containers and probes disabled, median CPU for 30 scans
fell from 1,179 ms to 132 ms and peak RSS fell from 170 MiB to 133 MiB.
With one probe per Pod, median CPU fell from 579 ms to 248 ms. Three runs
were interleaved for each revision and workload.

## Node statistics summaries

CPU and memory requests share a reduced sample. Full summaries can serve
resource requests from their cache. Container status lookup uses direct scans
for small Pods and a per-sample index for larger Pods.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Resource samples and bounded status indexes | 96 | 98 | 96 | 100 | 85 | 96.7 |
| Resource samples with status scans | 92 | 86 | 95 | 100 | 94 | 93.4 |
| Full samples and status indexes | 93 | 65 | 70 | 100 | 94 | 82.0 |
| Full samples with status scans | 95 | 60 | 65 | 100 | 98 | 80.2 |
| Persistent precomputed summaries | 94 | 99 | 75 | 98 | 65 | 88.7 |

For 1,000 Pods with eight containers, median CPU across five resource samples
fell from 623 ms to 450 ms and peak RSS fell from 172 MiB to 147 MiB.
Resource samples omitted 8,000 filesystem rows and 1,000 network rows.
Full-summary median CPU fell from 592 ms to 481 ms. Three runs were
interleaved for each revision and workload.

For 500 Pods with eight containers, indexing reduced median CPU across five
resource samples from 433 ms to 115 ms. For one container per Pod, median CPU
was 32 ms with scans and 28 ms with the selected lookup. Peak RSS was about
115 MiB in both cases.

## Node statistics runtime requests

Container and sandbox statistics are requested together. Each response retains
its own error handling. The standard runtime API provides separate requests.

These estimates weight elapsed time at 40%, CPU and memory at 20% each,
compatibility at 15% and maintenance at 5%.

| Approach | Elapsed | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Two concurrent requests | 98 | 99 | 95 | 100 | 95 | 97.8 |
| Sequential requests | 50 | 99 | 99 | 100 | 100 | 79.6 |
| Runtime-specific combined request | 100 | 98 | 95 | 30 | 50 | 85.6 |

With 15 ms of simulated latency per runtime request, 20 samples for 100 Pods
took a median 319 ms with concurrent requests and 622 ms sequentially.
Peak RSS was about 100 MiB in both cases across three interleaved runs.

## Node statistics cache lifetime

An unreferenced timer releases the cached sample after its five-second window.
Replacement samples receive a new timer, and closing the server clears the
cache and prevents older collections from publishing into the next session.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Release at expiry | 96 | 96 | 99 | 100 | 88 | 97.3 |
| Weak references | 95 | 80 | 99 | 90 | 74 | 91.2 |
| Release on the next request | 96 | 96 | 60 | 100 | 99 | 86.2 |

With 10,000 Pods and four containers, idle resource samples released 6.95 MiB
of heap after 5.5 seconds. Full samples released 8.47 MiB. The earlier cache
retained both samples during the same idle period. Each mode used three
interleaved runs.

## Node image reports

The node retains the configured number of largest images in a heap. Names are
processed for selected images and size ties. Reports preserve the existing
name ordering and stable order for equal entries.

| Approach | Cold CPU | Warm CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded heap with lazy names | 98 | 98 | 98 | 100 | 80 | 97.5 |
| Bounded heap with eager names | 94 | 95 | 94 | 100 | 87 | 95.1 |
| Partial selection and sorting | 95 | 94 | 85 | 100 | 82 | 92.2 |
| Persistent sorted inventory | 98 | 99 | 70 | 90 | 65 | 86.6 |
| Full sorting | 93 | 55 | 65 | 100 | 98 | 78.7 |

For 50,000 images and a report limit of 50, median CPU over five random
inventories fell from 504 ms to 43 ms. Peak RSS fell from 193 MiB to 91 MiB.
For ascending sizes, CPU fell from 1,024 ms to 316 ms. For size ties, it fell
from 2,834 ms to 344 ms. Eager names used 283 ms for ties and 1,032 ms for
ascending sizes. Each comparison used three interleaved runs.

## Local storage log paths

Storage checks reuse successful runtime log paths for up to 60 seconds. The
cache holds 4,096 entries and refreshes paths when containers disappear or a
directory becomes unreadable. The node checks filesystem usage on each pass.

These estimates weight elapsed time at 30%, CPU at 15%, memory at 20%,
compatibility at 30% and maintenance at 5%.

| Approach | Elapsed | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded 60-second path cache | 95 | 86 | 93 | 96 | 87 | 93.2 |
| Runtime status on every check | 40 | 92 | 99 | 100 | 100 | 80.6 |
| Derive paths from the container name | 98 | 98 | 99 | 75 | 85 | 90.7 |
| Persistent path cache | 94 | 100 | 70 | 90 | 70 | 87.7 |

For 1,000 Pods with three containers, five warm checks made zero status calls
versus 15,000. With 1 ms of simulated status latency, median elapsed time fell
from 1,158 ms to 77 ms. With immediate responses, median CPU rose from 111 ms
to 130 ms and peak RSS rose from 118 MiB to 122 MiB. Each comparison used three
interleaved runs.

## Volume disk usage

Directory scans fetch up to eight child metadata records at a time. Accounting
visits the records in directory order and shares the inode set across the scan.
This preserves hard-link accounting and the existing filesystem boundary.

These estimates weight elapsed time at 40%, CPU and memory at 20% each,
compatibility at 15% and maintenance at 5%.

| Approach | Elapsed | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Eight metadata reads per directory | 98 | 94 | 95 | 100 | 89 | 95.7 |
| Four metadata reads per directory | 92 | 96 | 97 | 100 | 94 | 94.3 |
| Sixteen metadata reads per directory | 99 | 90 | 88 | 98 | 85 | 94.2 |
| Sequential metadata reads | 40 | 90 | 99 | 100 | 98 | 73.7 |
| Read every child concurrently | 100 | 78 | 55 | 95 | 78 | 84.8 |

For 10,000 files across 100 directories, five paired runs on the same fixture
used a median 1,692 ms for three scans before and 656 ms after. Median CPU fell
from 918 ms to 804 ms. Elapsed times varied with shared filesystem load.

## Scheduler nominations

Each scheduling decision groups nominations by node on first use. The existing
priority and eligibility checks run on the group for the candidate node.

These estimates weight CPU at 50%, memory at 15%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Group per decision | 95 | 98 | 100 | 94 | 96.6 |
| Maintain a snapshot index | 98 | 92 | 96 | 75 | 94.3 |
| Filter nominations once | 87 | 99 | 100 | 97 | 93.1 |
| Reorder the existing checks | 72 | 100 | 100 | 99 | 85.9 |
| Scan for each node | 40 | 100 | 100 | 100 | 70.0 |

With 10,000 Pods, 400 nodes and three bindings, CPU time improved by 13–58%
across three interleaved pairs. Peak RSS remained around 521 MiB. Shared host
load contributed to the spread.

## Cached list copies

Cached full lists and node pages use the stored-object copier. Cached versions
remain private and each read returns an independent copy.

These estimates weight CPU at 50%, memory at 15%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stored-object copier | 98 | 95 | 100 | 95 | 97.8 |
| Shared references | 100 | 100 | 30 | 80 | 80.5 |
| Native structured copies | 55 | 95 | 100 | 100 | 76.8 |
| Cached JSON encoding | 85 | 60 | 65 | 70 | 74.8 |

For 4,000 Pods and five full-list reads, median CPU time fell from 1,949 ms to
449 ms across three interleaved pairs. Median peak RSS fell from 394 MiB to
309 MiB. The stored-object copier also preserves shared values and special types.

## Scalar projections

Projected fields are collected in one pass. Projections containing scalar values
can return their new records directly. Nested values retain the stored-object copy.

These estimates weight CPU at 50%, memory at 15%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Detect scalars while selecting fields | 95 | 95 | 100 | 88 | 95.6 |
| Inspect projected fields afterward | 92 | 92 | 100 | 95 | 94.3 |
| Return shallow projections | 100 | 100 | 50 | 98 | 87.3 |
| Copy every projection | 70 | 100 | 100 | 100 | 85.0 |

For 10,000 Pods across 100 nodes and 20 list cycles, median CPU time fell from
374 ms to 279 ms across three interleaved pairs. Median peak RSS rose from
351 MiB to 368 MiB. Full projected lists had similar median CPU time.

## API metadata lists

The list writer transfers metadata from caller-owned snapshot pages. The
standalone projection still returns independent metadata.

These estimates weight CPU at 50%, memory at 15%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Transfer owned metadata | 96 | 97 | 100 | 95 | 97.1 |
| Project directly from storage | 99 | 99 | 95 | 65 | 94.6 |
| Copy metadata again | 70 | 80 | 100 | 100 | 82.0 |

## Protobuf encoding

The encoder caches JSON field names and inline mappings per schema type.

These estimates use the same weights as API metadata lists.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cache ordered field plans | 96 | 98 | 100 | 92 | 96.9 |
| Look up fields by input key | 95 | 97 | 96 | 78 | 93.9 |
| Generate dedicated encoders | 99 | 95 | 96 | 55 | 93.3 |
| Resolve fields on every object | 70 | 98 | 100 | 100 | 84.7 |

For three concurrent lists of 6,000 ConfigMaps with 2 KiB payloads, five
interleaved runs gave the following medians. The Protobuf metadata result
includes both changes.

| Response | CPU before | CPU after | Peak RSS before | Peak RSS after |
| --- | ---: | ---: | ---: | ---: |
| JSON metadata | 214.8 ms | 153.0 ms | 228.5 MiB | 211.4 MiB |
| Protobuf | 706.2 ms | 594.7 ms | 350.0 MiB | 346.0 MiB |
| Protobuf metadata | 560.9 ms | 353.1 ms | 283.9 MiB | 251.3 MiB |

## Metadata snapshot reads

The API supplies a metadata-only hint for eligible resources with label and
metadata field selectors. The in-memory store copies just the metadata for
those pages. Other stores can return full objects.

These estimates weight CPU at 50%, memory at 15%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read metadata for eligible snapshots | 98 | 98 | 100 | 86 | 97.3 |
| Project before every conversion and selector | 99 | 99 | 65 | 75 | 88.1 |
| Copy full objects for every snapshot | 70 | 70 | 100 | 100 | 80.5 |

For five reads of 3,000 Pods with four containers and 32 environment values
each, median snapshot CPU fell from 459 ms to 101 ms across five paired runs.
Concurrent HTTP runs showed lower median CPU for both metadata formats.
Elapsed time varied substantially with host load.

JSON HEAD lists can use the same hint for eligible resources. Protobuf HEAD
lists compute the encoded length.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reuse the metadata hint | 96 | 96 | 100 | 96 | 97.0 |
| Add an identity-only hint | 99 | 99 | 95 | 70 | 95.1 |
| Copy full objects | 70 | 70 | 100 | 100 | 80.5 |

For three concurrent JSON HEAD requests on 3,000 Pods, median CPU fell from
114.9 ms to 61.9 ms across five interleaved pairs. Peak RSS fell from
247.6 MiB to 239.5 MiB.

With a label selector, median CPU fell from 178.1 ms to 112.6 ms for JSON
metadata lists and from 104.5 ms to 67.8 ms for JSON HEAD lists.

## Snapshot label selection

The in-memory snapshot matches selective labels before copying objects. When
the first 32 objects all match, the API performs the remaining checks.
The API supplies the hint for direct storage representations.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Match labels before copying | 96 | 97 | 100 | 90 | 96.6 |
| Maintain a persistent label index | 99 | 70 | 98 | 68 | 91.3 |
| Match labels after copying | 70 | 70 | 100 | 100 | 80.5 |

For three concurrent lists of 3,000 Pods with a 1% label match, five
interleaved pairs gave median full JSON CPU of 103.0 ms before and 58.6 ms
after. A broad JSON HEAD selector used 274.7 ms before and 216.9 ms after
across 15 pairs. Host load caused a wide spread in those runs.

## Scheduler Pod snapshots

The scheduler reuses immutable Pod versions across reconciliations. A metadata
list defines each snapshot, and changed versions are checked before reuse.
Watch events refresh the cached versions. The cache holds up to 20,000 Pods
and 64 MiB of serialized data. Larger changes use a full list.

The estimates weight CPU at 45%, memory at 20%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Versioned snapshots with bounded retention | 95 | 88 | 99 | 78 | 92.9 |
| Watch cache with revision barriers | 98 | 70 | 90 | 50 | 85.6 |
| Compact projections with full reads for callbacks | 88 | 92 | 75 | 55 | 82.3 |
| Full Pod lists on each reconciliation | 60 | 80 | 100 | 98 | 77.8 |

Five interleaved runs measured each workload on Node 24.16.0. Median scheduler
CPU fell from 845 ms to 452 ms for 1,000 Pods, from 1,168 ms to 620 ms for
5,000 Pods and from 1,737 ms to 838 ms for 10,000 Pods. At 10,000 Pods, median
binding time fell from 190 ms to 47 ms and peak RSS fell from 637 MiB to
419 MiB. The median p95 binding time rose from 204 ms to 287 ms in that
workload. The short runs include the initial cache population.

## Scheduler request accounting

Shared Pod versions also reuse their resource request vectors. Callers receive
independent vectors for each scheduling calculation.

The estimates weight CPU at 45%, memory at 20%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cache vectors and return copies | 92 | 85 | 99 | 95 | 92.7 |
| Cache pending Pods only | 70 | 98 | 100 | 100 | 86.1 |
| Share vectors through read-only callers | 96 | 90 | 98 | 65 | 92.2 |
| Maintain per-node aggregates | 97 | 65 | 95 | 60 | 86.4 |

Five interleaved pairs reduced median scheduler CPU from 648 ms to 557 ms
for 5,000 Pods and from 1,171 ms to 916 ms for 10,000 Pods. Peak RSS stayed
within 0.1 MiB in both workloads. The 5,000-Pod p95 rose from 162 ms to
177 ms, while the 10,000-Pod p95 fell from 478 ms to 367 ms.

## Scheduler startup

When the initial Pod watch contains pending work, its snapshot seeds the
version cache. Idle startup keeps the watch snapshot only for pending keys.

The estimates use the same CPU, memory, compatibility and maintenance weights.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Seed when work is waiting | 94 | 92 | 99 | 88 | 94.3 |
| Seed every initial watch | 96 | 65 | 99 | 88 | 89.8 |
| Read a full list for the first cycle | 75 | 85 | 100 | 100 | 85.8 |

Across five interleaved pairs with 10,000 assigned Pods and 25 waiting Pods,
median CPU fell from 906 ms to 684 ms and peak RSS from 418 MiB to 366 MiB.
With one waiting Pod, median first binding time fell from 757 ms to 704 ms.

## Scheduler host ports

Host port reservations are reused for each immutable Pod version. Empty
reservations share one array.

The estimates use the same CPU, memory, compatibility and maintenance weights.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cache reservations per Pod version | 92 | 84 | 99 | 90 | 92.0 |
| Cache reservations and inline scoring updates | 92 | 83 | 99 | 88 | 91.6 |
| Recompute reservations each cycle | 70 | 98 | 100 | 100 | 86.1 |

Across five interleaved runs with 10,000 assigned Pods, warm CPU for 40 bindings
fell from 1,247 ms to 1,041 ms. Median warm binding time fell from 26.2 ms to
21.7 ms, and peak RSS was 447 MiB before and 464 MiB after. Host load varied
across the 5,000-Pod runs.

## Compiled scheduler runs

Five interleaved pairs used the TypeScript compiler output on Node 24.16.0.
Each run started with 10,000 assigned Pods across 400 nodes.

| Workload | Metric | Before | After |
| --- | --- | ---: | ---: |
| 50 sequential bindings | Median CPU | 11,281 ms | 1,684 ms |
| 50 sequential bindings | Median binding time | 117.5 ms | 18.2 ms |
| 50 sequential bindings | Peak RSS | 713 MiB | 431 MiB |
| 25 waiting Pods | Median CPU | 653 ms | 638 ms |
| 25 waiting Pods | First binding | 240 ms | 260 ms |
| 25 waiting Pods | Peak RSS | 405 MiB | 358 MiB |

The sequential workload exercises repeated snapshots. The backlog workload
measures a single scheduling cycle and reports binding intervals.

## Scheduler node resource totals

The scheduler reuses resource and scoring totals for unchanged Pod versions.
Small changes update the totals, while larger changes rebuild them. Scheduling
branches receive independent copies of the totals.

The estimates weight CPU at 45%, memory at 20%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Update resource and scoring totals | 93 | 95 | 98 | 75 | 92.9 |
| Update resource totals only | 85 | 97 | 99 | 88 | 91.2 |
| Rebuild totals for each cycle | 70 | 100 | 100 | 100 | 86.5 |

Five interleaved compiled pairs with 10,000 assigned Pods and 50 sequential
bindings reduced median CPU from 1,539 ms to 1,309 ms, median binding time from
17.3 ms to 11.7 ms and p95 from 21.6 ms to 15.8 ms. Peak RSS moved from
434 MiB to 442 MiB. For 25 waiting Pods, median CPU fell from 690 ms to 631 ms
and the first binding moved from 294 ms to 263 ms.

Median CPU fell from 512 ms to 463 ms for 1,000 assigned Pods and from
2,541 ms to 2,383 ms for 5,000 assigned Pods.

## Scheduler identity projections

The shared identity projection copies scalar names, namespaces, UIDs and resource
versions directly. Other metadata shapes use the general projection path.

The estimates weight CPU at 45%, memory at 20%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct scalar identity projection | 95 | 98 | 100 | 90 | 96.4 |
| Dedicated identity-list storage API | 97 | 98 | 90 | 65 | 92.3 |
| Ordered snapshot lookup | 76 | 97 | 99 | 75 | 85.9 |
| General projection | 75 | 85 | 100 | 100 | 85.8 |

Five interleaved compiled pairs with 10,000 assigned Pods and 50 sequential
bindings reduced median CPU from 1,541 ms to 1,367 ms and median binding time
from 13.4 ms to 11.8 ms. The p95 moved from 21.8 ms to 17.5 ms. With 1,000 Pods,
median CPU fell from 564 ms to 510 ms and p95 moved from 8.5 ms to 9.2 ms.
Host load varied across the runs.

## Scheduler snapshot bursts

Full lists reuse cached Pod versions when the name, namespace, UID and resource
version agree. Changed versions receive fresh objects and resource totals.

The estimates weight CPU at 45%, memory at 20%, compatibility at 25% and
maintenance at 10%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reuse versions in full lists | 98 | 97 | 100 | 94 | 97.9 |
| Increase individual fetch limit | 98 | 96 | 92 | 75 | 93.8 |
| Keep fresh objects from full lists | 60 | 65 | 100 | 100 | 75.0 |

Three interleaved compiled pairs with 24 undelivered changes per cycle reduced
snapshot and accounting CPU from 2,269 ms to 1,001 ms for 10,000 Pods over ten
cycles. Peak RSS moved from 778 MiB to 392 MiB. With 5,000 Pods, CPU moved from
984 ms to 433 ms. The benchmark checks the resulting resource totals.

## Scheduler cached version reads

Changed Pods are read at the version named in the snapshot. The collection cache
serves a matching version as an independent copy. Other reads use the backing
store.

The estimates weight latency at 35%, backing reads at 30%, memory at 15%,
compatibility at 15% and maintenance at 5%.

| Approach | Latency | Reads | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Read matching cached versions | 99 | 100 | 99 | 100 | 93 | 99.2 |
| Read the full list for changes | 65 | 95 | 65 | 100 | 95 | 80.8 |
| Read each version from storage | 55 | 40 | 100 | 100 | 100 | 66.3 |

Three interleaved compiled pairs used 5,000 Pods, eight changes per cycle and
20 cycles. With 20 ms of simulated backing read latency, elapsed snapshot time
fell from 473 ms to 65 ms and backing reads fell from 160 to zero. At 5 ms of
simulated latency, elapsed time fell from 171 ms to 65 ms.

## Scheduler local-cache bursts

The scheduler reads up to 128 changed Pod versions from the local collection
cache. A missing version or a larger burst uses a full list. Stores with local version
caching disabled retain the 16-read limit.

The estimates weight CPU at 40%, memory at 20%, compatibility at 25% and
maintenance at 15%.

| Approach | CPU | Memory | Compatibility | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bounded local version reads | 98 | 97 | 100 | 88 | 96.8 |
| Increase individual storage reads | 80 | 90 | 95 | 88 | 87.0 |
| Use a full list for bursts | 60 | 70 | 100 | 100 | 78.0 |

Three interleaved compiled pairs with 24 changes per cycle reduced median CPU
from 1,242 ms to 197 ms for 10,000 Pods over ten cycles. Median snapshot time
fell from 85.16 ms to 9.13 ms, and peak RSS moved from 435 MiB to 376 MiB.
For 5,000 Pods, median CPU moved from 641 ms to 102 ms. The collection cache
served both paths entirely from memory. Host load varied across the runs.

## Scheduler unchanged collections

An unchanged local collection reuses the scheduler snapshot. Each caller receives
its own array. Collection changes and watch observations invalidate reuse.

The estimates weight CPU at 30%, memory at 15%, correctness at 40% and
maintenance at 15%.

| Approach | CPU | Memory | Correctness | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local collection version token | 95 | 96 | 100 | 82 | 95.2 |
| Scan identities each cycle | 65 | 98 | 100 | 100 | 89.2 |
| Watch events alone | 95 | 96 | 50 | 85 | 75.7 |
| Storage revision alone | 98 | 98 | 40 | 88 | 73.3 |

Three interleaved compiled pairs with 10,000 unchanged Pods reduced snapshot
and accounting CPU from 842 ms to 203 ms over 100 cycles. Median cycle time
moved from 6.88 ms to 1.15 ms. Peak RSS moved from 386 MiB to 389 MiB. Separate
events may share a storage revision, so the local token changes for each event.

## Scheduler candidate checks

Dynamic allocation skips extended-resource discovery when the set of matching classes
is empty. Volume limits validate claims directly when both CSI limits and
missing-driver checks are absent on the node. Node capacity and zone order are reused within a
scheduling snapshot.

The estimates weight CPU at 55%, compatibility at 25%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Compatibility | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Skip inapplicable checks and reuse node data | 98 | 100 | 96 | 84 | 96.9 |
| Skip checks and reuse zone order | 94 | 100 | 99 | 90 | 95.6 |
| Skip checks and reuse capacity | 92 | 100 | 99 | 90 | 94.5 |
| Skip inapplicable checks | 91 | 100 | 99 | 94 | 94.4 |
| Precompute declared features | 91 | 100 | 98 | 88 | 93.7 |
| Index nominations per snapshot | 90 | 100 | 99 | 85 | 92.9 |
| Scan each candidate | 70 | 100 | 100 | 100 | 83.5 |

A compiled backlog profile identified repeated dynamic-resource and volume
checks. Three interleaved pairs with 10,000 assigned Pods, 400 nodes and 500
waiting Pods reduced median CPU from 2,125 ms to 1,759 ms with the check
shortcuts. Median time to bind the backlog moved from 1,529 ms to 1,247 ms.
Five interleaved runs of the node-data variants showed 1,340 ms median CPU
with both caches, compared with 1,373 ms with the shortcuts alone.

## Scheduler volume claims

Claim lookup and ordering run once per Pod and scheduling pass. Node-specific
volume selection continues to use each candidate node and the current state.

The estimates weight CPU at 45%, correctness at 35%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Prepare claims per scheduling pass | 95 | 100 | 97 | 90 | 96.5 |
| Resolve claims for each node | 75 | 100 | 98 | 100 | 88.6 |
| Cache claims across scheduling passes | 99 | 70 | 80 | 75 | 84.6 |

Five interleaved compiled pairs evaluated 200 candidate passes across 200
nodes. With eight claims, median CPU fell from 676 ms to 526 ms and median
pass time from 2.32 ms to 1.77 ms. With eight empty directories, median CPU
was 340 ms and 343 ms. Candidate results were checked for agreement.

## Scheduler plugin checks

The scheduler resolves enabled plugin names once per extension point in each
candidate pass. The next pass reads the profile again.

The estimates weight CPU at 50%, compatibility at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Compatibility | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Resolve names per pass | 95 | 100 | 96 | 88 | 95.9 |
| Cache names across passes | 98 | 85 | 94 | 75 | 91.4 |
| Scan plugin lists | 70 | 100 | 100 | 100 | 85.0 |

Five interleaved compiled pairs evaluated 1,000 passes across 200 nodes.
Median CPU moved from 1,472 ms to 1,003 ms with empty directories and from
1,728 ms to 1,692 ms with eight claims. Candidate signatures matched. Host
load varied across the runs.

## Scheduler resource and feature checks

The scheduler resolves required node features once per pass and shares request
vectors until a generated claim removes a resource. Resource checks stop at the
first failure when selecting candidates and collect all reasons for reporting.
Scoring runs when the resource score has a weight.

The estimates weight CPU at 45%, correctness at 35%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Prepare features and reuse requests and resource checks | 98 | 100 | 99 | 84 | 97.4 |
| Prepare features and reuse requests | 93 | 100 | 98 | 89 | 95.6 |
| Evaluate each check for each node | 78 | 100 | 95 | 100 | 89.6 |

Five interleaved compiled runs per approach evaluated 500 passes across 200
nodes. Median CPU fell from 488 ms to 436 ms with empty directories and from
969 ms to 900 ms with eight claims. Candidate signatures matched. Host load
varied across the runs.

## Scheduler Pod name lookup

Each scheduling snapshot builds a name index on its first binding. Pod
replacements and appends update the index. A refreshed snapshot rebuilds it.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Index names per snapshot | 97 | 100 | 92 | 88 | 96.5 |
| Index pending Pods only | 96 | 96 | 98 | 77 | 94.3 |
| Keep a persistent name index | 99 | 85 | 85 | 65 | 90.0 |
| Scan names at each binding | 65 | 100 | 100 | 100 | 82.5 |

Five interleaved compiled pairs with 15,000 assigned Pods and 750 waiting Pods
reduced median CPU from 2,696 ms to 2,409 ms and median binding time from
2.00 ms to 1.61 ms. Peak RSS moved from 461 MiB to 464 MiB. At 10,000 assigned
Pods and 500 waiting Pods, four of five pairs favored the index. The median CPU
times were 1,829 ms and 1,944 ms across runs with variable host load.

## Scheduler volume checks

The scheduler identifies which volume filters can reject a Pod once per
candidate pass. Claims and inline volumes still run the relevant node checks.

The estimates weight CPU at 45%, correctness at 35%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Identify relevant checks per Pod | 97 | 100 | 97 | 88 | 97.2 |
| Evaluate each check for each node | 75 | 100 | 100 | 100 | 88.8 |
| Cache checks across passes | 98 | 85 | 90 | 70 | 90.9 |

Five interleaved compiled pairs evaluated 1,000 passes across 200 nodes.
Median CPU moved from 1,017 ms to 812 ms with empty directories and from
2,111 ms to 2,066 ms with eight claims. Candidate signatures matched. Host
load varied across the runs.

## Pod binding copies

Binding copies the Pod once and updates its copied spec and status. Dry runs
validate the request and return the binding, leaving the original Pod in place.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Copy the Pod once | 97 | 100 | 97 | 95 | 97.7 |
| Copy the Pod, spec and status separately | 78 | 100 | 95 | 100 | 88.5 |
| Update the object returned by the store | 98 | 70 | 100 | 65 | 86.5 |

Five interleaved compiled pairs bound 500 Pods with three containers each.
With 32 environment entries per container, median CPU fell from 186 ms to
151 ms and median binding time from 0.29 ms to 0.22 ms. With empty environment
lists, median CPU fell from 72 ms to 63 ms. Bound Pod signatures matched.

## Scheduler nominations

The scheduler groups nominated Pods by node once per snapshot. Changes to a
nomination invalidate the group index, and refreshed snapshots build their own
index.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Group nominations per snapshot | 97 | 100 | 97 | 90 | 97.2 |
| Scan Pods on each pass | 75 | 100 | 100 | 100 | 87.5 |
| Keep a persistent nomination index | 98 | 85 | 90 | 70 | 90.5 |

Five interleaved compiled backlog pairs used 10,000 assigned Pods, 400 nodes
and 500 waiting Pods. Median CPU moved from 2,169 ms to 1,811 ms and median
binding time from 2.15 ms to 1.49 ms. All five pairs used less CPU with the
snapshot index. Host load varied across runs.

Five interleaved candidate pairs across 200 nodes and 10,000 assigned Pods
reduced median CPU from 370 ms to 323 ms with zero nominations and from 393 ms
to 370 ms with 20 lower-priority nominations. Candidate signatures matched.

## Scheduler topology counts

The scheduler checks node eligibility once per constraint and shares counts for
simple label selectors within a Pod snapshot. A bounded change list updates the
counts as Pods are assigned. Complex selectors use direct matching.

The estimates weight CPU at 45%, correctness at 35%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Snapshot counts with bounded changes | 98 | 100 | 92 | 86 | 96.9 |
| Fold changes into every cached selector | 96 | 100 | 90 | 82 | 95.4 |
| Check node eligibility once | 89 | 100 | 99 | 98 | 94.8 |
| Keep a persistent count index | 99 | 85 | 75 | 65 | 88.3 |
| Scan for each constraint | 70 | 100 | 100 | 100 | 86.5 |

Five interleaved compiled pairs used 200 nodes, 10,000 assigned Pods and 100
candidate passes with a matching Service. With a Pod assigned on each pass,
median CPU moved from 1,487 ms to 471 ms and median pass time from 12.39 ms to
2.30 ms. Candidate signatures matched. Folding changes into every selector
used 7,111 ms versus 6,613 ms for the bounded change list over 500 passes.
Host load varied across the runs.

## Scheduler default topology selectors

The scheduler caches the selector derived from Services and the controlling
workload for each resource snapshot. The cache is bounded and applies when the
snapshot contains at least 32 selector resources.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cache derived selectors per snapshot | 96 | 100 | 95 | 90 | 96.5 |
| Build an inverted Service index | 95 | 100 | 82 | 76 | 93.3 |
| Scan resources for each Pod | 70 | 100 | 100 | 100 | 85.0 |
| Cache selectors across snapshots | 98 | 80 | 88 | 70 | 88.8 |

Five interleaved compiled pairs used 200 nodes, 10,000 assigned Pods and 100
passes with a Pod assigned on each pass. Median CPU moved from 884 ms to 734 ms
with 1,000 Services and from 1,773 ms to 514 ms with 10,000 Services. Candidate
signatures matched at every size. With one Service, the cache was bypassed and
median CPU was 1,752 ms versus 1,716 ms. Host load varied across the runs.

## Scheduler hard topology checks

The scheduler calculates each hard constraint's minimum and incoming-Pod
match once while evaluating its candidate nodes. Pods with only soft spread
constraints skip the hard filter.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Calculate on first use per constraint | 99 | 100 | 99 | 95 | 98.9 |
| Calculate every hard constraint up front | 98 | 100 | 99 | 94 | 98.3 |
| Keep results across incoming Pods | 99 | 85 | 85 | 70 | 90.5 |
| Recalculate for each candidate | 75 | 100 | 100 | 100 | 87.5 |

Five interleaved compiled pairs with 1,000 nodes, 10,000 assigned Pods and 100
passes reduced median CPU from 7,378 ms to 2,832 ms and median pass time from
81.08 ms to 17.07 ms for hostname spread. Candidate signatures matched.
For zone spread, median CPU was 4,421 ms versus 4,476 ms and median pass time
was 29.92 ms versus 29.57 ms. Host load and compilation varied across runs.

## Scheduler volume checks

The scheduler groups Pods by node and reuses CSI attachment counts while the
node's Pods and storage are unchanged. ReadWriteOncePod checks scan once per
incoming Pod, then build a claim index after repeated lookups.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cache per-node attachments and index repeated claim checks | 98 | 100 | 90 | 82 | 96.2 |
| Group Pods and scan attachments each pass | 92 | 100 | 98 | 96 | 95.4 |
| Build all indexes on first use | 96 | 100 | 82 | 85 | 94.7 |
| Keep indexes across storage snapshots | 99 | 80 | 75 | 65 | 87.5 |
| Scan all Pods for each node | 65 | 100 | 100 | 100 | 82.5 |

Five interleaved compiled runs used 200 nodes, 10,000 assigned Pods and 30
passes with a Pod assigned on each pass. Median CPU moved from 3,753 ms to
502 ms for CSI limits, from 18,028 ms to 274 ms for ReadWriteOncePod, and from
1,734 ms to 225 ms for inline conflicts. Candidate signatures matched.

With the normal candidate limit and 10 passes, median CPU moved from 1,049 ms
to 151 ms for CSI and from 1,316 ms to 71 ms for ReadWriteOncePod. The CSI
cache retained about 1 MiB more heap in that run. With exhaustive candidates,
the per-pass approach used 195 ms for inline conflicts versus 225 ms for the
snapshot index. Three of five pairs favored the snapshot index. Host load
varied across the runs.

## Scheduler volume requests

The scheduler resolves an incoming Pod's CSI volumes once when a candidate
first needs them. Each node checks the same request against its own limits
and attached handles.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Resolve once per incoming Pod | 98 | 100 | 98 | 93 | 98.1 |
| Resolve for each node | 85 | 100 | 100 | 98 | 92.3 |
| Cache requests across scheduling cycles | 99 | 82 | 75 | 65 | 88.1 |

Five interleaved compiled pairs used 100 nodes, 3,000 assigned Pods and 150
waiting Pods. Median reconciliation CPU moved from 425 ms to 361 ms for CSI
and from 466 ms to 376 ms for ReadWriteOncePod. Median elapsed time moved
from 221 ms to 181 ms and from 238 ms to 187 ms, respectively. Assignment
signatures matched. A further 50,000 randomized node checks matched the
previous implementation. Host load varied across runs.

## Scheduler volume reconciliation

An in-memory reconciliation benchmark also measures the complete binding path.
Five interleaved compiled pairs used 50 nodes, 1,000 assigned Pods and 50
waiting Pods. Median CPU moved from 552 ms to 247 ms for CSI and from 867 ms
to 217 ms for ReadWriteOncePod. Median elapsed time moved from 350 ms to 155 ms
and from 549 ms to 124 ms, respectively. Every waiting Pod was bound and the
assignment signatures matched. Host load varied across runs.

## Scheduler CSI attachment counts

The scheduler caches driver counts alongside each set of attached handles.
Pod and storage changes replace the affected handle sets and their counts.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cache counts per handle set | 96 | 100 | 95 | 97 | 97.2 |
| Cache counts and parsed node limits | 99 | 95 | 85 | 78 | 94.3 |
| Cache parsed node limits | 87 | 95 | 90 | 83 | 89.3 |
| Count handles for each check | 70 | 100 | 100 | 100 | 85.0 |

Across 50,000 warm node checks, median CPU moved from 23.5 ms to 10.9 ms
with 50 handles per node and from 67.5 ms to 11.0 ms with 200. With one handle,
it moved from 11.7 ms to 11.5 ms. The combined cache was faster in the warm
check, but added another cache to invalidate. Full reconciliation results
varied with host load. In five interleaved pairs with 100 nodes, 3,000 assigned
Pods and 150 waiting Pods, median CPU moved from 351 ms to 314 ms for CSI and
from 374 ms to 328 ms for ReadWriteOncePod. Assignment signatures matched.

## HTTP status updates

Status updates skip ownership traversal of fields reset by the subresource.
Normalization also avoids copying objects that it already clones, and schema
references with plain names use a direct lookup.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Skip reset fields and remove redundant copies and decoding | 98 | 100 | 98 | 93 | 98.1 |
| Skip reset fields only | 95 | 100 | 100 | 97 | 97.2 |
| Cache complete status results across requests | 98 | 85 | 75 | 70 | 89.0 |
| Traverse every field and retain all copies | 65 | 100 | 85 | 100 | 81.0 |
| Omit managed-field tracking | 100 | 30 | 95 | 90 | 77.5 |

Three interleaved compiled HTTP runs used eight clients, 64 Pods and 64
environment variables per container. For 200 updates, median CPU moved from
3,579 ms to 1,912 ms and median elapsed time from 2,928 ms to 1,515 ms.
With managed fields, four clients updated 32 Pods with 32 variables per
container. For 100 updates, median CPU moved from 2,232 ms to 1,597 ms and
elapsed time from 1,645 ms to 1,202 ms. Response signatures matched in every
run. Host load varied, including one slow baseline run.

An additional 3,000 seeded ownership comparisons covered Pod, Service,
ConfigMap, Deployment and CertificateSigningRequest updates. All matched
after timestamps were normalized.

## Pod status normalization

When admission returns the prepared Pod unchanged, the API server reuses its
normalized spec and validates the restored metadata and status. Mutated Pods
follow the full normalization path.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reuse the spec and validate restored fields | 97 | 100 | 98 | 85 | 96.8 |
| Skip the second validation | 99 | 70 | 99 | 95 | 89.9 |
| Cache normalized specs across requests | 99 | 85 | 75 | 65 | 89.0 |
| Normalize the full Pod twice | 78 | 100 | 90 | 100 | 88.0 |

Five interleaved compiled HTTP runs used 300 updates, 64 Pods, eight clients
and 64 environment variables per container. Median CPU moved from 2,841 ms
to 2,444 ms with existing managed fields and from 1,375 ms to 1,108 ms
for unmanaged fields. Median elapsed time moved from 2,486 ms to 2,112 ms and from
1,087 ms to 835 ms, respectively. Response signatures matched.

The comparison also covered 500 mixed patch requests and 12 stored metadata
cases, including malformed managed fields. Mutating webhook updates retain
full normalization.

## Reset field ownership

Status and approval updates preserve ownership of reset specs as a tree.
Ownership for writable fields continues through the usual comparison.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Preserve the canonical reset subtree | 97 | 100 | 95 | 88 | 96.8 |
| Preserve historical fields as stored | 99 | 75 | 98 | 90 | 90.8 |
| Flatten and rebuild every ownership path | 80 | 100 | 90 | 100 | 89.0 |
| Cache ownership across requests | 99 | 85 | 75 | 65 | 89.0 |

Five interleaved compiled HTTP pairs used 300 updates, 64 Pods and eight
clients. With existing managed fields, median CPU moved from 2,077 ms to
1,652 ms and p95 latency from 53 ms to 41 ms. For unmanaged fields,
median CPU moved from 1,029 ms to 1,042 ms. Response signatures matched.
15,000 seeded ownership comparisons also matched, including malformed entries.

## Shared object copies

JSON-shaped objects use a graph-preserving copy. Accessors, other prototypes,
proxies and other types outside the JSON data model use the native clone. Stored immutable trees
continue to use their cached shape for repeated reads.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Share a graph-preserving copy with native fallback | 96 | 99 | 98 | 88 | 96.3 |
| Cache copies across mutable inputs | 99 | 80 | 80 | 70 | 88.5 |
| Use the native clone for every copy | 76 | 100 | 94 | 100 | 87.4 |
| Round-trip through JSON | 99 | 60 | 94 | 95 | 86.4 |
| Copy with bulk property descriptors | 35 | 99 | 65 | 88 | 62.5 |

For 500 copies of a Pod with managed fields and 64 environment variables per
container, median CPU was 410 ms with the native clone and 226 ms with the
shared copy. Five interleaved HTTP pairs used 300 updates and eight clients.
Median CPU moved from 10,901 ms to 7,841 ms with managed fields and from
1,519 ms to 1,264 ms for unmanaged fields. Response signatures matched. Managed-field
timings varied substantially with host load.

Bulk property descriptors took 80 ms for 500 unmanaged copies and 219 ms for
managed copies. Individual descriptors took 30 ms and 77 ms respectively.

## Schema validation

Bundled schemas reuse their property, required-field and default-field lists.
Custom schemas are evaluated on each request. String length is counted when
the schema sets a length limit.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reuse bundled schema fields | 98 | 100 | 96 | 88 | 97.4 |
| Reduce allocations per validation | 91 | 100 | 100 | 95 | 95.0 |
| Cache fields for every schema | 99 | 80 | 90 | 75 | 90.0 |
| Rebuild all schema fields | 75 | 100 | 95 | 100 | 87.0 |
| Reuse the validated output in place | 99 | 70 | 97 | 65 | 86.7 |

Five interleaved normalization rounds used 150 Pods per round. With 64
environment variables per container, median CPU moved from 192 ms to 112 ms.
Five HTTP pairs also moved unmanaged median CPU from 2,002 ms to 1,682 ms.
The schema comparison covered 20,000 generated schemas and 1,000 resource inputs.
Managed HTTP timings varied substantially with host load.

## Pod spec validation reuse

The server validates each Pod spec on status updates. An experiment retained
serialized specs and reused validation after repeated matching requests.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Validate with cached schema fields | 94 | 100 | 98 | 96 | 96.4 |
| Retain verified specs across requests | 95 | 98 | 80 | 75 | 92.4 |
| Cache specs by identity alone | 99 | 70 | 85 | 70 | 86.0 |

Three interleaved HTTP pairs showed a 10% median CPU reduction for 300
managed updates across 64 Pods. With 600 updates across 16 Pods, median CPU
was similar. The selected approach keeps validation current and retains only
schema fields. Host load varied across runs.

## Status merge patches

Status and approval preparation reads metadata and status from a merge patch.
The server projects those fields before merging and retains the current spec.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Project status and metadata | 98 | 100 | 99 | 95 | 98.4 |
| Rewrite general merging to copy trees once | 88 | 100 | 94 | 85 | 91.9 |
| Merge the full object | 72 | 100 | 84 | 100 | 84.4 |

Five interleaved rounds of 500 patches used three containers and 64 environment
variables per container. Median CPU moved from 365 ms to 242 ms with managed
fields and from 108 ms to 9 ms for unmanaged fields. Result signatures matched.
The general tree rewrite improved nested patches and increased CPU for empty
and label patches. The HTTP comparison covered 512 requests.

## Stored Pod versions

Each stored version copies its input graph. This preserves references shared
between spec and status and keeps callers independent of stored history.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Copy each version | 98 | 100 | 82 | 99 | 97.1 |
| Check the graph before sharing | 70 | 100 | 99 | 68 | 81.7 |
| Share equal specs | 77 | 65 | 99 | 85 | 76.4 |

Five interleaved rounds of 300 updates to one Pod moved median CPU from 109 ms
to 79 ms. Retained heap moved from 7.4 MiB to 11.0 MiB. Result signatures
matched. A regression test covers references shared between spec and status.

## Status ownership copies

Non-apply subresource updates restore live ownership during preparation.
Preparation keeps the requested ownership copy for apply updates.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Copy ownership when preparation retains it | 88 | 100 | 99 | 99 | 93.8 |
| Copy requested and live ownership | 85 | 100 | 85 | 100 | 91.0 |

Five interleaved rounds of 200 preparations produced matching signatures.
Managed CPU medians were 809 ms and 820 ms. Host load varied across rounds.

## Status merge copies

The projected status merge uses the shared graph-preserving copier for its
initial metadata and status. Individual changed fields retain merge-patch
behavior.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Copy the projection with the shared copier | 96 | 100 | 97 | 95 | 97.2 |
| Copy the projection with the native clone | 84 | 100 | 95 | 100 | 91.5 |

Five interleaved rounds of 1,000 patches moved managed median CPU from
243 ms to 135 ms for status changes and from 511 ms to 388 ms for metadata
changes. Unmanaged status changes moved from 7 ms to 8 ms. Result signatures
matched.

## Quota transaction copies

Quota-aware writes currently copy transaction inputs for each reservation
attempt. An experiment passed the prepared inputs through when reservations
were empty.

The estimates weight CPU at 50%, correctness at 30%, memory at 10% and
maintenance at 10%.

| Approach | CPU | Correctness | Memory | Maintenance | Overall |
| --- | ---: | ---: | ---: | ---: | ---: |
| Copy inputs for each attempt | 92 | 100 | 94 | 97 | 95.1 |
| Reuse inputs with empty reservations | 80 | 95 | 96 | 92 | 87.3 |

Five HTTP pairs showed mixed results. Median managed CPU was 2,132 ms with
copies and 2,530 ms with reuse. Unmanaged medians were 1,392 ms and 1,437 ms.
Host load varied across runs.
