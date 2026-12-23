# Changelog

## 0.4.0 — 2026-12-23

- Return JSON Patch errors like upstream: 400 for an undecodable patch, 413 above 10,000 operations, and 422 for a patch that cannot be applied, including a failed `test` operation.
- Apply strategic merge patch `$retainKeys` wherever it appears, and reject a non-list value or an unlisted field with 400.
- Reject quantities with an uppercase `K` suffix or with both an exponent and a suffix.
- Match robfig/cron for CronJob schedules: wildcard day matching, stepped single values, and `@every` intervals.
- Prune CronJob history by Job start time, and write the scheduled-timestamp annotation in UTC when no time zone is set.
- Delete Job Pods beyond the wanted parallelism, and duplicate or out-of-range indexes of Indexed Jobs.
- Name ReplicaSet Pods with `generateName` and a five-character suffix.
- Fix Deployment progress conditions after a finished rollout, count Ready increases as progress, count surged replicas as unavailable, and scale every old ReplicaSet down at once for Recreate.
- Round StatefulSet percentage `maxUnavailable` down, and recreate Pods whose claim volumes drift.
- Keep DaemonSet revisions that live Pods still run, and prune the oldest revisions first.
- Fix scheduler preemption budgets, int64 `Gt`/`Lt` node affinity, integer score normalization, and topology spread self-matching and node eligibility.
- Always encode the empty Event fields upstream encodes, so `kubectl get events --sort-by=.lastTimestamp` works.
- Return upstream server-side tables for every built-in resource that has one, including Events, so `kubectl get` prints the same columns as a real cluster; resources upstream has no printer for get Name and Created At.
- Honor `dryRun` in a `DeleteOptions` body, which `kubectl delete --dry-run=server` sends; these requests used to delete the object. Reject unknown `dryRun` values.
- Refuse to delete the `default`, `kube-system`, and `kube-public` namespaces, and stop serving a collection delete for namespaces.
- Orphan the Pods of Jobs and ReplicationControllers when a delete names no propagation policy, with a warning for Jobs, and let a repeated delete change the policy.
- Answer deletes with the deleted object or a Status that identifies it, like upstream.
- Reject a replacement that names another UID with 409, and patches to `uid`, `deletionTimestamp`, or `deletionGracePeriodSeconds` with 422.
- Return 415 for unsupported request content types, 406 for unavailable response types, and 405 for a PUT or PATCH on a collection; serve YAML through `Accept: application/yaml`.
- Validate write and delete options with upstream's 422 errors, name the plural resource and group in errors, and list the managers and fields of an apply conflict.
- Support `verbose`, `exclude`, and individual checks on `/healthz`, `/livez`, and `/readyz`, and list the served paths at `/`.
- Report HorizontalPodAutoscaler metrics in spec order with binary memory quantities, and stop reporting `ScalingLimited` while autoscaling is paused.
- Read custom workloads' replica counts for PodDisruptionBudgets through their scale subresource. With `maxUnavailable` or a percentage, Pods owned by kinds without one, such as DaemonSets and Jobs, now block evictions and report `SyncFailed`.
- Explain in the response why a disruption budget refused an eviction, accept `policy/v1beta1` Eviction bodies, and retry the eviction of a Pending Pod that changes at the same time.
- Swap a Node's not-ready and unreachable eviction taints at once instead of waiting for the zone's rate limit, record `timeAdded` on scheduling taints, and honor the beta zone and region labels.
- Keep a Job removed by `ttlSecondsAfterFinished` until its Pods are deleted, start its TTL from the condition that finished it, and apply the TTL to externally managed Jobs.
- Create a missing Lease, LeaseCandidate, Service, Endpoints, Event, LimitRange, RuntimeClass, or RBAC object on PUT, and return 422 for a PUT without the `resourceVersion` its kind requires.
- Apply LimitRange to Pod resizes, count sidecar containers but not overhead in its Pod totals, and derive container defaults from `max` and `min`.
- Require `escalate` to remove a ClusterRole's `aggregationRule`, honor a namespaced `bind` permission for ClusterRoles, and stop an `escalate` permission limited by name from covering POST requests.
- Record quota usage for Pod status updates without ever rejecting them.
- Let nodes read the Secrets of in-tree persistent volumes and request tokens for migrated CSI volumes, and refuse a token request when a volume's driver cannot be determined.
- Apply service account, toleration, LimitRange, and priority defaults to containers added by admission policies and webhooks.
- Add constrained impersonation (`impersonate:<mode>` and `impersonate-on:<mode>:<verb>`); the `impersonate` verb still works.
- Use the Kubernetes message and details for forbidden requests.
- Follow the emulated version in Pod Security, and warn when an exempt namespace's policy labels are ignored.
- Keep the endpoints of a Service that is being deleted up to date, and remove its Endpoints with it. Endpoints left without a Service are removed when the controller starts.
- Update only the EndpointSlices whose endpoints changed, and keep them when a Service loses its selector or becomes ExternalName. A rejected Endpoints write no longer blocks EndpointSlices.
- Limit Endpoints to 1,000 addresses, share one subset between ports with the same addresses, and record the last change trigger time.
- Support `service.kubernetes.io/topology-mode: Auto`, and stop mirroring the `kubernetes` Service's Endpoints.
- Default Endpoints and EndpointSlice port protocols and names, and write their labels and `targetRef` like upstream.
- Delete a CustomResourceDefinition only after its objects are gone and respect their finalizers; they used to be removed at once. Creates are refused meanwhile, and an interrupted deletion continues after a restart.
- Accept a CustomResourceDefinition's names only when no other definition in its group uses them, and establish waiting definitions once the names are free.
- Reject CustomResourceDefinitions with invalid structural schemas, defaults, list or map types, or names, and ones in `*.k8s.io` groups without an approval annotation. Existing definitions can still be updated.
- Accept CustomResourceDefinitions without a served version, and reject version names that start with a digit.
- Reject repeated entries in `x-kubernetes-list-type` set and map lists.
- Check the string formats of custom resource schemas, such as `email`, `uuid`, `cidr`, and `duration`; they used to be ignored except for `date-time`.
- Accept the custom resource validation rules that upstream accepts: `has()` on any expression, comparisons of objects, sets, map lists, and optional values, embedded resources, fields with reserved names, and Go's duration and time zone syntax.
- Add the missing CEL library functions to every kind of expression: comprehensions with two variables, `existsOne`, `sortBy`, `optMap`, `optFlatMap`, optional list and map elements, `optional.ofNonZeroValue`, `lists.range`, `reverse`, `slice`, `sort`, `distinct`, `flatten`, and type names such as `net.IP`. Device selectors and JWT authentication now have the same functions as admission policies.
- Reject CEL expressions with an invalid literal duration, timestamp, or regular expression when they are written.
- Fail only the affected check when a regular expression is too large; it used to break all later ones until a restart.
- Match upstream discovery: add the missing short names such as `crd`, `ip`, and `vac`, the `api-extensions` category, storage version hashes, and subresource kinds; correct singular names such as `ingress`; and list built-in groups before custom ones, so `kubectl` picks the built-in resource when names clash.
- Stop serving short names in URLs, and return 405 for a watch on ComponentStatuses.
- Default `singular`, `listKind`, and `conversion` in CustomResourceDefinitions, and return the metadata times of custom resources in whole seconds.
- Validate PersistentVolume and PersistentVolumeClaim specs and reject changes to their fixed fields. A claim can grow only while bound and when its StorageClass has `allowVolumeExpansion: true`.
- Bind claims that name a volume and volumes reserved for a claim, also with `WaitForFirstConsumer`; prefer the volume with the fewest access modes, then the smallest; and mark a bound claim `Lost` when its volume is missing or belongs to another claim.
- Set the storage-provisioner annotations on claims for external provisioners.
- Stop finished Pods from holding ReadWriteOncePod claims, CSI volume slots, inline disks, and host ports, and schedule Pods whose bound claim is being resized.
- Let StatefulSet containers mount volumes from `volumeClaimTemplates`, and default the templates like upstream.
- Accept quantities written as numbers and store them in canonical form, and treat explicit `null` fields as unset.
- Treat updates from Go clients that change nothing as no change, so they no longer fail, raise the generation, or start a rollout.
- Let suspended Jobs change their scheduling settings and resources, and let Indexed Jobs change `completions` together with `parallelism`.
- Give new Jobs their selector and Pod labels on creation, and reject conflicting ones.
- Accept leftover rolling update settings in an `OnDelete` DaemonSet, and reject `maxSurge` together with `maxUnavailable`.
- Accept objects that leave out fields upstream treats as optional, such as counts in an empty `status`.
- Check workload Pod templates like Pods, and reject more invalid workload settings and status counts.
- Default ReplicaSets and ReplicationControllers to one replica.
- Report all changes to immutable fields together in the Kubernetes error format.
- Typecheck the tests with `npm run typecheck`, and run the public API test in CI.

## 0.3.0 — 2026-12-22

- Expands Kubernetes API and controller support, including admission, scheduling, resource claims, CronJobs, and OpenAPI v3.
- Improves workload lifecycle handling, resource accounting, and API validation.
- Updates the setup, operations, and implementation guides.

## 0.2.0

- Report core API resources without an empty API-group suffix during namespace cleanup.
- Resolve advertised addresses for wildcard API listeners through the current network interfaces.
- Require Node.js 22.13.0 or later for the current FlexVolume command runner.
