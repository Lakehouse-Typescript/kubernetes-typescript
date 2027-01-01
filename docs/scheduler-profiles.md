# Scheduler profiles

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Set `KUBERNETES_SCHEDULER_CONFIG_FILE` to a YAML or JSON file containing a
`kubescheduler.config.k8s.io/v1` `KubeSchedulerConfiguration`. Profiles share
the scheduler's priority queue. Pods select a profile with
`spec.schedulerName`, which defaults to `default-scheduler`.

~~~yaml
apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
profiles:
  - schedulerName: default-scheduler
  - schedulerName: packed
    plugins:
      score:
        disabled:
          - name: "*"
        enabled:
          - name: NodeResourcesFit
            weight: 1
    pluginConfig:
      - name: NodeResourcesFit
        args:
          scoringStrategy:
            type: MostAllocated
            resources:
              - name: cpu
                weight: 1
              - name: memory
                weight: 1
      - name: NodeAffinity
        args:
          addedAffinity:
            requiredDuringSchedulingIgnoredDuringExecution:
              nodeSelectorTerms:
                - matchExpressions:
                    - key: pool
                      operator: In
                      values: [batch]
~~~

Profiles support `multiPoint` and individual extension point settings.
Use `multiPoint` to enable or disable a built-in plugin at all of its
extension points. Settings for an individual point take precedence. The
special name `*` disables the defaults at that point; the `packed` profile
above uses it to select a single scoring plugin.

Score weights are available for `NodeResourcesFit`,
`NodeResourcesBalancedAllocation`, `ImageLocality`, `NodeAffinity`,
`TaintToleration`, `PodTopologySpread`, `InterPodAffinity`, and
`VolumeBinding`. Dynamic resource scoring is available with the corresponding
feature. The scheduler validates plugin names, extension points, and weights at
startup.

Resource scoring supports `LeastAllocated`,
`MostAllocated`, and `RequestedToCapacityRatio` with weighted resources
and a utilization shape. Node affinity supports required and preferred
additional terms.

`NodeResourcesFit` accepts `ignoredResources` and `ignoredResourceGroups`
for extended resources managed outside the standard fit check. Resource
scoring continues to use the configured scoring strategy.

Balanced allocation accepts a `resources` list. Image locality uses the
image inventory in Node status, including init-container and image-volume
references. Nodes report up to 50 images by default. Set
`KUBERNETES_NODE_STATUS_MAX_IMAGES` to change the limit, use `0` to
publish an empty inventory, or `-1` to report every image.

`PodTopologySpread` accepts `defaultingType: System` or
`defaultingType: List` with `defaultConstraints`. The scheduler derives
selectors for these constraints from matching Services and controller owners.
An empty list disables the default constraints.

 `InterPodAffinity` accepts `hardPodAffinityWeight` and
`ignorePreferredTermsOfExistingPods`. `VolumeBinding` accepts
`bindTimeoutSeconds` and a utilization `shape` when storage capacity scoring
is enabled. Its binding timeout defaults to 600 seconds. While claims bind,
the scheduler reserves the selected node's resources and retries after a
timeout. Static volumes are prebound to their claims; dynamic claims receive
the selected node annotation.

Volume filters account for claim access modes, volume topology, and CSI
attachment limits. The `NodeDeclaredFeatures` plugin checks the capabilities
advertised in Node status for Pods that require them.

`DefaultPreemption` accepts `minCandidateNodesPercentage` and
`minCandidateNodesAbsolute`. They default to 10 and 100. The scheduler
starts its candidate search at a random node and favors candidates that
preserve PodDisruptionBudgets. When workload scheduling is enabled, a
group with `disruptionMode: {all: {}}` is evaluated as one victim across
all of its nodes. Nominated Pods reserve their requested resources during
filtering, while affinity is also checked against running Pods alone.

With `GenericWorkload`, group preemption follows the policies of its Pods.

## Scheduling retries

The scheduler records the filters that reject a Pod. Changes to Nodes, assigned
Pods, storage resources, or device resources wake the Pods whose recorded
filters can use that change. A change to the Pod itself also wakes it.

Retry delays grow exponentially from `podInitialBackoffSeconds` to
`podMaxBackoffSeconds`. The queue periodically flushes waiting Pods after five
minutes, and a watch reconnect wakes all waiting Pods. Extender failures and
failures with an unspecified filter use a conservative retry path.

The scheduler publishes `Scheduled` and `FailedScheduling` Events for each
Pod, and a `Preempted` Event for each victim. Failed placement messages summarize the rejecting filters and resource
requests. Repeated occurrences are grouped into an Event series, available
through the core/v1 and events.k8s.io/v1 APIs.

The scheduler binds up to 16 Pods in the background while scheduling the next
Pods. This applies when both the pending volume and device claim lists are
empty. If a binding fails, the scheduler releases the reserved capacity and
retries. A Pod with a higher priority that arrives
during a pass goes before the remaining Pods.

Group placement evaluates members together and records their combined filter
results. Changes to group membership, group configuration, or relevant cluster
resources wake the group. Binding and cleanup retries follow the same backoff
settings as individual Pods.
Enable `PodGroupPreemptionPolicy` to resolve the policy on the group from
its PriorityClass. Pods and groups in a workload hierarchy must share the
resolved policy.

Enable `InPlacePodVerticalScalingSchedulerPreemption` to let a Pod with a
deferred resize preempt lower priority Pods on its assigned node. The scheduler
considers the Pod's current and requested resources and preserves workload
disruption policies and PodDisruptionBudgets. The node agent retries the resize
as capacity becomes available. Set `spec.podPreemptionPolicy.disableResizePreemption`
on a Node to record owners requesting that resize preemption be disabled there.
A nonempty list disables it and accepts up to 20 unique qualified names. Use the feature gate on the
API server, scheduler, and node agents together.

With topology aware workload scheduling enabled, `placementGenerate`
controls topology domains and `placementScore` weights
`NodeResourcesFit` and `PodGroupPodsCount`. Resource placement scores
favor higher utilization across each domain. Pod count scores are normalized
across feasible placements.

Set `percentageOfNodesToScore` globally or per profile to control the
fraction of feasible nodes scored. The scheduler keeps a minimum of 100
feasible nodes when available. A value of zero selects the upstream adaptive
percentage. Node searches rotate across zones and scheduling cycles.

`podInitialBackoffSeconds` and `podMaxBackoffSeconds` control the
exponential retry delay for failed individual Pod scheduling attempts. They default to
1 and 10 seconds. Cluster changes wake eligible Pods, and idle entries are
refreshed after five minutes.

The optional `leaderElection` section sets `leaderElect`, `resourceLock`,
`resourceName`, `resourceNamespace`, `leaseDuration`, `renewDeadline`, and
`retryPeriod` for the scheduler. Lease locks use `resourceLock: leases`.
The scheduler stops initiating API writes as soon as it loses its lease or stops.
The section's settings take precedence over the corresponding
`KUBERNETES_LEADER_ELECTION` environment settings. Other components continue
to use the environment settings.

## HTTP extenders

Configure `extenders` at the top level to share HTTP extensions across profiles.
Each extender can provide filtering, prioritization, preemption, or binding.
The scheduler allows one binding extender.

~~~yaml
apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
extenders:
  - urlPrefix: https://scheduler-extension.example.com
    filterVerb: filter
    prioritizeVerb: prioritize
    preemptVerb: preempt
    weight: 1
    enableHTTPS: true
    tlsConfig:
      caFile: /etc/kubernetes/extender/ca.crt
      certFile: /etc/kubernetes/extender/client.crt
      keyFile: /etc/kubernetes/extender/client.key
    httpTimeout: 5s
    nodeCacheCapable: true
    managedResources:
      - name: example.com/device
        ignoredByScheduler: true
~~~

An extender with `managedResources` receives Pods requesting at least one of
those resources. `ignoredByScheduler` delegates the corresponding resource fit
check to the extender. An empty managed resource list sends every Pod to
the extender. Set `ignorable` to allow scheduling to continue during a filter or
preemption endpoint outage. Prioritization uses the remaining scores during
an endpoint outage.

With `nodeCacheCapable` enabled, the protocol sends node names and Pod UIDs
for preemption. Otherwise, it sends Node and Pod objects. Set `bindVerb` when
the extender performs the Pod binding through the API server. TLS data fields
`caData`, `certData`, and `keyData` accept base64 encoded PEM and take
precedence over their file counterparts.
