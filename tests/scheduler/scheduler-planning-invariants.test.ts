import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

interface Candidate {
  name: string;
  requested: Map<string, bigint>;
  staticBindings: Array<{ claim: KubernetesObject; volume: KubernetesObject }>;
  storageClaims: KubernetesObject[];
  dynamicResourceClaims: unknown[];
}

interface Snapshot {
  pods: KubernetesObject[];
  nodes: KubernetesObject[];
  usage: Map<string, Map<string, bigint>>;
  hostPorts: Map<string, unknown[]>;
  storage: {
    claimsByKey: Map<string, KubernetesObject>;
    volumesByName: Map<string, KubernetesObject>;
    assumedVolumeClaims: Map<string, string>;
  };
  dynamic: { claimsByKey: Map<string, KubernetesObject> };
  namespaces: KubernetesObject[];
  selectors: unknown;
  groups: Map<string, KubernetesObject>;
  composites: Map<string, KubernetesObject>;
}

test("scheduler volume reservations are copied into planning and stale reservations are released", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry());
  const identity = "ns/web";
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns" },
    spec: { containers: [{ name: "app", image: "example/app" }] },
  };
  const node: KubernetesObject = {
    apiVersion: "v1", kind: "Node", metadata: { name: "node" },
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" } },
  };
  const staticClaim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "static", namespace: "ns" }, spec: {} };
  const pendingClaim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "pending", namespace: "ns" }, spec: {} };
  const boundClaim: KubernetesObject = {
    apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "bound", namespace: "ns",
      annotations: { "pv.kubernetes.io/bind-completed": "yes" } }, spec: { volumeName: "pv-bound" },
  };
  const snapshot: Snapshot = {
    pods: [pod], nodes: [node], namespaces: [], usage: new Map([["node", new Map()]]), hostPorts: new Map(),
    storage: { claimsByKey: new Map([["ns/static", staticClaim], ["ns/pending", pendingClaim], ["ns/bound", boundClaim]]),
      volumesByName: new Map(), assumedVolumeClaims: new Map() },
    dynamic: { claimsByKey: new Map() }, selectors: {}, groups: new Map(), composites: new Map(),
  };
  const generatedClaim: KubernetesObject = { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim",
    metadata: { name: "generated", namespace: "ns" } };
  const regularClaim: KubernetesObject = { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim",
    metadata: { name: "regular", namespace: "ns" } };
  const unallocatedClaim: KubernetesObject = { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim",
    metadata: { name: "unallocated", namespace: "ns" } };
  const candidate: Candidate = {
    name: "node", requested: new Map([["cpu", 1_000n]]),
    staticBindings: [{ claim: staticClaim, volume: { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv-static" } } }],
    storageClaims: [staticClaim, pendingClaim, boundClaim],
    dynamicResourceClaims: [
      { claim: generatedClaim, allocation: { devices: [] }, generatedExtendedResourceClaim: true },
      { claim: regularClaim, allocation: { devices: [] }, nodeName: "node" },
      { claim: unallocatedClaim, nodeName: "node" },
    ],
  };
  const activeNodes = new Map<string, string>();
  const released: string[] = [];
  const internal = scheduler as unknown as {
    volumeReservations: Map<string, { candidate: Candidate }>;
    withVolumeReservations(snapshot: unknown, excluded: Set<string>): unknown;
  };
  Object.assign(scheduler, {
    volumeBindings: {
      nodeFor: (key: string) => activeNodes.get(key),
      finish: (key: string) => { released.push(key); activeNodes.delete(key); },
    },
  });

  try {
    assert.strictEqual(internal.withVolumeReservations(snapshot, new Set()), snapshot);

    activeNodes.set(identity, "node");
    internal.volumeReservations.set(identity, { candidate });
    assert.strictEqual(internal.withVolumeReservations(snapshot, new Set([identity])), snapshot);
    assert.equal(internal.volumeReservations.has(identity), true);

    const planned = internal.withVolumeReservations(snapshot, new Set()) as Snapshot;
    assert.notStrictEqual(planned, snapshot);
    assert.equal(planned.pods[0]?.spec?.nodeName, "node");
    assert.equal(planned.usage.get("node")?.get("cpu"), 1_000n);
    assert.equal(planned.storage.assumedVolumeClaims.get("pv-static"), "ns/static");
    assert.equal(planned.storage.claimsByKey.get("ns/pending")?.metadata.annotations?.["volume.kubernetes.io/selected-node"], "node");
    assert.equal(planned.storage.claimsByKey.get("ns/static"), staticClaim);
    assert.equal(planned.storage.claimsByKey.get("ns/bound"), boundClaim);
    assert.equal(planned.dynamic.claimsByKey.has("__assumed__/ns/web"), true);
    assert.equal(planned.dynamic.claimsByKey.has("ns/regular"), true);
    assert.equal(planned.dynamic.claimsByKey.has("ns/unallocated"), false);
    assert.equal(pod.spec?.nodeName, undefined);
    assert.equal(pendingClaim.metadata.annotations, undefined);
    assert.equal(snapshot.usage.get("node")?.has("cpu"), false);

    internal.volumeReservations.delete(identity);
    activeNodes.delete(identity);
    activeNodes.set("ns/deleted", "node");
    internal.volumeReservations.set("ns/deleted", { candidate });
    assert.strictEqual(internal.withVolumeReservations(snapshot, new Set()), snapshot);
    assert.equal(internal.volumeReservations.has("ns/deleted"), false);
    assert.deepEqual(released, ["ns/deleted"]);
  } finally {
    await store.close();
  }
});

test("scheduler planning adds a new Pod when assuming a placement", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry());
  const snapshot: Snapshot = {
    pods: [], nodes: [], namespaces: [], usage: new Map(), hostPorts: new Map(),
    storage: { claimsByKey: new Map(), volumesByName: new Map(), assumedVolumeClaims: new Map() },
    dynamic: { claimsByKey: new Map() }, selectors: {}, groups: new Map(), composites: new Map(),
  };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "new", namespace: "ns", uid: "new" },
    spec: { containers: [{ name: "app", ports: [{ containerPort: 80, hostPort: 8080 }] }] } };
  const candidate: Candidate = { name: "node", requested: new Map([["cpu", 1_000n]]),
    staticBindings: [], storageClaims: [], dynamicResourceClaims: [] };
  const internal = scheduler as unknown as {
    assumePlacement(state: Snapshot, pendingPod: KubernetesObject, selected: Candidate): void;
  };
  try {
    internal.assumePlacement(snapshot, pod, candidate);
    assert.equal(snapshot.pods.length, 1);
    assert.equal(snapshot.pods[0]?.spec?.nodeName, "node");
    assert.equal(snapshot.usage.get("node")?.get("cpu"), 1_000n);
    assert.equal(snapshot.hostPorts.get("node")?.length, 1);
  } finally { await store.close(); }
});

test("topology-aware planning keeps eligible domains and waits for consistent existing placements", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry(), {
    genericWorkload: true,
    topologyAwareWorkloadScheduling: true,
  });
  const internal = scheduler as unknown as {
    topologyDomains(group: KubernetesObject | undefined, snapshot: unknown, groups: Set<string>, allowedNodes?: Set<string>):
      Array<Set<string> | undefined>;
  };
  const group: KubernetesObject = {
    apiVersion: "scheduling.k8s.io/v1alpha3", kind: "CompositePodGroup",
    metadata: { name: "work", namespace: "ns" },
    spec: { schedulingConstraints: { topology: [{ key: "topology.kubernetes.io/zone" }] } },
  };
  const member: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns" },
    spec: { schedulingGroup: { podGroupName: "work" }, containers: [{ name: "app" }] },
  };
  const east: KubernetesObject = {
    apiVersion: "v1", kind: "Node", metadata: { name: "east", labels: { "topology.kubernetes.io/zone": "east" } },
  };
  const west: KubernetesObject = {
    apiVersion: "v1", kind: "Node", metadata: { name: "west", labels: { "topology.kubernetes.io/zone": "west" } },
  };
  const makeSnapshot = (pods: KubernetesObject[], nodes = [east, west]) => ({
    pods, nodes, namespaces: [], usage: new Map(), hostPorts: new Map(), storage: {}, dynamic: {},
    selectors: {}, groups: new Map(), composites: new Map(),
  });

  try {
    const groupIds = new Set(["ns/work"]);
    const allowed = new Set(["west"]);
    const domains = internal.topologyDomains(group, makeSnapshot([member]), groupIds, allowed);
    assert.deepEqual(domains.map((domain) => [...(domain ?? [])]), [["west"]]);

    const unconstrained = internal.topologyDomains({ ...group, spec: {} }, makeSnapshot([member]), groupIds, allowed);
    assert.deepEqual(unconstrained, [allowed]);

    const missingTopologyNode = { ...member, spec: { ...member.spec, nodeName: "gone" } };
    assert.deepEqual(internal.topologyDomains(group, makeSnapshot([missingTopologyNode]), groupIds), []);

    const eastMember = { ...member, metadata: { ...member.metadata, name: "east-member" }, spec: { ...member.spec, nodeName: "east" } };
    const westMember = { ...member, metadata: { ...member.metadata, name: "west-member" }, spec: { ...member.spec, nodeName: "west" } };
    assert.deepEqual(internal.topologyDomains(group, makeSnapshot([eastMember, westMember]), groupIds), []);
  } finally {
    await store.close();
  }
});

test("topology placement scoring reflects resident requests and ignores unavailable resources", async () => {
  const store = new MemoryObjectStore();
  const scheduler = new DefaultScheduler(store, new ResourceRegistry(), {
    genericWorkload: true,
    topologyAwareWorkloadScheduling: true,
  });
  const internal = scheduler as unknown as {
    placementResourceScore(option: unknown, snapshot: unknown, profile: unknown): number;
    bestPlacement(options: unknown[], snapshot: unknown, groups: Set<string>, profile: unknown): number;
    profileFor(pod: KubernetesObject): unknown;
  };
  const incoming: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "incoming", namespace: "ns" },
    spec: { schedulingGroup: { podGroupName: "work" }, containers: [
      { name: "app", resources: { requests: { cpu: "1", memory: "1Gi" } } },
    ] },
  };
  const resident: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "resident", namespace: "ns" },
    spec: { nodeName: "east", containers: [
      { name: "app", resources: { requests: { cpu: "1", memory: "1Gi" } } },
    ] },
  };
  const node = (name: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Node", metadata: { name },
    status: { allocatable: { cpu: "4", memory: "8Gi", "ephemeral-storage": "10Gi", pods: "100" } },
  });
  const snapshot = {
    pods: [incoming, resident], nodes: [node("east"), node("west")], namespaces: [],
    usage: new Map([["east", new Map([["cpu", 90_000n]])]]), hostPorts: new Map(),
    storage: {}, dynamic: {}, selectors: {}, groups: new Map(), composites: new Map(),
  };
  const eastOption = { domain: new Set(["east"]), placements: [{ pod: incoming, candidate: {} }] };
  const westOption = { domain: new Set(["west"]), placements: [{ pod: incoming, candidate: {} }] };

  try {
    const defaultProfile = internal.profileFor(incoming) as { plugins: Record<string, unknown[]> };
    const profile = {
      ...defaultProfile,
      plugins: {
        ...defaultProfile.plugins,
        placementScore: [
          { name: "PodGroupPodsCount", weight: 1 },
          { name: "NodeResourcesFit", weight: 1 },
        ],
      },
      resourceScoring: { resources: [
        { name: "cpu", weight: 1 }, { name: "memory", weight: 1 },
        { name: "pods", weight: 1 }, { name: "example.com/gpu", weight: 1 },
      ] },
    };
    const eastScore = internal.placementResourceScore(eastOption, snapshot, profile);
    const westScore = internal.placementResourceScore(westOption, snapshot, profile);
    assert.ok(eastScore > westScore, `${eastScore} should exceed ${westScore} with resident CPU and memory use`);
    assert.equal(internal.placementResourceScore({ domain: new Set(["missing"]), placements: [] }, snapshot, profile), 0);
    assert.equal(internal.bestPlacement([westOption, eastOption], snapshot, new Set(["ns/work"]), profile), 1);
  } finally {
    await store.close();
  }
});

test("workload preemption invokes the callback only for feasible eligible victims", async () => {
  const store = new MemoryObjectStore();
  const calls: string[][] = [];
  const scheduler = new DefaultScheduler(store, new ResourceRegistry(), {
    async onPreemptWorkload(_preemptor, victims) {
      calls.push(victims.map((victim) => String(victim.metadata.name)));
    },
  });
  const internal = scheduler as unknown as {
    preemptForWorkload(
      preemptor: KubernetesObject,
      pending: KubernetesObject[],
      minCount: number,
      scheduled: number,
      snapshot: Snapshot,
      disruptionBudgets: KubernetesObject[],
      isFeasible?: (snapshot: unknown) => Promise<boolean>,
    ): Promise<void>;
  };
  const preemptor: KubernetesObject = {
    apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup", metadata: { name: "high", namespace: "ns" },
    spec: { priority: 100, schedulingPolicy: { gang: { minCount: 1 } } },
  };
  const pending: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "incoming", namespace: "ns" },
    spec: { priority: 100, containers: [{ name: "app", resources: { requests: { cpu: "2" } } }] },
  };
  const victim: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "victim", namespace: "ns", uid: "victim" },
    spec: { nodeName: "node", priority: 1, containers: [{ name: "app", resources: { requests: { cpu: "2" } } }] },
  };
  const snapshot: Snapshot = {
    pods: [victim], nodes: [], namespaces: [], usage: new Map(), hostPorts: new Map(),
    storage: { claimsByKey: new Map(), volumesByName: new Map(), assumedVolumeClaims: new Map() },
    dynamic: { claimsByKey: new Map() }, selectors: {}, groups: new Map(), composites: new Map(),
  };

  try {
    await internal.preemptForWorkload(preemptor, [], 1, 0, snapshot, [], async () => true);
    const never = { ...pending, spec: { ...pending.spec, preemptionPolicy: "Never" } };
    await internal.preemptForWorkload(preemptor, [never], 1, 0, snapshot, [], async () => true);
    await internal.preemptForWorkload(preemptor, [pending], 1, 0, snapshot, [], async () => false);
    assert.deepEqual(calls, []);

    await internal.preemptForWorkload(preemptor, [pending], 1, 0, snapshot, [], async (state) => {
      return !(state as Snapshot).pods.some((pod) => pod.metadata.name === "victim");
    });
    assert.deepEqual(calls, [["victim"]]);
  } finally {
    await store.close();
  }
});

test("a satisfied PodGroup preempts a lower-priority Pod for an additional member", async () => {
  const registry = new ResourceRegistry(undefined, { genericWorkload: true });
  const store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!;
  const pods = registry.getByPlural("pods")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const preempted: string[][] = [];
  const scheduler = new DefaultScheduler(store, registry, {
    genericWorkload: true,
    async onPreemptWorkload(_group, victims) {
      preempted.push(victims.map((victim) => String(victim.metadata.name)));
    },
  });
  const reconcile = () => (scheduler as unknown as { reconcile(): Promise<void> }).reconcile();

  try {
    for (const name of ["occupied", "full"]) {
      await store.create(nodes, {
        apiVersion: "v1", kind: "Node", metadata: { name },
        status: { allocatable: { cpu: "1", memory: "1Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] },
      });
    }
    await store.create(groups, {
      apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup", metadata: { name: "work", namespace: "ns" },
      spec: { priority: 100, workloadRef: { workloadName: "app" }, schedulingPolicy: { gang: { minCount: 1 } } },
    });
    const groupedPod = (name: string, nodeName?: string): KubernetesObject => ({
      apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name }, spec: {
        schedulingGroup: { podGroupName: "work" }, priority: 100,
        ...(nodeName === undefined ? {} : { nodeName }),
        containers: [{ name: "app", resources: { requests: { cpu: "1" } } }],
      },
    });
    await store.create(pods, groupedPod("existing", "occupied"));
    await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "victim", namespace: "ns", uid: "victim" },
      spec: { nodeName: "full", priority: 1, containers: [{ name: "app", resources: { requests: { cpu: "1" } } }] },
      status: { phase: "Running" },
    });
    await store.create(pods, groupedPod("additional"));

    await reconcile();
    assert.deepEqual(preempted, [["victim"]]);
  } finally {
    await store.close();
  }
});
