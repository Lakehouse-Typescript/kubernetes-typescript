import assert from "node:assert/strict";
import test from "node:test";
import { ApiError, namespaceTerminating } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { StatefulSetController } from "../../../src/cluster/stateful-set-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Resources = { statefulSets: ResourceDefinition; pods: ResourceDefinition; claims: ResourceDefinition; revisions: ResourceDefinition };
type ControllerProbe = {
  run(signal: AbortSignal): Promise<void>;
  reconcile(signal: AbortSignal, resources: Resources, namespace?: string): Promise<void>;
  reconcileStatefulSet(set: KubernetesObject, pods: KubernetesObject[], claims: KubernetesObject[], revisions: KubernetesObject[], resources: Resources): Promise<void>;
};

function fixture(options: { resyncIntervalMs?: number; onError?: (error: unknown) => void } = {}) {
  const registry = new ResourceRegistry(undefined, { statefulSetRecreateStrategy: true, maxUnavailableStatefulSet: true });
  const store = new class extends MemoryObjectStore {
    override create(resource: ResourceDefinition, object: KubernetesObject) {
      return super.create(resource, { ...object, metadata: { ...object.metadata, uid: object.metadata.uid ?? `${resource.kind}-${object.metadata.name}` } });
    }
  }();
  const resources = {
    statefulSets: registry.getByPlural("statefulsets", "apps", "v1")!,
    pods: registry.getByPlural("pods", "", "v1")!,
    claims: registry.getByPlural("persistentvolumeclaims", "", "v1")!,
    revisions: registry.getByPlural("controllerrevisions", "apps", "v1")!,
  };
  const controller = new StatefulSetController(store, registry, options) as unknown as ControllerProbe;
  const statefulSet = (extra: Record<string, unknown> = {}, templateVolumes: unknown[] = []): KubernetesObject => ({
    apiVersion: "apps/v1", kind: "StatefulSet", metadata: { name: "web", namespace: "default", uid: "set-uid", generation: 1 },
    spec: {
      replicas: 1, serviceName: "web", selector: { matchLabels: { app: "web" } },
      updateStrategy: { type: "RollingUpdate", rollingUpdate: { partition: 0 } },
      template: { metadata: { labels: { app: "web" }, ownerReferences: [
        { apiVersion: "v1", kind: "ConfigMap", name: "template", uid: "template-uid", controller: false },
        { apiVersion: "apps/v1", kind: "ReplicaSet", name: "ignored", uid: "ignored-uid", controller: true },
      ] }, spec: { containers: [{ name: "app", image: "example:v1" }], ...(templateVolumes.length === 0 ? {} : { volumes: templateVolumes }) } },
      volumeClaimTemplates: [{ metadata: { name: "data" }, spec: { accessModes: ["ReadWriteOnce"] } }],
      persistentVolumeClaimRetentionPolicy: { whenScaled: "Delete", whenDeleted: "Delete" },
      ...extra,
    },
  });
  const pod = (name = "web-0", extra: Record<string, unknown> = {}): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: {
      name, namespace: "default", uid: name + "-uid", labels: {
        app: "web", "statefulset.kubernetes.io/pod-name": name,
        "apps.kubernetes.io/pod-index": name.slice(name.lastIndexOf("-") + 1),
      }, ownerReferences: [{ apiVersion: "apps/v1", kind: "StatefulSet", name: "web", uid: "set-uid", controller: true }],
      ...extra,
    }, spec: { hostname: name, subdomain: "web", containers: [{ name: "app", image: "example:v1" }] },
  });
  return { registry, store, resources, controller, statefulSet, pod };
}

test("StatefulSet startup tolerates missing resources and stops watchers on abort", async () => {
  const absent = fixture();
  try {
    const originalGet = absent.registry.getByPlural.bind(absent.registry);
    absent.registry.getByPlural = (plural, group, version) => plural === "pods" ? undefined : originalGet(plural, group, version);
    await absent.controller.run(new AbortController().signal);
  } finally {
    await absent.store.close();
  }

  const f = fixture({ resyncIntervalMs: 1 }), stop = new AbortController();
  try {
    const running = f.controller.run(stop.signal);
    await new Promise((resolve) => setTimeout(resolve, 15));
    stop.abort();
    await running;
  } finally {
    stop.abort();
    await f.store.close();
  }
});

test("top-level StatefulSet reconciliation isolates errors and retries conflicts", async () => {
  for (const [failure, shouldReport] of [[new Error("unexpected"), true], [namespaceTerminating("default"), false]] as const) {
    const errors: unknown[] = [], f = fixture({ onError: (error) => errors.push(error) });
    try {
      await f.store.create(f.resources.statefulSets, f.statefulSet());
      f.controller.reconcileStatefulSet = async () => { throw failure; };
      await f.controller.reconcile(new AbortController().signal, f.resources, "default");
      assert.deepEqual(errors, shouldReport ? [failure] : []);
    } finally {
      await f.store.close();
    }
  }

  const f = fixture();
  try {
    await f.store.create(f.resources.statefulSets, f.statefulSet());
    f.controller.reconcileStatefulSet = async () => { throw new ApiError("Conflict", "retry from fresh state"); };
    await assert.rejects(f.controller.reconcile(new AbortController().signal, f.resources, "default"), /retry from fresh state/);
  } finally {
    await f.store.close();
  }
});

test("StatefulSet validation rejects malformed selectors, policies, and rollout limits", async () => {
  const f = fixture();
  try {
    const base = f.statefulSet();
    const reconcileWithSpec = async (suffix: string, changes: Record<string, unknown>) => {
      const name = `web-${suffix}`;
      const object = await f.store.create(f.resources.statefulSets, {
        ...base,
        metadata: { ...base.metadata, name, uid: `set-${suffix}` },
        spec: { ...(base.spec ?? {}), ...changes },
      });
      await f.controller.reconcileStatefulSet(object, [], [], [], f.resources);
    };
    const invalid: Array<[Record<string, unknown>, string]> = [
      [{ replicas: "1" }, "replicas must be a non-negative integer"],
      [{ updateStrategy: { type: "RollingUpdate", rollingUpdate: { partition: -1 } } }, "partition must be a non-negative integer"],
      [{ ordinals: { start: -1 } }, "ordinals.start must be a non-negative integer"],
      [{ minReadySeconds: -1 }, "minReadySeconds must be a non-negative integer"],
      [{ selector: { matchLabels: { app: "web" }, matchExpressions: {} } }, "matchExpressions must be an array"],
      [{ selector: { matchLabels: {}, matchExpressions: [] } }, "selector must not be empty"],
      [{ selector: { matchLabels: { app: "other" } } }, "selector does not match its Pod template labels"],
      [{ selector: { matchLabels: { app: "web" }, matchExpressions: [{ key: "app" }] } }, "need a key and operator"],
      [{ selector: { matchLabels: { app: "web" }, matchExpressions: [{ key: "app", operator: "In", values: [1] }] } }, "values must be strings"],
      [{ selector: { matchLabels: { app: "web" }, matchExpressions: [{ key: "app", operator: "GreaterThan" }] } }, "unsupported StatefulSet selector operator"],
      [{ podManagementPolicy: "Sometimes" }, "podManagementPolicy must be OrderedReady or Parallel"],
      [{ updateStrategy: { type: "BlueGreen" } }, "unsupported StatefulSet update strategy"],
      [{ updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: true } } }, "maxUnavailable must be a number or percentage"],
      [{ updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: "half" } } }, "maxUnavailable must be a number or percentage"],
      [{ persistentVolumeClaimRetentionPolicy: { whenDeleted: "Keep" } }, "whenDeleted must be Retain or Delete"],
      [{ persistentVolumeClaimRetentionPolicy: { whenScaled: "Keep" } }, "whenScaled must be Retain or Delete"],
      [{ volumeClaimTemplates: {} }, "volumeClaimTemplates must be an array"],
      [{ volumeClaimTemplates: [null] }, "volumeClaimTemplates must be an array"],
    ];

    for (const [index, [changes, message]] of invalid.entries()) {
      await assert.rejects(
        reconcileWithSpec(String(index), changes),
        (error: unknown) => error instanceof Error && error.message.includes(message),
        message,
      );
    }

    await assert.doesNotReject(reconcileWithSpec("percentage", { replicas: 0, updateStrategy: {
      type: "RollingUpdate", rollingUpdate: { maxUnavailable: "50%" },
    } }));
  } finally {
    await f.store.close();
  }
});

test("StatefulSet selectors evaluate every expression operator against template labels", async () => {
  const cases: Array<{ key: string; operator: string; values?: string[]; matches: boolean }> = [
    { key: "app", operator: "In", values: ["web"], matches: true },
    { key: "app", operator: "In", values: ["other"], matches: false },
    { key: "app", operator: "NotIn", values: ["other"], matches: true },
    { key: "app", operator: "NotIn", values: ["web"], matches: false },
    { key: "app", operator: "Exists", matches: true },
    { key: "missing", operator: "Exists", matches: false },
    { key: "missing", operator: "DoesNotExist", matches: true },
    { key: "app", operator: "DoesNotExist", matches: false },
  ];

  for (const scenario of cases) {
    const f = fixture();
    try {
      const definition = f.statefulSet({ replicas: 0, volumeClaimTemplates: [] }, []);
      (definition.spec as Record<string, unknown>).selector = { matchExpressions: [{
        key: scenario.key, operator: scenario.operator, ...(scenario.values === undefined ? {} : { values: scenario.values }),
      }] };
      const set = await f.store.create(f.resources.statefulSets, definition);

      const reconcile = f.controller.reconcileStatefulSet(set, [], [], [], f.resources);
      if (scenario.matches) await assert.doesNotReject(reconcile);
      else await assert.rejects(reconcile, /selector does not match its Pod template labels/);
    } finally {
      await f.store.close();
    }
  }
});

test("revision and claim creation races adopt the concurrent objects", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet());
    const create = f.store.create.bind(f.store);
    let revisionRaced = false, claimRaced = false;
    f.store.create = async (resource, object) => {
      if (resource.kind === "ControllerRevision" && !revisionRaced) {
        revisionRaced = true;
        await create(resource, object);
        throw new ApiError("AlreadyExists", "revision was created concurrently");
      }
      if (resource.kind === "PersistentVolumeClaim" && !claimRaced) {
        claimRaced = true;
        await create(resource, object);
        throw new ApiError("AlreadyExists", "claim was created concurrently");
      }
      return create(resource, object);
    };

    await f.controller.reconcileStatefulSet(set, [], [], [], f.resources);

    assert.equal(revisionRaced, true);
    assert.equal(claimRaced, true);
    assert.equal((await f.store.get(f.resources.claims, "default", "data-web-0"))?.metadata.ownerReferences?.[0]?.uid, "set-uid");
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 1);
    assert.equal((await f.store.get(f.resources.statefulSets, "default", "web"))?.status?.collisionCount, 1);
  } finally {
    await f.store.close();
  }
});

test("a foreign Pod occupying the StatefulSet ordinal name is preserved and reported", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet());
    await f.store.create(f.resources.pods, { ...f.pod(), metadata: { ...f.pod().metadata, ownerReferences: [
      { apiVersion: "apps/v1", kind: "Deployment", name: "foreign", uid: "foreign-uid", controller: true },
    ] } });

    await assert.rejects(f.controller.reconcileStatefulSet(set, (await f.store.list(f.resources.pods, "default")).items,
      [], [], f.resources), /already in use/);
    assert.equal((await f.store.get(f.resources.pods, "default", "web-0"))?.metadata.ownerReferences?.[0]?.uid, "foreign-uid");
  } finally {
    await f.store.close();
  }
});

test("an already-owned Pod found after the snapshot prevents duplicate creation", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet());
    await f.store.create(f.resources.pods, f.pod());

    await f.controller.reconcileStatefulSet(set, [], [], [], f.resources);

    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 1);
  } finally {
    await f.store.close();
  }
});

test("recreated StatefulSets attach scaled PVCs to the scaled-out Pod", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet({ replicas: 0,
      updateStrategy: { type: "Recreate" }, persistentVolumeClaimRetentionPolicy: { whenScaled: "Delete", whenDeleted: "Retain" } }));
    const oldPod = await f.store.create(f.resources.pods, f.pod("web-0", { labels: {
      app: "web", "statefulset.kubernetes.io/pod-name": "web-0", "apps.kubernetes.io/pod-index": "0",
      "controller-revision-hash": "old",
    } }));
    await f.store.create(f.resources.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "data-web-0", namespace: "default", uid: "claim-uid",
    }, spec: { accessModes: ["ReadWriteOnce"] } });

    await f.controller.reconcileStatefulSet(set, [oldPod], [], [], f.resources);

    assert.equal(await f.store.get(f.resources.pods, "default", "web-0"), undefined);
    assert.equal((await f.store.get(f.resources.claims, "default", "data-web-0"))?.metadata.ownerReferences?.[0]?.uid, oldPod.metadata.uid);
  } finally {
    await f.store.close();
  }
});

test("StatefulSet Pod creation corrects a template claim volume and filters template owners", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet({}, [
      { name: "data", persistentVolumeClaim: { claimName: "incorrect" } },
    ]));

    await f.controller.reconcileStatefulSet(set, [], [], [], f.resources);

    const created = (await f.store.list(f.resources.pods, "default")).items[0];
    assert.equal((created?.spec?.volumes as Array<{ name: string; persistentVolumeClaim: { claimName: string } }>)[0]?.persistentVolumeClaim.claimName,
      "data-web-0");
    assert.deepEqual(created?.metadata.ownerReferences?.map((owner) => owner.kind), ["ConfigMap", "StatefulSet"]);
  } finally {
    await f.store.close();
  }
});

test("StatefulSet replaces Pods whose immutable claim volumes drift", async () => {
  for (const volumes of [[], [{ name: "data", persistentVolumeClaim: { claimName: "another-claim" } }]]) {
    const f = fixture();
    try {
      const set = await f.store.create(f.resources.statefulSets, f.statefulSet({ podManagementPolicy: "Parallel" }));
      const existing = await f.store.create(f.resources.pods, {
        ...f.pod("web-0", { uid: "drifted-pod-uid" }),
        spec: { ...f.pod().spec, volumes },
      });

      await f.controller.reconcileStatefulSet(set, [existing], [], [], f.resources);
      assert.equal(await f.store.get(f.resources.pods, "default", "web-0"), undefined);

      await f.controller.reconcileStatefulSet(set, [], [], [], f.resources);
      const replacement = await f.store.get(f.resources.pods, "default", "web-0");
      assert.notEqual(replacement?.metadata.uid, existing.metadata.uid);
      assert.deepEqual(replacement?.spec?.volumes,
        [{ name: "data", persistentVolumeClaim: { claimName: "data-web-0" } }]);
    } finally {
      await f.store.close();
    }
  }
});

test("StatefulSet waits for a finalizer before replacing a Pod with immutable volume drift", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet({ podManagementPolicy: "Parallel" }));
    const existing = await f.store.create(f.resources.pods, {
      ...f.pod("web-0", { finalizers: ["example.test/hold"] }),
      spec: { ...f.pod().spec, volumes: [] },
    });

    await f.controller.reconcileStatefulSet(set, [existing], [], [], f.resources);
    const terminating = await f.store.get(f.resources.pods, "default", "web-0");
    assert.ok(terminating?.metadata.deletionTimestamp);

    await f.controller.reconcileStatefulSet(set, [terminating!], [], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 1);

    await f.store.delete(f.resources.pods, "default", "web-0", terminating?.metadata.resourceVersion);
    await f.controller.reconcileStatefulSet(set, [], [], [], f.resources);
    assert.deepEqual((await f.store.get(f.resources.pods, "default", "web-0"))?.spec?.volumes,
      [{ name: "data", persistentVolumeClaim: { claimName: "data-web-0" } }]);
  } finally {
    await f.store.close();
  }
});

test("StatefulSet ignores Pods and claims with malformed or unrelated ordinal names", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet({ podManagementPolicy: "Parallel" }));
    const unrelatedPods = [f.pod("web-x"), f.pod("web-99999999999999999999"), f.pod("other-0")];
    const unrelatedClaims = ["data-web-x", "data-web-99999999999999999999", "other-web-0"].map((name) => ({
      apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name, namespace: "default" },
      spec: { accessModes: ["ReadWriteOnce"] },
    }));
    for (const object of unrelatedPods) await f.store.create(f.resources.pods, object);
    for (const object of unrelatedClaims) await f.store.create(f.resources.claims, object);

    await f.controller.reconcileStatefulSet(set, unrelatedPods, unrelatedClaims, [], f.resources);

    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 4);
    assert.ok(await f.store.get(f.resources.pods, "default", "web-0"));
    for (const claim of unrelatedClaims) assert.ok(await f.store.get(f.resources.claims, "default", claim.metadata.name));
  } finally {
    await f.store.close();
  }
});

test("StatefulSet applies defaults when optional spec and metadata fields are absent", async () => {
  const f = fixture();
  try {
    const definition = f.statefulSet({
      replicas: null,
      serviceName: undefined,
      minReadySeconds: null,
      revisionHistoryLimit: null,
      podManagementPolicy: null,
      updateStrategy: null,
      ordinals: null,
      persistentVolumeClaimRetentionPolicy: null,
      volumeClaimTemplates: undefined,
    });
    delete (definition.metadata as Record<string, unknown>).generation;
    const set = await f.store.create(f.resources.statefulSets, definition);

    await f.controller.reconcileStatefulSet(set, [], [], [], f.resources);

    const pod = await f.store.get(f.resources.pods, "default", "web-0");
    assert.equal(pod?.spec?.hostname, "web-0");
    assert.equal(pod?.spec?.subdomain, "");
    assert.equal(pod?.spec?.restartPolicy, "Always");
    assert.equal(pod?.spec?.serviceAccountName, "default");
    const current = await f.store.get(f.resources.statefulSets, "default", "web");
    assert.ok(current?.status?.observedGeneration === 1);
  } finally {
    await f.store.close();
  }
});

test("OrderedReady StatefulSets wait for a valid ready condition and minReadySeconds", async () => {
  const cases: Array<{ status: Record<string, unknown> | undefined; shouldCreateNext: boolean }> = [
    { status: undefined, shouldCreateNext: false },
    { status: { phase: "Pending", conditions: [] }, shouldCreateNext: false },
    { status: { phase: "Running", conditions: {} }, shouldCreateNext: false },
    { status: { phase: "Running", conditions: [{ type: "Ready", status: "False" }] }, shouldCreateNext: false },
    { status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] }, shouldCreateNext: false },
    { status: { phase: "Running", conditions: [{ type: "Ready", status: "True", lastTransitionTime: "invalid" }] }, shouldCreateNext: false },
    { status: { phase: "Running", conditions: [{ type: "Ready", status: "True", lastTransitionTime: "2026-12-22T00:00:00Z" }] }, shouldCreateNext: true },
  ];

  for (const [index, scenario] of cases.entries()) {
    const f = fixture();
    try {
      const set = await f.store.create(f.resources.statefulSets, f.statefulSet({ replicas: 2, minReadySeconds: 10,
        volumeClaimTemplates: [], updateStrategy: { type: "OnDelete" } }));
      const first = f.pod("web-0");
      if (scenario.status === undefined) delete first.status;
      else first.status = scenario.status;
      await f.store.create(f.resources.pods, first);

      await f.controller.reconcileStatefulSet(set, [first], [], [], f.resources);

      assert.equal(await f.store.get(f.resources.pods, "default", "web-1") !== undefined, scenario.shouldCreateNext,
        `readiness case ${index}`);
    } finally {
      await f.store.close();
    }
  }
});

test("Parallel StatefulSets leave already-terminating Pods for their current owners", async () => {
  for (const replicas of [0, 1]) {
    const f = fixture();
    try {
      const set = await f.store.create(f.resources.statefulSets, f.statefulSet({ replicas, podManagementPolicy: "Parallel",
        updateStrategy: { type: "OnDelete" } }));
      const terminating = await f.store.create(f.resources.pods, f.pod("web-0", { deletionTimestamp: "2026-12-01T00:00:00Z" }));

      await f.controller.reconcileStatefulSet(set, [terminating], [], [], f.resources);

      assert.equal((await f.store.get(f.resources.pods, "default", "web-0"))?.metadata.deletionTimestamp, "2026-12-01T00:00:00Z");
    } finally {
      await f.store.close();
    }
  }
});

test("Recreate status records old Pods that remain behind a finalizer", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet({ updateStrategy: { type: "Recreate" } }));
    const oldPod = await f.store.create(f.resources.pods, f.pod("web-0", { finalizers: ["example.test/hold"], labels: {
      app: "web", "statefulset.kubernetes.io/pod-name": "web-0", "apps.kubernetes.io/pod-index": "0",
      "controller-revision-hash": "old",
    } }));

    await f.controller.reconcileStatefulSet(set, [oldPod], [], [], f.resources);

    const updated = await f.store.get(f.resources.pods, "default", "web-0");
    assert.ok(updated?.metadata.deletionTimestamp);
    assert.equal(((await f.store.get(f.resources.statefulSets, "default", "web"))?.status?.conditions as Array<{ reason: string }>)[0]?.reason,
      "RecreateInProgress");
  } finally {
    await f.store.close();
  }
});

test("scaled-out StatefulSet Pods wait on finalizers and final deletion removes the StatefulSet", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.statefulSets, f.statefulSet({ replicas: 0 }));
    const heldPod = await f.store.create(f.resources.pods, f.pod("web-0", { finalizers: ["example.test/hold"] }));
    await f.controller.reconcileStatefulSet(set, [heldPod], [], [], f.resources);
    const deletingPod = await f.store.get(f.resources.pods, "default", "web-0");
    assert.ok(deletingPod?.metadata.deletionTimestamp);
    assert.equal(deletingPod?.metadata.deletionGracePeriodSeconds, 0);

    const latestSet = (await f.store.get(f.resources.statefulSets, "default", "web"))!;
    const deletingSet = await f.store.update(f.resources.statefulSets, { ...latestSet, metadata: {
      ...latestSet.metadata, deletionTimestamp: "2026-12-01T00:00:00Z", finalizers: ["apps.kubernetes.io/statefulset-pvc-retention"],
    } }, latestSet.metadata.resourceVersion);
    await f.controller.reconcileStatefulSet(deletingSet, [], [], [], f.resources);
    assert.equal(await f.store.get(f.resources.statefulSets, "default", "web"), undefined);
  } finally {
    await f.store.close();
  }
});
