import assert from "node:assert/strict";
import test from "node:test";
import { ApiError, namespaceTerminating } from "../../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DaemonSetController } from "../../../src/cluster/daemon-set-controller.js";
import { controllerPodTemplateHash } from "../../../src/cluster/workload-hash.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Resources = { daemonSets: ResourceDefinition; pods: ResourceDefinition; nodes: ResourceDefinition; revisions: ResourceDefinition };
type ControllerProbe = {
  run(signal: AbortSignal): Promise<void>;
  reconcile(resources: Resources, namespace?: string): Promise<void>;
  reconcileDaemonSet(set: KubernetesObject, pods: KubernetesObject[], nodes: KubernetesObject[], revisions: KubernetesObject[], resources: Resources): Promise<void>;
  deleteObject(object: KubernetesObject, resource: ResourceDefinition): Promise<void>;
  scheduleAvailabilityReconcile(context: { namespace: string; uid: string; minReadySeconds: number }, pods: KubernetesObject[]): void;
  availabilityTimers: Map<string, ReturnType<typeof setTimeout>>;
  queue: { request(namespace?: string): Promise<void> } | undefined;
  onError: (error: unknown) => void;
};

function fixture(options: { resyncIntervalMs?: number; onError?: (error: unknown) => void } = {}) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resources = {
    daemonSets: registry.getByPlural("daemonsets", "apps", "v1")!,
    pods: registry.getByPlural("pods")!,
    nodes: registry.getByPlural("nodes")!,
    revisions: registry.getByPlural("controllerrevisions", "apps", "v1")!,
  };
  const controller = new DaemonSetController(store, registry, options) as unknown as ControllerProbe;
  const daemonSet = (name = "agent", uid = name + "-uid", rollingUpdate: Record<string, unknown> = { maxUnavailable: 1 }, extra: Record<string, unknown> = {}): KubernetesObject => ({
    apiVersion: "apps/v1", kind: "DaemonSet", metadata: { name, namespace: "default", uid, generation: 1 },
    spec: {
      selector: { matchLabels: { app: name } }, updateStrategy: { type: "RollingUpdate", rollingUpdate },
      revisionHistoryLimit: 0,
      template: { metadata: { labels: { app: name }, ownerReferences: [
        { apiVersion: "v1", kind: "ConfigMap", name: "template", uid: "template-uid", controller: false },
        { apiVersion: "apps/v1", kind: "ReplicaSet", name: "ignored", uid: "ignored-uid", controller: true },
      ] }, spec: { containers: [{ name: "agent", image: "agent:v1" }] } },
      ...extra,
    },
  });
  const pod = (name: string, ownerName: string, ownerUid: string, options: {
    nodeName?: string; revision?: string; phase?: string; finalizers?: string[];
  } = {}): KubernetesObject => ({
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name + "-uid", labels: { app: ownerName,
      ...(options.revision === undefined ? {} : { "controller-revision-hash": options.revision }) },
      ownerReferences: [{ apiVersion: "apps/v1", kind: "DaemonSet", name: ownerName, uid: ownerUid, controller: true }],
      ...(options.finalizers === undefined ? {} : { finalizers: options.finalizers }) },
    spec: { ...(options.nodeName === undefined ? {} : { nodeName: options.nodeName }) },
    ...(options.phase === undefined ? {} : { status: { phase: options.phase } }),
  });
  const node = (name = "worker"): KubernetesObject => ({ apiVersion: "v1", kind: "Node", metadata: { name } });
  return { registry, store, resources, controller, daemonSet, pod, node };
}

test("the default DaemonSet error handler reports reconciliation errors", async () => {
  const f = fixture();
  const original = console.error;
  const logged: unknown[][] = [];
  console.error = (...values: unknown[]) => { logged.push(values); };
  try {
    const failure = new Error("reconciliation failed");
    f.controller.onError(failure);
    assert.deepEqual(logged, [["daemon set controller reconciliation failed", failure]]);
  } finally {
    console.error = original;
    await f.store.close();
  }
});

test("top-level reconciliation leaves dependents of missing DaemonSets to the garbage collector", async () => {
  const f = fixture();
  try {
    await f.store.create(f.resources.daemonSets, f.daemonSet("z-agent"));
    await f.store.create(f.resources.daemonSets, f.daemonSet("a-agent"));
    await f.store.create(f.resources.pods, f.pod("orphan-pod", "gone", "gone-uid"));
    await f.store.create(f.resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision", metadata: {
      name: "orphan-revision", namespace: "default", uid: "orphan-revision-uid",
      ownerReferences: [{ apiVersion: "apps/v1", kind: "DaemonSet", name: "gone", uid: "gone-uid", controller: true }],
    }, data: {}, revision: 1 });

    await f.controller.reconcile(f.resources, "default");

    assert.equal((await f.store.get(f.resources.pods, "default", "orphan-pod"))?.metadata.deletionTimestamp, undefined);
    assert.ok(await f.store.get(f.resources.revisions, "default", "orphan-revision"));
    assert.equal((await f.store.list(f.resources.daemonSets, "default")).items.length, 2);
  } finally {
    await f.store.close();
  }
});

test("terminating DaemonSets keep their dependents and Pod deletion waits for finalizers", async () => {
  const f = fixture();
  try {
    const set = { ...f.daemonSet(), metadata: { ...f.daemonSet().metadata,
      deletionTimestamp: "2026-12-01T00:00:00Z" } };
    const current = await f.store.create(f.resources.daemonSets, set);
    const heldPod = await f.store.create(f.resources.pods, f.pod("held", "agent", "agent-uid", { finalizers: ["example.test/hold"] }));
    await f.store.create(f.resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision", metadata: {
      name: "owned-revision", namespace: "default", uid: "revision-uid",
      ownerReferences: [{ apiVersion: "apps/v1", kind: "DaemonSet", name: "agent", uid: "agent-uid", controller: true }],
    }, data: {}, revision: 1 });

    await f.controller.reconcileDaemonSet(current, [heldPod], [], (await f.store.list(f.resources.revisions, "default")).items, f.resources);

    assert.equal((await f.store.get(f.resources.pods, "default", "held"))?.metadata.deletionTimestamp, undefined);
    assert.ok(await f.store.get(f.resources.revisions, "default", "owned-revision"));
    await f.controller.deleteObject(heldPod, f.resources.pods);
    const deletingPod = (await f.store.get(f.resources.pods, "default", "held"))!;
    assert.ok(deletingPod.metadata.deletionTimestamp);
    await f.controller.deleteObject(deletingPod, f.resources.pods);
    assert.ok(await f.store.get(f.resources.pods, "default", "held"));
  } finally {
    await f.store.close();
  }
});

test("terminating DaemonSets with an orphan-dependent finalizer wait before deleting dependents", async () => {
  const f = fixture();
  try {
    const base = f.daemonSet();
    const set = { ...base, metadata: { ...base.metadata, deletionTimestamp: "2026-12-01T00:00:00Z",
      finalizers: ["orphan"] } };
    const current = await f.store.create(f.resources.daemonSets, set);
    const owned = await f.store.create(f.resources.pods, f.pod("held", "agent", "agent-uid"));
    await f.controller.reconcileDaemonSet(current, [owned], [], [], f.resources);
    assert.ok(await f.store.get(f.resources.pods, "default", "held"));
  } finally { await f.store.close(); }
});

test("DaemonSet ownership checks leave orphan dependents untouched after a delete race", async (context) => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.daemonSets, f.daemonSet());
    const orphanPod = await f.store.create(f.resources.pods, { apiVersion: "v1", kind: "Pod", metadata: {
      name: "orphan", namespace: "default", uid: "orphan-uid", labels: { app: "agent" },
    }, spec: {} });
    const orphanRevision = await f.store.create(f.resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision",
      metadata: { name: "orphan-revision", namespace: "default", labels: { app: "agent" } }, data: {}, revision: 1 });
    const get = f.store.get.bind(f.store);
    let daemonSetReads = 0;
    context.mock.method(f.store, "get", async (resource: ResourceDefinition, namespace: string | undefined, name: string) => {
      if (resource.kind === "DaemonSet" && ++daemonSetReads > 1) return undefined;
      return get(resource, namespace, name);
    });
    await f.controller.reconcileDaemonSet(set, [orphanPod], [], [orphanRevision], f.resources);
    assert.equal(daemonSetReads, 3);
    assert.equal((await f.store.get(f.resources.pods, "default", "orphan"))?.metadata.ownerReferences, undefined);
    assert.equal((await f.store.get(f.resources.revisions, "default", "orphan-revision"))?.metadata.ownerReferences, undefined);
  } finally { await f.store.close(); context.mock.reset(); }
});

test("unassigned and terminal Pods are replaced while template owner references are filtered", async () => {
  const f = fixture();
  try {
    await f.store.create(f.resources.daemonSets, f.daemonSet());
    await f.store.create(f.resources.nodes, f.node());
    await f.store.create(f.resources.pods, f.pod("unassigned", "agent", "agent-uid"));
    await f.store.create(f.resources.pods, f.pod("finished", "agent", "agent-uid", { nodeName: "worker", phase: "Succeeded" }));

    await f.controller.reconcileDaemonSet((await f.store.get(f.resources.daemonSets, "default", "agent"))!,
      (await f.store.list(f.resources.pods, "default")).items, [f.node()], [], f.resources);
    await f.controller.reconcileDaemonSet((await f.store.get(f.resources.daemonSets, "default", "agent"))!,
      (await f.store.list(f.resources.pods, "default")).items, [f.node()],
      (await f.store.list(f.resources.revisions, "default")).items, f.resources);

    assert.equal(await f.store.get(f.resources.pods, "default", "unassigned"), undefined);
    assert.equal(await f.store.get(f.resources.pods, "default", "finished"), undefined);
    const created = (await f.store.list(f.resources.pods, "default")).items;
    assert.equal(created.length, 1);
    assert.equal(created[0]?.spec?.nodeName, "worker");
    assert.deepEqual(created[0]?.metadata.ownerReferences?.map((owner) => owner.kind), ["ConfigMap", "DaemonSet"]);
  } finally {
    await f.store.close();
  }
});

test("rolling updates create a surge Pod before deleting an old revision", async () => {
  const f = fixture();
  try {
    const set = f.daemonSet("agent", "agent-uid", { maxSurge: 1, maxUnavailable: 0 });
    await f.store.create(f.resources.daemonSets, set);
    await f.store.create(f.resources.nodes, f.node());
    await f.store.create(f.resources.pods, f.pod("old-pod", "agent", "agent-uid", { nodeName: "worker", revision: "old" }));

    await f.controller.reconcileDaemonSet((await f.store.get(f.resources.daemonSets, "default", "agent"))!,
      (await f.store.list(f.resources.pods, "default")).items, [f.node()], [], f.resources);

    const pods = (await f.store.list(f.resources.pods, "default")).items;
    assert.equal(pods.length, 2);
    assert.ok(pods.some((item) => item.metadata.name === "old-pod"));
    assert.ok(pods.some((item) => item.metadata.name !== "old-pod" && item.spec?.nodeName === "worker"));
  } finally {
    await f.store.close();
  }
});

test("revision collision occupants are adopted and obsolete history is pruned", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.daemonSets, f.daemonSet());
    await f.controller.reconcileDaemonSet(set, [], [], [], f.resources);
    const original = (await f.store.list(f.resources.revisions, "default")).items[0]!;
    await f.store.update(f.resources.revisions, { ...original, metadata: {
      ...original.metadata, ownerReferences: [],
    } }, original.metadata.resourceVersion);
    const old = await f.store.create(f.resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision", metadata: {
      name: "old-revision", namespace: "default", uid: "old-revision-uid", labels: { app: "agent" },
      ownerReferences: [{ apiVersion: "apps/v1", kind: "DaemonSet", name: "agent", uid: "agent-uid", controller: true }],
    }, data: { old: true }, revision: 1 });

    await f.controller.reconcileDaemonSet((await f.store.get(f.resources.daemonSets, "default", "agent"))!, [], [], [], f.resources);
    assert.equal((await f.store.get(f.resources.revisions, "default", original.metadata.name!))?.metadata.ownerReferences?.[0]?.uid, "agent-uid");
    await f.controller.reconcileDaemonSet((await f.store.get(f.resources.daemonSets, "default", "agent"))!, [], [],
      (await f.store.list(f.resources.revisions, "default")).items, f.resources);

    assert.equal((await f.store.get(f.resources.revisions, "default", original.metadata.name!))?.metadata.ownerReferences?.[0]?.uid, "agent-uid");
    assert.equal(await f.store.get(f.resources.revisions, "default", old.metadata.name!), undefined);
  } finally {
    await f.store.close();
  }
});

test("availability timers enqueue reconciliation when a Pod reaches its ready threshold", async () => {
  const f = fixture();
  try {
    const requested: string[] = [];
    f.controller.queue = { request: async (namespace) => { requested.push(namespace ?? ""); } };
    f.controller.scheduleAvailabilityReconcile({ namespace: "default", uid: "agent-uid", minReadySeconds: 1 }, [{
      apiVersion: "v1", kind: "Pod", metadata: { name: "ready", namespace: "default" },
      status: { conditions: [{ type: "Ready", status: "True", lastTransitionTime: new Date().toISOString() }] },
    }]);
    const deadline = Date.now() + 4_000;
    while (requested.length === 0 && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 10));
    assert.deepEqual(requested, ["default"]);
    assert.equal(f.controller.availabilityTimers.size, 0);

    const noTransition = { apiVersion: "v1", kind: "Pod", metadata: { name: "ready-no-transition", namespace: "default" },
      status: { conditions: [null, { type: "Ready", status: "False" }, { type: "Ready", status: "True" }] } } as KubernetesObject;
    const alreadyAvailable = { apiVersion: "v1", kind: "Pod", metadata: { name: "already-available", namespace: "default" },
      status: { conditions: [{ type: "Ready", status: "True", lastTransitionTime: new Date(Date.now() - 120_000).toISOString() }] } };
    const delayed = { namespace: "default", uid: "agent-uid", minReadySeconds: 60 };
    f.controller.scheduleAvailabilityReconcile(delayed, [noTransition, alreadyAvailable]);
    assert.equal(f.controller.availabilityTimers.size, 1);
    f.controller.scheduleAvailabilityReconcile(delayed, [noTransition]);
    assert.equal(f.controller.availabilityTimers.size, 1);
    f.controller.scheduleAvailabilityReconcile({ ...delayed, minReadySeconds: 0 }, [noTransition]);
    assert.equal(f.controller.availabilityTimers.size, 0);
  } finally {
    for (const timer of f.controller.availabilityTimers.values()) clearTimeout(timer);
    await f.store.close();
  }
});

test("startup tolerates missing resources and clears resync timers on abort", async () => {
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
    f.controller.availabilityTimers.set("pending", setTimeout(() => {}, 60_000));
    const running = f.controller.run(stop.signal);
    await new Promise((resolve) => setTimeout(resolve, 15));
    stop.abort();
    await running;
    assert.equal(f.controller.availabilityTimers.size, 0);
  } finally {
    stop.abort();
    await f.store.close();
  }
});

test("colliding hash names retain their prior owner and advance the collision count", async () => {
  const f = fixture();
  try {
    const set = f.daemonSet();
    const hash = controllerPodTemplateHash(set.spec?.template as Record<string, unknown>, undefined);
    await f.store.create(f.resources.daemonSets, set);
    await f.store.create(f.resources.revisions, { apiVersion: "apps/v1", kind: "ControllerRevision", metadata: {
      name: "agent-" + hash, namespace: "default", labels: { app: "other" },
    }, data: { different: true }, revision: 1 });

    await f.controller.reconcile(f.resources, "default");

    assert.equal((await f.store.get(f.resources.daemonSets, "default", "agent"))?.status?.collisionCount, 1);
    assert.equal((await f.store.list(f.resources.revisions, "default")).items.length, 2);
  } finally {
    await f.store.close();
  }
});

test("DaemonSet reconciliation isolates ordinary errors and skips terminating namespaces", async () => {
  for (const [failure, expectReported] of [[new Error("unexpected"), true], [namespaceTerminating("default"), false]] as const) {
    const errors: unknown[] = [], f = fixture({ onError: (error) => errors.push(error) });
    try {
      await f.store.create(f.resources.daemonSets, f.daemonSet());
      f.controller.reconcileDaemonSet = async () => { throw failure; };
      await f.controller.reconcile(f.resources, "default");
      assert.deepEqual(errors, expectReported ? [failure] : []);
    } finally {
      await f.store.close();
    }
  }

  const f = fixture();
  try {
    await f.store.create(f.resources.daemonSets, f.daemonSet());
    f.controller.reconcileDaemonSet = async () => { throw new ApiError("Conflict", "retry from a fresh snapshot"); };
    await assert.rejects(f.controller.reconcile(f.resources, "default"), /retry from a fresh snapshot/);
  } finally {
    await f.store.close();
  }
});

test("existing revisions preserve collision counts and changed templates reuse the count", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.daemonSets, f.daemonSet());
    await f.controller.reconcileDaemonSet(set, [], [], [], f.resources);
    await f.controller.reconcileDaemonSet((await f.store.get(f.resources.daemonSets, "default", "agent"))!, [], [], [], f.resources);
    const revision = (await f.store.list(f.resources.revisions, "default")).items[0]!;
    let current = (await f.store.get(f.resources.daemonSets, "default", "agent"))!;
    current = await f.store.update(f.resources.daemonSets, { ...current, status: { collisionCount: 7 } }, current.metadata.resourceVersion);

    await f.controller.reconcileDaemonSet(current, [], [], [revision], f.resources);
    current = (await f.store.get(f.resources.daemonSets, "default", "agent"))!;
    const spec = structuredClone(current.spec!);
    (spec.template as { spec: { containers: Array<{ image: string }> } }).spec.containers[0]!.image = "agent:v2";
    current = await f.store.update(f.resources.daemonSets, { ...current, spec }, current.metadata.resourceVersion);
    await f.controller.reconcileDaemonSet(current, [], [], [], f.resources);

    assert.equal((await f.store.get(f.resources.daemonSets, "default", "agent"))?.status?.collisionCount, 7);
    assert.equal((await f.store.list(f.resources.revisions, "default")).items.length, 2);
  } finally {
    await f.store.close();
  }
});

test("DaemonSet revisions accept legacy hash labels and use revision-name hashes as a fallback", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.daemonSets, f.daemonSet());
    await f.controller.reconcileDaemonSet(set, [], [], [], f.resources);
    let current = (await f.store.get(f.resources.daemonSets, "default", "agent"))!;
    let revision = (await f.store.list(f.resources.revisions, "default")).items[0]!;
    const hash = controllerPodTemplateHash(set.spec?.template as Record<string, unknown>, undefined);
    revision = await f.store.update(f.resources.revisions, { ...revision, revision: "invalid" as unknown as number,
      metadata: { ...revision.metadata, labels: { app: "agent", "controller.kubernetes.io/hash": hash } } }, revision.metadata.resourceVersion);
    await f.controller.reconcileDaemonSet(current, [], [], [revision], f.resources);

    current = (await f.store.get(f.resources.daemonSets, "default", "agent"))!;
    revision = (await f.store.get(f.resources.revisions, "default", revision.metadata.name!))!;
    revision = await f.store.update(f.resources.revisions, { ...revision, metadata: { ...revision.metadata,
      labels: { app: "agent" } } }, revision.metadata.resourceVersion);
    await f.controller.reconcileDaemonSet(current, [], [], [revision], f.resources);
    assert.equal((await f.store.list(f.resources.revisions, "default")).items.length, 1);
  } finally { await f.store.close(); }
});

test("DaemonSet revision allocation propagates errors and stops after repeated collisions", async () => {
  for (const [failure, expected] of [[new Error("revision store unavailable"), /revision store unavailable/],
    [new ApiError("AlreadyExists", "repeated collision"), /could not allocate a ControllerRevision/] ] as const) {
    const f = fixture();
    try {
      const set = await f.store.create(f.resources.daemonSets, f.daemonSet());
      const create = f.store.create.bind(f.store);
      f.store.create = async (resource, object) => {
        if (resource.kind === "ControllerRevision") throw failure;
        return create(resource, object);
      };
      await assert.rejects(f.controller.reconcileDaemonSet(set, [], [], [], f.resources), expected);
    } finally { await f.store.close(); }
  }
});

test("Pod creation stops cleanly for a terminating namespace and rethrows other failures", async () => {
  for (const [failure, shouldReject] of [[namespaceTerminating("default"), false], [new Error("create failed"), true]] as const) {
    const f = fixture();
    try {
      await f.store.create(f.resources.daemonSets, f.daemonSet());
      await f.store.create(f.resources.nodes, f.node());
      const create = f.store.create.bind(f.store);
      f.store.create = async (resource, object) => {
        if (resource.kind === "Pod") throw failure;
        return create(resource, object);
      };
      const set = (await f.store.get(f.resources.daemonSets, "default", "agent"))!;
      const reconcile = () => f.controller.reconcileDaemonSet(set, [], [f.node()], [], f.resources);
      if (shouldReject) await assert.rejects(reconcile(), /create failed/);
      else await reconcile();
      assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 0);
    } finally {
      await f.store.close();
    }
  }
});

test("DaemonSet reconciliation rejects invalid context and selector shapes", async () => {
  const f = fixture();
  try {
    const reconcileStored = async (set: KubernetesObject, expected: RegExp) => {
      const saved = await f.store.create(f.resources.daemonSets, set);
      await assert.rejects(f.controller.reconcileDaemonSet(saved, [], [], [], f.resources), expected);
    };
    const base = f.daemonSet("missing-uid");
    await reconcileStored({ ...base, metadata: { ...base.metadata, uid: undefined } }, /name, namespace, and UID/);
    await reconcileStored({ ...f.daemonSet("incomplete"), spec: {} }, /incomplete spec/);

    const mismatch = f.daemonSet("mismatch");
    (mismatch.spec!.selector as { matchLabels: Record<string, string> }).matchLabels.app = "other";
    await reconcileStored(mismatch, /selector does not match/);

    const empty = f.daemonSet("empty");
    empty.spec!.selector = {};
    await reconcileStored(empty, /selector must not be empty/);

    const invalidExpression = f.daemonSet("invalid-expression");
    invalidExpression.spec!.selector = { matchExpressions: [{ key: "app", operator: "Other", values: [] }] };
    await reconcileStored(invalidExpression, /selector does not match/);
    const missingKey = f.daemonSet("missing-key");
    missingKey.spec!.selector = { matchExpressions: [{ operator: "In", values: ["agent"] }] };
    await reconcileStored(missingKey, /selector does not match/);
    const expressionOnly = f.daemonSet("expression-only");
    expressionOnly.spec!.selector = { matchLabels: {},
      matchExpressions: [{ key: "app", operator: "In", values: ["expression-only"] }] };
    const expressionSet = await f.store.create(f.resources.daemonSets, expressionOnly);
    await f.controller.reconcileDaemonSet(expressionSet, [], [], [], f.resources);

    const stored = await f.store.create(f.resources.daemonSets, f.daemonSet("identity"));
    await f.controller.reconcileDaemonSet({ ...stored,
      metadata: { ...stored.metadata, name: undefined } }, [], [], [], f.resources);
    await f.controller.reconcileDaemonSet({ ...stored,
      metadata: { ...stored.metadata, uid: "different-uid" } }, [], [], [], f.resources);
    await f.controller.deleteObject({ apiVersion: "v1", kind: "Pod", metadata: {} }, f.resources.pods);
    await f.controller.deleteObject({ apiVersion: "v1", kind: "Pod", metadata: { namespace: "default" } }, f.resources.pods);
    const foreignPod = f.pod("foreign", "identity", "identity-uid");
    foreignPod.metadata.namespace = "other";
    await f.controller.reconcileDaemonSet(stored, [foreignPod], [], [{ apiVersion: "apps/v1", kind: "ControllerRevision",
      metadata: { name: "foreign-revision", namespace: "other", ownerReferences: [
        { apiVersion: "apps/v1", kind: "DaemonSet", name: "identity", uid: "identity-uid", controller: true },
      ] }, data: {}, revision: 1 }], f.resources);
  } finally { await f.store.close(); }
});

test("DaemonSet node affinity checks empty terms, fields, and numeric requirements", async () => {
  const f = fixture();
  try {
    const set = f.daemonSet();
    const template = set.spec!.template as KubernetesObject;
    const podSpec = template.spec as Record<string, unknown>;
    (template.metadata as Record<string, unknown>).annotations = { "example.test/pod-template": "annotated" };
    podSpec.affinity = { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: "invalid" } } };
    const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "worker", labels: { rank: "7" } } };
    let current = await f.store.create(f.resources.daemonSets, set);
    await f.controller.reconcileDaemonSet(current, [], [node], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 0);

    current = (await f.store.get(f.resources.daemonSets, "default", "agent"))!;
    podSpec.affinity = { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [] } } };
    current = await f.store.update(f.resources.daemonSets, { ...current, spec: set.spec }, current.metadata.resourceVersion);
    const unnamedNode: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: {} };
    await f.controller.reconcileDaemonSet(current, [], [node, unnamedNode], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 0);

    current = (await f.store.get(f.resources.daemonSets, "default", "agent"))!;
    podSpec.affinity = { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [
      null,
      {},
      { matchFields: [{ key: "metadata.uid", operator: "In", values: ["worker"] }] },
      { matchExpressions: [{ key: "rank", operator: "Gt", values: ["5", "6"] }] },
      { matchExpressions: [{ key: "rank", operator: "Gt", values: ["9"] }] },
      { matchExpressions: [{ key: "rank", operator: "Lt", values: ["5"] }] },
      { matchExpressions: [{ key: "rank", operator: "Other", values: [] }] },
      { matchExpressions: [{ key: "rank", operator: "NotIn", values: ["7"] }] },
      { matchExpressions: [{ operator: "In", values: ["worker"] }] },
      { matchExpressions: [{ key: "rank", operator: "In", values: "worker" }] },
      { matchExpressions: [{ key: "rank", operator: "Gt", values: ["5"] },
        { key: "rank", operator: "Lt", values: ["10"] },
        { key: "missing", operator: "NotIn", values: ["x"] },
        { key: "rank", operator: "NotIn", values: ["0"] },
        { key: "rank", operator: "Exists" },
        { key: "missing", operator: "DoesNotExist" }],
        matchFields: [{ key: "metadata.name", operator: "In", values: ["worker"] }] },
    ] } } };
    current = await f.store.update(f.resources.daemonSets, { ...current, spec: set.spec }, current.metadata.resourceVersion);
    await f.controller.reconcileDaemonSet(current, [], [node], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 1);
    assert.equal((await f.store.list(f.resources.pods, "default")).items[0]?.spec?.nodeName, "worker");
  } finally { await f.store.close(); }
});

test("DaemonSet defaults replace matching tolerations and add host-network tolerance", async () => {
  const f = fixture();
  try {
    const set = f.daemonSet();
    const template = set.spec!.template as KubernetesObject;
    const podSpec = template.spec as Record<string, unknown>;
    podSpec.hostNetwork = true;
    podSpec.serviceAccount = "legacy-agent";
    (template.metadata as Record<string, unknown>).annotations = { "example.test/pod-template": "annotated" };
    set.metadata.annotations = { "example.test/source": "template" };
    podSpec.tolerations = [
      null,
      { key: "node.kubernetes.io/not-ready", effect: "NoExecute", operator: "Equal", value: "old" },
      { key: "custom.example/test", effect: "NoSchedule", operator: "Exists" },
    ];
    const current = await f.store.create(f.resources.daemonSets, set);
    const node = { ...f.node(), spec: { taints: [null, { key: "node.kubernetes.io/not-ready", effect: "NoExecute" },
      { key: "custom.example/test", effect: "NoSchedule" }] } };
    await f.controller.reconcileDaemonSet(current, [], [node], [], f.resources);
    const created = (await f.store.list(f.resources.pods, "default")).items[0];
    const tolerations = created?.spec?.tolerations as Array<Record<string, unknown>> | undefined;
    assert.ok(tolerations?.some((item) => item.key === "node.kubernetes.io/not-ready" && item.operator === "Exists"));
    assert.ok(tolerations?.some((item) => item.key === "node.kubernetes.io/network-unavailable"));
    assert.ok(tolerations?.some((item) => item.key === "custom.example/test"));
    assert.equal(tolerations?.some((item) => item === null), false);
    assert.equal(created?.spec?.serviceAccountName, "legacy-agent");
    assert.equal((created?.metadata.annotations as Record<string, string>)?.["example.test/pod-template"], "annotated");
  } finally { await f.store.close(); }
});

test("DaemonSet releases the last controller reference when a Pod stops matching", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.daemonSets, f.daemonSet());
    const stale = await f.store.create(f.resources.pods, { apiVersion: "v1", kind: "Pod", metadata: {
      name: "stale", namespace: "default", uid: "stale-uid", labels: { app: "other" }, ownerReferences: [
        { apiVersion: "apps/v1", kind: "DaemonSet", name: "agent", uid: "agent-uid", controller: true },
      ],
    }, spec: { nodeName: "worker" } });
    await f.controller.reconcileDaemonSet(set, [stale], [], [], f.resources);
    assert.equal((await f.store.get(f.resources.pods, "default", "stale"))?.metadata.ownerReferences, undefined);
  } finally { await f.store.close(); }
});

test("DaemonSet placement honors explicit node names and parses rollout percentages", async () => {
  const f = fixture();
  try {
    const named = f.daemonSet("named-node");
    const namedTemplate = named.spec!.template as KubernetesObject;
    (namedTemplate.spec as Record<string, unknown>).nodeName = "other";
    let current = await f.store.create(f.resources.daemonSets, named);
    const worker = f.node("worker");
    await f.controller.reconcileDaemonSet(current, [], [worker], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 0);
    current = (await f.store.get(f.resources.daemonSets, "default", "named-node"))!;
    (namedTemplate.spec as Record<string, unknown>).nodeName = "worker";
    current = await f.store.update(f.resources.daemonSets, { ...current, spec: named.spec }, current.metadata.resourceVersion);
    await f.controller.reconcileDaemonSet(current, [], [worker], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 1);

    const percent = f.daemonSet("percent", "percent-uid", { maxUnavailable: "50%", maxSurge: "25%" });
    current = await f.store.create(f.resources.daemonSets, percent);
    await f.controller.reconcileDaemonSet(current, [], [f.node("a"), f.node("b"), f.node("c"), f.node("d")], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 5);

    const invalid = f.daemonSet("invalid-bounds", "invalid-bounds-uid", { maxUnavailable: "half", maxSurge: "bad" });
    current = await f.store.create(f.resources.daemonSets, invalid);
    await f.controller.reconcileDaemonSet(current, [], [f.node("one")], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 6);
  } finally { await f.store.close(); }
});

test("OnDelete DaemonSet creation stops cleanly for a terminating namespace", async () => {
  const f = fixture();
  try {
    const set = f.daemonSet();
    set.spec!.updateStrategy = { type: "OnDelete" };
    const current = await f.store.create(f.resources.daemonSets, set);
    const node = await f.store.create(f.resources.nodes, f.node());
    const create = f.store.create.bind(f.store);
    f.store.create = async (resource, object) => {
      if (resource.kind === "Pod") throw namespaceTerminating("default");
      return create(resource, object);
    };
    await f.controller.reconcileDaemonSet(current, [], [node], [], f.resources);
    assert.equal((await f.store.list(f.resources.pods, "default")).items.length, 0);
  } finally { await f.store.close(); }
});

test("DaemonSet creates Pods from a template without metadata and preserves explicit policy", async () => {
  const f = fixture();
  try {
    const set = f.daemonSet("metadata-less", "metadata-less-uid");
    set.spec!.selector = { matchExpressions: [{ key: "app", operator: "DoesNotExist" }] };
    const template = set.spec!.template as KubernetesObject;
    delete (template as Record<string, unknown>).metadata;
    (template.spec as Record<string, unknown>).restartPolicy = "Never";
    set.status = { conditions: [{ type: "Custom", status: "True" }] };
    const current = await f.store.create(f.resources.daemonSets, set);
    await f.controller.reconcileDaemonSet(current, [], [f.node("worker")], [], f.resources);
    const created = (await f.store.list(f.resources.pods, "default")).items[0];
    assert.equal(created?.spec?.restartPolicy, "Never");
    assert.equal(created?.spec?.nodeName, "worker");
    assert.deepEqual((await f.store.get(f.resources.daemonSets, "default", "metadata-less"))?.status?.conditions,
      [{ type: "Custom", status: "True" }]);
  } finally { await f.store.close(); }
});

test("DaemonSet deletes dependents assigned to a node that has disappeared", async () => {
  const f = fixture();
  try {
    const set = await f.store.create(f.resources.daemonSets, f.daemonSet());
    const orphaned = await f.store.create(f.resources.pods, f.pod("orphaned", "agent", "agent-uid", { nodeName: "gone" }));
    await f.controller.reconcileDaemonSet(set, [orphaned], [], [], f.resources);
    assert.equal(await f.store.get(f.resources.pods, "default", "orphaned"), undefined);
  } finally { await f.store.close(); }
});

test("DaemonSet waits on terminating Pods and counts them while deciding whether to surge", async () => {
  for (const maxSurge of [0, 1]) {
    const f = fixture();
    try {
      const setObject = f.daemonSet("terminating-pod", "terminating-pod-uid", { maxUnavailable: 1, maxSurge });
      const set = await f.store.create(f.resources.daemonSets, setObject);
      const old = await f.store.create(f.resources.pods, { apiVersion: "v1", kind: "Pod", metadata: {
        name: "terminating", namespace: "default", uid: "terminating-uid", deletionTimestamp: "2026-12-01T00:00:00Z",
        labels: { app: "terminating-pod", "controller-revision-hash": "old" }, ownerReferences: [
          { apiVersion: "apps/v1", kind: "DaemonSet", name: "terminating-pod", uid: "terminating-pod-uid", controller: true },
        ],
      }, spec: { nodeName: "worker" } });
      await f.controller.reconcileDaemonSet(set, [old], [f.node("worker")], [], f.resources);
      assert.equal((await f.store.list(f.resources.pods, "default")).items.length, maxSurge === 0 ? 1 : 2);
    } finally { await f.store.close(); }
  }
});

test("DaemonSet deletion respects custom handlers and replacement Pod identities", async () => {
  const f = fixture();
  try {
    let delegated = 0;
    const custom = new DaemonSetController(f.store, f.registry, { deletePod: async () => { delegated++; } }) as unknown as ControllerProbe;
    const current = await f.store.create(f.resources.daemonSets, f.daemonSet());
    const held = await f.store.create(f.resources.pods, f.pod("held", "agent", "agent-uid", { nodeName: "gone" }));
    await custom.reconcileDaemonSet(current, [held], [], [], f.resources);
    assert.equal(delegated, 1);
    assert.ok(await f.store.get(f.resources.pods, "default", "held"));

    const staleSet = await f.store.create(f.resources.daemonSets, f.daemonSet("stale", "stale-set-uid"));
    const replacement = await f.store.create(f.resources.pods, f.pod("same-name", "stale", "stale-set-uid", { nodeName: "gone" }));
    const oldIdentity = { ...replacement, metadata: { ...replacement.metadata, uid: "old-pod-uid" } };
    await f.controller.reconcileDaemonSet(staleSet, [oldIdentity], [], [], f.resources);
    assert.equal((await f.store.get(f.resources.pods, "default", "same-name"))?.metadata.uid, replacement.metadata.uid);
  } finally { await f.store.close(); }
});
