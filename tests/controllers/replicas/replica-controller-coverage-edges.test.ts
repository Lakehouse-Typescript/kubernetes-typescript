import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ReplicaController, sortPodsForDeletion } from "../../../src/cluster/replica-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const replicaSets = registry.getByPlural("replicasets", "apps", "v1")!;
const replicationControllers = registry.getByPlural("replicationcontrollers", "", "v1")!;

function replicaSet(spec: Record<string, unknown> = {
  replicas: 0,
  selector: { matchLabels: { app: "web" } },
  template: {
    metadata: { labels: { app: "web" } },
    spec: { containers: [{ name: "web", image: "web" }] },
  },
}): KubernetesObject {
  return {
    apiVersion: "apps/v1",
    kind: "ReplicaSet",
    metadata: { name: "web", namespace: "ns", uid: "web" },
    spec,
  };
}

async function reconcile(store: MemoryObjectStore, controller: ReplicaController): Promise<void> {
  await (controller as unknown as { reconcile(namespace: string): Promise<void> }).reconcile("ns");
}

function pod(name: string, transitionTime?: string, nodeName: unknown = "node"): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: {
      name,
      uid: name,
      namespace: "ns",
      creationTimestamp: "2026-12-16T11:00:00Z",
    },
    spec: { nodeName },
    status: {
      phase: "Running",
      conditions: [{ type: "Ready", status: "True", ...(transitionTime === undefined ? {} : { lastTransitionTime: transitionTime }) }],
    },
  };
}

test("ReplicaSet context and selector validation reject malformed inputs", async () => {
  const malformed = [
    ["missing spec", undefined, /spec\.template is required/],
    ["missing template", { replicas: 0 }, /spec\.template is required/],
    ["missing Pod template spec", { replicas: 0, selector: { matchLabels: { app: "web" } }, template: { metadata: { labels: { app: "web" } } } }, /template\.spec is required/],
    ["invalid replica count", { ...replicaSet().spec, replicas: -1 }, /replicas must be a non-negative integer/],
    ["invalid minimum ready time", { ...replicaSet().spec, minReadySeconds: "1" }, /minReadySeconds must be a non-negative integer/],
    ["missing selector", { ...replicaSet().spec, selector: undefined }, /spec\.selector is required/],
    ["non-object selector", { ...replicaSet().spec, selector: null }, /spec\.selector is required/],
    ["non-string label value", { ...replicaSet().spec, selector: { matchLabels: { app: 1 } } }, /matchLabels\.app must be a string/],
    ["non-object labels", { ...replicaSet().spec, selector: { matchLabels: 1 } }, /selector\.matchLabels must be an object/],
    ["non-array expressions", { ...replicaSet().spec, selector: { matchLabels: { app: "web" }, matchExpressions: "bad" } }, /matchExpressions must be an array/],
    ["expression without a key", { ...replicaSet().spec, selector: { matchExpressions: [{ operator: "Exists" }] } }, /need a key and operator/],
    ["non-string expression value", { ...replicaSet().spec, selector: { matchExpressions: [{ key: "app", operator: "In", values: [1] }] } }, /values must be strings/],
    ["empty In expression", { ...replicaSet().spec, selector: { matchExpressions: [{ key: "app", operator: "In" }] } }, /In requires values/],
    ["values on Exists expression", { ...replicaSet().spec, selector: { matchExpressions: [{ key: "app", operator: "Exists", values: ["web"] }] } }, /Exists does not accept values/],
    ["unsupported expression operator", { ...replicaSet().spec, selector: { matchExpressions: [{ key: "app", operator: "GreaterThan" }] } }, /unsupported selector expression operator/],
    ["empty selector", { ...replicaSet().spec, selector: { matchLabels: {}, matchExpressions: [] } }, /must contain a label or expression/],
    ["template labels do not match", { ...replicaSet().spec, template: { metadata: { labels: { app: "other" } }, spec: {} } }, /selector does not match/],
  ] as const;

  for (const [name, spec, expected] of malformed) {
    const store = new MemoryObjectStore();
    const errors: unknown[] = [];
    const current = spec === undefined ? replicaSet() : replicaSet(spec as Record<string, unknown>);
    if (name === "missing spec") current.spec = undefined;
    await store.create(replicaSets, current);
    await reconcile(store, new ReplicaController(store, registry, { onError: (error) => errors.push(error) }));
    assert.equal(errors.length, 1, name);
    assert.match(String(errors[0]), expected, name);
    await store.close();
  }

  const store = new MemoryObjectStore();
  const errors: unknown[] = [];
  const missingUid = replicaSet();
  delete missingUid.metadata.uid;
  await store.create(replicaSets, missingUid);
  await reconcile(store, new ReplicaController(store, registry, { onError: (error) => errors.push(error) }));
  assert.match(String(errors[0]), /metadata\.name, metadata\.namespace, and metadata\.uid/);
  await store.close();
});

test("ReplicaSet match expressions accept and reject each supported operator", async () => {
  const cases = [
    ["In", { feature: "on" }, true],
    ["In", {}, false],
    ["NotIn", { feature: "on" }, true],
    ["NotIn", { feature: "off" }, false],
    ["NotIn", {}, true],
    ["Exists", { feature: "on" }, true],
    ["Exists", {}, false],
    ["DoesNotExist", {}, true],
    ["DoesNotExist", { feature: "on" }, false],
  ] as const;

  for (const [operator, labels, matches] of cases) {
    const store = new MemoryObjectStore();
    const errors: unknown[] = [];
    const values = operator === "In" || operator === "NotIn" ? [operator === "In" ? "on" : "off"] : undefined;
    const current = replicaSet({
      replicas: 0,
      selector: { matchExpressions: [{ key: "feature", operator, ...(values === undefined ? {} : { values }) }] },
      template: { metadata: { labels }, spec: {} },
    });
    await store.create(replicaSets, current);
    await reconcile(store, new ReplicaController(store, registry, { onError: (error) => errors.push(error) }));
    assert.equal(errors.length === 0, matches, `${operator} with ${JSON.stringify(labels)}`);
    await store.close();
  }
});

test("Pod deletion ordering handles missing and unusual timestamps and node data", () => {
  const now = Date.parse("2026-12-16T12:00:00Z");
  const earlier = pod("a", "2026-12-16T11:00:00Z");
  const later = pod("b", "2026-12-16T11:50:00Z");
  const withoutTransition = pod("c");
  assert.deepEqual(sortPodsForDeletion([withoutTransition, earlier], [], now).map((item) => item.metadata.name), ["c", "a"]);
  assert.deepEqual(sortPodsForDeletion([earlier, withoutTransition], [], now).map((item) => item.metadata.name), ["c", "a"]);
  assert.deepEqual(sortPodsForDeletion([earlier, later], [], now).map((item) => item.metadata.name), ["b", "a"]);
  assert.deepEqual(sortPodsForDeletion([pod("future-b", "2026-12-16T12:10:00Z"), pod("future-a", "2026-12-16T12:20:00Z")], [], now)
    .map((item) => item.metadata.name), ["future-a", "future-b"]);
  assert.deepEqual(sortPodsForDeletion([pod("future-a", "2026-12-16T12:20:00Z"), pod("future-b", "2026-12-16T12:10:00Z")], [], now)
    .map((item) => item.metadata.name), ["future-a", "future-b"]);

  const invalid = pod("invalid", "not-a-date", 5);
  const preEpoch = pod("pre-epoch", "0000-12-31T23:59:59.999Z", 5);
  invalid.status!.containerStatuses = [{ restartCount: "many" }];
  preEpoch.status!.containerStatuses = [{ restartCount: 2 }];
  assert.deepEqual(sortPodsForDeletion([preEpoch, invalid], [], now).map((item) => item.metadata.name), ["pre-epoch", "invalid"]);

  const missingStatus = pod("missing-status", "invalid", 5);
  delete missingStatus.status;
  const missingUid = pod("missing-uid-a", "2026-12-16T12:10:00Z");
  const anotherMissingUid = pod("missing-uid-b", "2026-12-16T12:20:00Z");
  delete missingUid.metadata.uid;
  delete anotherMissingUid.metadata.uid;
  assert.equal(sortPodsForDeletion([missingStatus, pod("empty-status", "invalid", 5)], [], now).length, 2);
  assert.equal(sortPodsForDeletion([missingUid, anotherMissingUid], [], now).length, 2);
  const noStatusFirst = pod("no-status-a", undefined, 5);
  const noStatusSecond = pod("no-status-b", undefined, 5);
  delete noStatusFirst.status;
  delete noStatusSecond.status;
  assert.equal(sortPodsForDeletion([noStatusFirst, noStatusSecond], [], now).length, 2);
  const invalidRestartCount = pod("invalid-restart", "not-a-date", 5);
  const numericRestartCount = pod("numeric-restart", "not-a-date", 5);
  invalidRestartCount.status = { phase: "Running", containerStatuses: [{ restartCount: "many" }] };
  numericRestartCount.status = { phase: "Running", containerStatuses: [{ restartCount: 2 }] };
  assert.equal(sortPodsForDeletion([invalidRestartCount, numericRestartCount], [], now).length, 2);

  const sameUidFirst = pod("same-1", "2026-12-16T11:00:00Z");
  const sameUidSecond = pod("same-2", "2026-12-16T11:00:00Z");
  sameUidFirst.metadata.uid = "same";
  sameUidSecond.metadata.uid = "same";
  assert.equal(sortPodsForDeletion([sameUidFirst, sameUidSecond], [], now).length, 2);
});

test("ReplicationControllers default their selector from template labels", async () => {
  for (const selector of [undefined, null] as const) {
    const store = new MemoryObjectStore();
    const controller = {
      apiVersion: "v1",
      kind: "ReplicationController",
      metadata: { name: "web", namespace: "ns", uid: "web" },
      spec: {
        replicas: 1,
        ...(selector === undefined ? {} : { selector }),
        template: {
          metadata: {
            labels: { app: "web" },
            ownerReferences: [
              { apiVersion: "v1", kind: "ConfigMap", name: "config", uid: "config", controller: false },
              { apiVersion: "v1", kind: "ReplicaSet", name: "old", uid: "old", controller: true },
            ],
          },
          spec: { containers: [{ name: "web", image: "web" }] },
        },
      },
    } satisfies KubernetesObject;
    await store.create(replicationControllers, controller);
    await reconcile(store, new ReplicaController(store, registry));
    const created = (await store.list(registry.getByPlural("pods")!, "ns")).items[0]!;
    assert.deepEqual(created.metadata.labels, { app: "web" });
    assert.deepEqual(created.metadata.ownerReferences?.map((reference) => reference.uid), ["config", "web"]);
    assert.equal(created.spec?.serviceAccountName, "default");
    assert.equal(created.spec?.restartPolicy, "Always");
    await store.close();
  }

  for (const [selector, labels] of [[{}, {}], [undefined, {}]] as const) {
    const store = new MemoryObjectStore();
    const errors: unknown[] = [];
    await store.create(replicationControllers, {
      apiVersion: "v1",
      kind: "ReplicationController",
      metadata: { name: "web", namespace: "ns", uid: "web" },
      spec: {
        replicas: 0,
        ...(selector === undefined ? {} : { selector }),
        template: { metadata: { labels }, spec: {} },
      },
    });
    await reconcile(store, new ReplicaController(store, registry, { onError: (error) => errors.push(error) }));
    assert.match(String(errors[0]), /selector must contain at least one label/);
    await store.close();
  }
});

test("ReplicaSets default replicas and accept templates without metadata", async () => {
  const store = new MemoryObjectStore();
  const current = replicaSet({
    selector: { matchExpressions: [{ key: "app", operator: "DoesNotExist" }] },
    template: { spec: { containers: [{ name: "web", image: "web" }] } },
  });
  await store.create(replicaSets, current);
  await reconcile(store, new ReplicaController(store, registry));
  const created = (await store.list(registry.getByPlural("pods")!, "ns")).items;
  assert.equal(created.length, 1);
  assert.equal(created[0]?.metadata.labels, undefined);
  assert.equal((await store.get(replicaSets, "ns", "web"))?.status?.replicas, 1);
  await store.close();
});

test("ReplicaSets retain non-controller owner references when adopting and releasing Pods", async () => {
  const store = new MemoryObjectStore();
  const controllerOwner = { apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true };
  const unrelatedOwner = { apiVersion: "v1", kind: "ConfigMap", name: "config", uid: "config", controller: false };
  const set = replicaSet();
  set.spec!.replicas = 1;
  await store.create(replicaSets, set);
  const pods = registry.getByPlural("pods")!;
  await store.create(pods, {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "adopt", namespace: "ns", uid: "adopt", labels: { app: "web" }, ownerReferences: [unrelatedOwner] },
    spec: {},
    status: { phase: "Running" },
  });
  await store.create(pods, {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "release", namespace: "ns", uid: "release", labels: { app: "other" }, ownerReferences: [controllerOwner, unrelatedOwner] },
    spec: {},
    status: { phase: "Running" },
  });
  await reconcile(store, new ReplicaController(store, registry));
  assert.deepEqual((await store.get(pods, "ns", "adopt"))?.metadata.ownerReferences?.map((reference) => reference.uid), ["config", "web"]);
  assert.deepEqual((await store.get(pods, "ns", "release"))?.metadata.ownerReferences?.map((reference) => reference.uid), ["config"]);
  await store.close();
});

test("ReplicaController reconciles large scale-up and scale-down batches", { timeout: 10_000 }, async () => {
  const store = new MemoryObjectStore();
  const set = replicaSet({
    replicas: 35,
    selector: { matchLabels: { app: "web" } },
    template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "web", image: "web" }] } },
  });
  await store.create(replicaSets, set);
  const controller = new ReplicaController(store, registry, { burstReplicas: 40 });
  await reconcile(store, controller);
  assert.equal((await store.list(registry.getByPlural("pods")!, "ns")).items.length, 35);

  const current = (await store.get(replicaSets, "ns", "web"))!;
  current.spec!.replicas = 0;
  await store.update(replicaSets, current, current.metadata.resourceVersion);
  await reconcile(store, controller);
  assert.equal((await store.list(registry.getByPlural("pods")!, "ns")).items.length, 0);
  await store.close();
});

test("ReplicaController stops a scale-down burst after its controller changes", { timeout: 10_000 }, async () => {
  class ControllerChangingStore extends MemoryObjectStore {
    private deletes = 0;

    override async delete(...args: Parameters<MemoryObjectStore["delete"]>): ReturnType<MemoryObjectStore["delete"]> {
      const deleted = await super.delete(...args);
      if (args[0].plural === "pods" && ++this.deletes === 1) {
        const current = (await super.get(replicaSets, "ns", "web"))!;
        current.metadata.annotations = { changed: "yes" };
        await super.update(replicaSets, current, current.metadata.resourceVersion);
      }
      return deleted;
    }
  }
  const store = new ControllerChangingStore();
  const set = replicaSet();
  set.spec!.replicas = 0;
  await store.create(replicaSets, set);
  const pods = registry.getByPlural("pods")!;
  for (let index = 0; index < 40; index += 1) {
    const name = `web-${index}`;
    await store.create(pods, {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name,
        namespace: "ns",
        uid: name,
        labels: { app: "web" },
        ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true }],
      },
      spec: {},
      status: { phase: "Running" },
    });
  }
  await reconcile(store, new ReplicaController(store, registry, { burstReplicas: 40 }));
  assert.equal((await store.list(pods, "ns")).items.length, 24);
  await store.close();
});

test("ReplicaController reports failed creates and deletes while preserving stable failure conditions", async () => {
  class RejectingCreateStore extends MemoryObjectStore {
    override async create(resource: Parameters<MemoryObjectStore["create"]>[0], object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "pods") throw "pod capacity unavailable";
      return super.create(resource, object);
    }
  }
  const createStore = new RejectingCreateStore();
  const createErrors: unknown[] = [];
  const createSet = replicaSet();
  createSet.spec!.replicas = 1;
  createSet.metadata.generation = 3;
  await createStore.create(replicaSets, createSet);
  const createController = new ReplicaController(createStore, registry, { onError: (error) => createErrors.push(error) });
  await reconcile(createStore, createController);
  const failedCreate = (await createStore.get(replicaSets, "ns", "web"))!;
  const createCondition = (failedCreate.status?.conditions as Array<Record<string, unknown>>)[0]!;
  assert.equal(createCondition.reason, "FailedCreate");
  assert.equal(createCondition.message, "pod capacity unavailable");
  assert.equal(failedCreate.status?.observedGeneration, 3);
  const transitionTime = createCondition.lastTransitionTime;
  await reconcile(createStore, createController);
  assert.equal(((await createStore.get(replicaSets, "ns", "web"))?.status?.conditions as Array<Record<string, unknown>>)[0]?.lastTransitionTime,
    transitionTime);
  assert.equal(createErrors.length, 2);
  await createStore.close();

  class RejectingDeleteStore extends MemoryObjectStore {
    override async delete(): Promise<KubernetesObject> {
      throw new ApiError("Forbidden", "pod deletion denied");
    }
  }
  const deleteStore = new RejectingDeleteStore();
  const deleteErrors: unknown[] = [];
  await deleteStore.create(replicaSets, replicaSet({
    replicas: 0,
    selector: { matchLabels: { app: "web" } },
    template: { metadata: { labels: { app: "web" } }, spec: {} },
  }));
  await deleteStore.create(registry.getByPlural("pods")!, {
    apiVersion: "v1",
    kind: "Pod",
    metadata: {
      name: "web-1",
      namespace: "ns",
      uid: "web-1",
      labels: { app: "web" },
      ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true }],
    },
    spec: {},
    status: { phase: "Running" },
  });
  await reconcile(deleteStore, new ReplicaController(deleteStore, registry, { onError: (error) => deleteErrors.push(error) }));
  const failedDelete = (await deleteStore.get(replicaSets, "ns", "web"))!;
  const deleteCondition = (failedDelete.status?.conditions as Array<Record<string, unknown>>)[0]!;
  assert.equal(deleteCondition.reason, "FailedDelete");
  assert.equal(deleteCondition.message, "pod deletion denied");
  assert.deepEqual(deleteErrors.map((error) => (error as Error).message), ["pod deletion denied"]);
  await deleteStore.close();
});

test("ReplicaController filters stale availability timers by namespace", async () => {
  const store = new MemoryObjectStore();
  const controller = new ReplicaController(store, registry) as unknown as {
    reconcile(namespace: string): Promise<void>;
    availabilityTimers: Map<string, ReturnType<typeof setTimeout>>;
  };
  const skipped = setTimeout(() => {}, 10_000);
  const stale = setTimeout(() => {}, 10_000);
  controller.availabilityTimers.set("ReplicaSet/other/web/web", skipped);
  controller.availabilityTimers.set("ReplicaSet/ns/old/old", stale);
  await controller.reconcile("ns");
  assert.deepEqual([...controller.availabilityTimers.keys()], ["ReplicaSet/other/web/web"]);
  clearTimeout(skipped);
  for (const timer of controller.availabilityTimers.values()) clearTimeout(timer);
  controller.availabilityTimers.clear();
  await store.close();
});

test("ReplicaController avoids scheduling availability from missing or invalid readiness times", async () => {
  const store = new MemoryObjectStore();
  const set = replicaSet({
    replicas: 2,
    minReadySeconds: 1,
    selector: { matchLabels: { app: "web" } },
    template: { metadata: { labels: { app: "web" } }, spec: {} },
  });
  await store.create(replicaSets, set);
  const pods = registry.getByPlural("pods")!;
  for (const [name, transitionTime] of [["missing-time", undefined], ["invalid-time", "not-a-date"]] as const) {
    await store.create(pods, {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name,
        namespace: "ns",
        uid: name,
        labels: { app: "web" },
        ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true }],
      },
      spec: {},
      status: {
        phase: "Running",
        conditions: [{ type: "Ready", status: "True", ...(transitionTime === undefined ? {} : { lastTransitionTime: transitionTime }) }],
      },
    });
  }
  await reconcile(store, new ReplicaController(store, registry));
  const current = await store.get(replicaSets, "ns", "web");
  assert.equal(current?.status?.readyReplicas, 2);
  assert.equal(current?.status?.availableReplicas, 0);
  await store.close();
});

test("ReplicaController deletion sorting ignores unrelated and invalid sibling selectors", async () => {
  const store = new MemoryObjectStore();
  const parent = { apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: "deployment", controller: true };
  const otherParent = { ...parent, uid: "other-deployment" };
  const pods = registry.getByPlural("pods")!;
  const base = {
    apiVersion: "apps/v1",
    kind: "ReplicaSet",
    metadata: { namespace: "ns", ownerReferences: [parent] },
    spec: { replicas: 0, selector: { matchLabels: { app: "target" } }, template: {
      metadata: { labels: { app: "target" } }, spec: {},
    } },
  };
  await store.create(replicaSets, { ...base, metadata: { ...base.metadata, name: "target", uid: "target" } });
  await store.create(replicaSets, { ...base, metadata: { namespace: "ns", name: "unrelated", uid: "unrelated", ownerReferences: [otherParent] } });
  await store.create(replicaSets, { ...base, metadata: { ...base.metadata, name: "invalid", uid: "invalid" },
    spec: { replicas: 0, selector: {}, template: { metadata: { labels: { app: "invalid" } }, spec: {} } } });
  for (const name of ["one", "two", "three"]) {
    await store.create(pods, {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name,
        namespace: "ns",
        uid: name,
        labels: { app: "target" },
        ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "target", uid: "target", controller: true }],
      },
      spec: { nodeName: "node" },
      status: { phase: "Running" },
    });
  }
  const errors: unknown[] = [];
  await reconcile(store, new ReplicaController(store, registry, { burstReplicas: 2, onError: (error) => errors.push(error) }));
  assert.equal((await store.list(pods, "ns")).items.length, 1);
  assert.equal(errors.length, 1);
  assert.match(String(errors[0]), /must contain a label or expression/);
  await store.close();
});

test("ReplicaController scales down Pods when it has no owning parent", async () => {
  const store = new MemoryObjectStore();
  const set = replicaSet({
    replicas: 0,
    selector: { matchLabels: { app: "web" } },
    template: { metadata: { labels: { app: "web" } }, spec: {} },
  });
  await store.create(replicaSets, set);
  const pods = registry.getByPlural("pods")!;
  for (const name of ["one", "two", "three"]) {
    await store.create(pods, {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name,
        namespace: "ns",
        uid: name,
        labels: { app: "web" },
        ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true }],
      },
      spec: { nodeName: "node" },
      status: { phase: "Running" },
    });
  }
  const controller = new ReplicaController(store, registry, { burstReplicas: 2 }) as unknown as {
    reconcile(namespace?: string): Promise<void>;
  };
  await controller.reconcile();
  assert.equal((await store.list(pods, "ns")).items.length, 1);
  await store.close();
});

test("ReplicaController skips controllers that disappear or change during reconciliation", async () => {
  const modes = ["missing", "replacement", "deleting"] as const;
  for (const mode of modes) {
    class ChangingLookupStore extends MemoryObjectStore {
      private lookups = 0;

      override async get(...args: Parameters<MemoryObjectStore["get"]>): ReturnType<MemoryObjectStore["get"]> {
        const current = await super.get(...args);
        if (args[0].plural !== "replicasets" || ++this.lookups !== 1 || current === undefined) return current;
        if (mode === "missing") return undefined;
        const changed = structuredClone(current);
        if (mode === "replacement") changed.metadata.uid = "replacement";
        else changed.metadata.deletionTimestamp = new Date().toISOString();
        return changed;
      }
    }
    const store = new ChangingLookupStore();
    await store.create(replicaSets, replicaSet());
    await reconcile(store, new ReplicaController(store, registry));
    await store.close();
  }
});

test("ReplicaController builds keys for incomplete controller metadata", () => {
  const controller = new ReplicaController(new MemoryObjectStore(), registry) as unknown as {
    cancelAvailabilityReconcile(target: { resource: typeof replicaSets; kind: "ReplicaSet"; apiVersion: "apps/v1" }, object: KubernetesObject): void;
  };
  controller.cancelAvailabilityReconcile({ resource: replicaSets, kind: "ReplicaSet", apiVersion: "apps/v1" }, {
    apiVersion: "apps/v1",
    kind: "ReplicaSet",
    metadata: {},
  });
});

test("ReplicaController tolerates incomplete list entries and missing controller lists", async () => {
  class IncompleteListStore extends MemoryObjectStore {
    override async list(...args: Parameters<MemoryObjectStore["list"]>): ReturnType<MemoryObjectStore["list"]> {
      if (args[0].plural === "replicasets") {
        return {
          revision: "0",
          items: [
            { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name: "named", uid: "named" } },
            { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { uid: "nameless" } },
            { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: { name: "second", uid: "second" } },
          ],
        };
      }
      if (args[0].plural === "replicationcontrollers") return undefined as unknown as Awaited<ReturnType<MemoryObjectStore["list"]>>;
      return super.list(...args);
    }
  }
  const store = new IncompleteListStore();
  const controller = new ReplicaController(store, registry) as unknown as { reconcile(): Promise<void> };
  await controller.reconcile();
  await store.close();
});

test("ReplicaController propagates status update conflicts", async () => {
  class ConflictingStatusStore extends MemoryObjectStore {
    override async update(...args: Parameters<MemoryObjectStore["update"]>): ReturnType<MemoryObjectStore["update"]> {
      if (args[0].plural === "replicasets") throw new ApiError("Conflict", "status changed");
      return super.update(...args);
    }
  }
  const store = new ConflictingStatusStore();
  await store.create(replicaSets, replicaSet());
  const controller = new ReplicaController(store, registry) as unknown as { reconcile(namespace: string): Promise<void> };
  await assert.rejects(controller.reconcile("ns"), (error: unknown) => error instanceof ApiError && error.reason === "Conflict");
  await store.close();
});

test("ReplicaController reports a Pod API registry change during reconciliation", async () => {
  const pods = registry.getByPlural("pods")!;
  const base = replicaSet();
  base.spec!.replicas = 1;
  const dynamicRegistry = (): ResourceRegistry => {
    let podLookups = 0;
    return {
      getByPlural: (plural: string, group?: string, version?: string) => {
        if (plural === "pods") return ++podLookups === 1 ? pods : undefined;
        return registry.getByPlural(plural, group, version);
      },
    } as unknown as ResourceRegistry;
  };

  const createStore = new MemoryObjectStore();
  const createErrors: unknown[] = [];
  await createStore.create(replicaSets, base);
  await reconcile(createStore, new ReplicaController(createStore, dynamicRegistry(), { onError: (error) => createErrors.push(error) }));
  assert.match(String(createErrors[0]), /core Pod API is not registered/);
  assert.equal(((await createStore.get(replicaSets, "ns", "web"))?.status?.conditions as Array<Record<string, unknown>>)[0]?.reason,
    "FailedCreate");
  await createStore.close();

  const deleteStore = new MemoryObjectStore();
  const deleteErrors: unknown[] = [];
  const zeroReplicas = replicaSet();
  zeroReplicas.spec!.replicas = 0;
  await deleteStore.create(replicaSets, zeroReplicas);
  await deleteStore.create(pods, {
    apiVersion: "v1",
    kind: "Pod",
    metadata: {
      name: "web-1",
      namespace: "ns",
      uid: "web-1",
      labels: { app: "web" },
      ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true }],
    },
    spec: {},
    status: { phase: "Running" },
  });
  await reconcile(deleteStore, new ReplicaController(deleteStore, dynamicRegistry(), { onError: (error) => deleteErrors.push(error) }));
  assert.match(String(deleteErrors[0]), /core Pod API is not registered/);
  assert.equal(((await deleteStore.get(replicaSets, "ns", "web"))?.status?.conditions as Array<Record<string, unknown>>)[0]?.reason,
    "FailedDelete");
  await deleteStore.close();
});

test("ReplicaController handles deletion handlers that remove Pods and direct deletion guards", async () => {
  const store = new MemoryObjectStore();
  const set = replicaSet();
  set.spec!.replicas = 0;
  await store.create(replicaSets, set);
  const pods = registry.getByPlural("pods")!;
  await store.create(pods, {
    apiVersion: "v1",
    kind: "Pod",
    metadata: {
      name: "web-1",
      namespace: "ns",
      uid: "web-1",
      labels: { app: "web" },
      ownerReferences: [{ apiVersion: "apps/v1", kind: "ReplicaSet", name: "web", uid: "web", controller: true }],
    },
    spec: {},
    status: { phase: "Running" },
  });
  await reconcile(store, new ReplicaController(store, registry, { deletePod: async (resource, item) => {
    await store.delete(resource, item.metadata.namespace, item.metadata.name!, item.metadata.resourceVersion);
  } }));
  assert.equal(await store.get(pods, "ns", "web-1"), undefined);

  const direct = new ReplicaController(store, registry) as unknown as {
    deletePod(pod: KubernetesObject, claims: { objects: KubernetesObject[] }, resource: typeof pods): Promise<void>;
  };
  const incomplete = pod("incomplete");
  delete incomplete.metadata.name;
  await direct.deletePod(incomplete, { objects: [incomplete] }, pods);
  const finalizing = pod("finalizing");
  finalizing.metadata.finalizers = ["example/cleanup"];
  finalizing.metadata.deletionTimestamp = new Date().toISOString();
  await direct.deletePod(finalizing, { objects: [finalizing] }, pods);
  await store.close();
});

test("ReplicaController ignores orphan adoption when the owner changes", async () => {
  for (const mode of ["missing", "replacement", "deleting"] as const) {
    class ChangingLookupStore extends MemoryObjectStore {
      private lookups = 0;

      override async get(...args: Parameters<MemoryObjectStore["get"]>): ReturnType<MemoryObjectStore["get"]> {
        const current = await super.get(...args);
        if (args[0].plural !== "replicasets" || ++this.lookups !== 2 || current === undefined) return current;
        if (mode === "missing") return undefined;
        const changed = structuredClone(current);
        if (mode === "replacement") changed.metadata.uid = "replacement";
        else changed.metadata.deletionTimestamp = new Date().toISOString();
        return changed;
      }
    }
    const store = new ChangingLookupStore();
    const set = replicaSet();
    set.spec!.replicas = 0;
    await store.create(replicaSets, set);
    const pods = registry.getByPlural("pods")!;
    await store.create(pods, {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name: "orphan", namespace: "ns", uid: "orphan", labels: { app: "web" } },
      spec: {},
      status: { phase: "Running" },
    });
    await reconcile(store, new ReplicaController(store, registry));
    assert.equal((await store.get(pods, "ns", "orphan"))?.metadata.ownerReferences, undefined);
    await store.close();
  }
});

test("ReplicaController run handles missing resources, resync, and timer cleanup", { timeout: 10_000 }, async () => {
  const pods = registry.getByPlural("pods")!;
  const emptyStore = new MemoryObjectStore();
  const emptyRegistry = { getByPlural: () => undefined } as unknown as ResourceRegistry;
  await new ReplicaController(emptyStore, emptyRegistry).run(new AbortController().signal);
  const podsOnlyRegistry = {
    getByPlural: (plural: string) => plural === "pods" ? pods : undefined,
  } as unknown as ResourceRegistry;
  await new ReplicaController(emptyStore, podsOnlyRegistry).run(new AbortController().signal);
  const noPodController = new ReplicaController(emptyStore, emptyRegistry) as unknown as {
    reconcile(namespace?: string): Promise<void>;
  };
  await noPodController.reconcile("ns");
  await emptyStore.close();

  const store = new MemoryObjectStore();
  await store.create(replicaSets, replicaSet({
    replicas: 0,
    selector: { matchLabels: {} },
    template: { metadata: { labels: { app: "web" } }, spec: {} },
  }));
  const errors: unknown[] = [];
  const controller = new ReplicaController(store, registry, {
    resyncIntervalMs: 2,
    onError: (error) => errors.push(error),
  }) as unknown as {
    run(signal: AbortSignal): Promise<void>;
    availabilityTimers: Map<string, ReturnType<typeof setTimeout>>;
  };
  controller.availabilityTimers.set("ReplicaSet/ns/web/web", setTimeout(() => {}, 10_000));
  const stop = new AbortController();
  const running = controller.run(stop.signal);
  await new Promise<void>((resolve) => setTimeout(resolve, 20));
  stop.abort();
  await running;
  assert.equal(controller.availabilityTimers.size, 0);
  assert.ok(errors.length > 0);
  await store.close();
});
