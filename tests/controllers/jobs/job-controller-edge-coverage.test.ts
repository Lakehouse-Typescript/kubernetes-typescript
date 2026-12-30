import assert from "node:assert/strict";
import test from "node:test";
import { records } from "../../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Value = Record<string, unknown>;

test("Job reconciliation reports invalid persisted selectors and template settings", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const errors: unknown[] = [];
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition): Promise<void>;
  };
  const baseSpec: Value = {
    manualSelector: true,
    selector: { matchLabels: { app: "work" } },
    template: { spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] } },
  };
  const entries: Array<{ name: string; spec: Value; message: string }> = [
    { name: "missing-selector", spec: { ...baseSpec, selector: undefined }, message: "Job selector is required" },
    { name: "malformed-expressions", spec: { ...baseSpec, selector: { matchExpressions: "invalid" } },
      message: "matchExpressions must be an array" },
    { name: "empty-selector", spec: { ...baseSpec, selector: { matchLabels: {}, matchExpressions: [] } },
      message: "selector must not be empty" },
    { name: "missing-expression-key", spec: { ...baseSpec, selector: { matchExpressions: [{ operator: "In", values: ["work"] }] } },
      message: "expressions need a key and operator" },
    { name: "unsupported-expression", spec: { ...baseSpec, selector: { matchExpressions: [
      { key: "app", operator: "GreaterThan", values: ["work"] },
    ] } }, message: "unsupported Job selector operator GreaterThan" },
    { name: "invalid-restart-policy", spec: { ...baseSpec, template: { spec: {
      restartPolicy: "Always", containers: [{ name: "work", image: "example" }],
    } } }, message: "restartPolicy must be Never or OnFailure" },
    { name: "invalid-completion-mode", spec: { ...baseSpec, completionMode: "Queued" },
      message: "completionMode must be NonIndexed or Indexed" },
    { name: "invalid-replacement-policy", spec: { ...baseSpec, podReplacementPolicy: "Always" },
      message: "unsupported Job podReplacementPolicy" },
  ];

  try {
    for (const entry of entries) {
      await store.create(jobs, {
        apiVersion: "batch/v1",
        kind: "Job",
        metadata: { name: entry.name, namespace: "ns", uid: `${entry.name}-uid` },
        spec: entry.spec,
      });
    }
    await store.create(pods, {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name: "orphan", namespace: "ns", uid: "orphan-uid", labels: {} },
      spec: { containers: [{ name: "work", image: "example" }] },
      status: { phase: "Pending" },
    } satisfies KubernetesObject);

    await controller.reconcile(jobs, pods);
    assert.equal(errors.length, entries.length);
    for (const entry of entries) {
      assert.ok(errors.some((error) => error instanceof Error && error.message.includes(entry.message)),
        `${entry.name}: ${errors.map(String).join(" | ")}`);
    }
  } finally {
    await store.close();
  }
});

test("Job selectors reject non-matching In and NotIn expressions", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const errors: unknown[] = [];
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition): Promise<void>;
  };
  const job = (name: string, expression: Value) => store.create(jobs, {
    apiVersion: "batch/v1",
    kind: "Job",
    metadata: { name, namespace: "ns", uid: `${name}-uid` },
    spec: {
      manualSelector: true,
      selector: { matchLabels: { app: name }, matchExpressions: [expression] },
      template: { metadata: { labels: { app: name } }, spec: {
        restartPolicy: "Never", containers: [{ name: "work", image: "example" }],
      } },
    },
  });

  try {
    await job("in-job", { key: "app", operator: "In", values: ["other"] });
    await job("not-in-job", { key: "zone", operator: "NotIn", values: ["west"] });
    await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "in-orphan", namespace: "ns", uid: "in-uid", labels: { app: "in-job" } },
      spec: { containers: [{ name: "work", image: "example" }] }, status: { phase: "Pending" },
    });
    await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "not-in-orphan", namespace: "ns", uid: "not-in-uid",
        labels: { app: "not-in-job", zone: "west" } },
      spec: { containers: [{ name: "work", image: "example" }] }, status: { phase: "Pending" },
    });

    await controller.reconcile(jobs, pods);
    assert.deepEqual(errors, []);
    assert.equal((await store.get(pods, "ns", "in-orphan"))?.metadata.ownerReferences, undefined);
    assert.equal((await store.get(pods, "ns", "not-in-orphan"))?.metadata.ownerReferences, undefined);
    assert.equal((await store.list(pods, "ns")).items.length, 4);
  } finally {
    await store.close();
  }
});

test("Job failure policy ignores malformed patterns and counts an unknown action", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const errors: unknown[] = [];
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition): Promise<void>;
  };
  try {
    await store.create(jobs, {
      apiVersion: "batch/v1", kind: "Job", metadata: { name: "work", namespace: "ns", uid: "job-uid" },
      spec: {
        manualSelector: true,
        selector: { matchLabels: { app: "work" } },
        backoffLimit: 10,
        podFailurePolicy: { rules: [
          null,
          { action: "FailJob", onExitCodes: { containerName: "different", operator: "In", values: [1] } },
          { action: "FailJob", onExitCodes: { operator: "Unknown", values: [1] } },
          { action: "FailJob", onPodConditions: [null, {}, { type: "DisruptionTarget", status: "False" }] },
          { action: "Unexpected", onPodConditions: [{ type: "DisruptionTarget" }] },
        ] },
        template: { metadata: { labels: { app: "work" } }, spec: {
          restartPolicy: "Never", containers: [{ name: "work", image: "example" }],
        } },
      },
    });
    await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "failed", namespace: "ns", uid: "failed-uid",
        labels: { app: "work" }, finalizers: ["batch.kubernetes.io/job-tracking"],
        ownerReferences: [{ apiVersion: "batch/v1", kind: "Job", name: "work", uid: "job-uid", controller: true }] },
      spec: { containers: [{ name: "work", image: "example" }] },
      status: { phase: "Failed", conditions: [{ type: "DisruptionTarget", status: "True" }],
        containerStatuses: [{ name: "work", state: { terminated: { exitCode: 1 } } }] },
    });

    await controller.reconcile(jobs, pods);
    assert.deepEqual(errors, []);
    const conditions = records((await store.get(jobs, "ns", "work"))?.status?.conditions);
    assert.equal(conditions.some((condition) => condition.type === "FailureTarget" || condition.type === "Failed"), false);
  } finally {
    await store.close();
  }
});

test("Jobs release no-longer-matching Pods while preserving unrelated owners and finalizers", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const errors: unknown[] = [];
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition): Promise<void>;
  };
  const unrelatedOwner = { apiVersion: "v1", kind: "Node", name: "worker", uid: "node-uid" };
  try {
    await store.create(jobs, { apiVersion: "batch/v1", kind: "Job", metadata: { name: "work", namespace: "ns", uid: "job-uid" },
      spec: { manualSelector: true, parallelism: 0, completions: 0, selector: { matchLabels: { app: "work" } },
        template: { metadata: { labels: { app: "work" } }, spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] } } } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "stale", namespace: "ns", uid: "pod-uid",
      labels: { app: "changed" }, finalizers: ["batch.kubernetes.io/job-tracking", "example.test/hold"],
      ownerReferences: [
        { apiVersion: "batch/v1", kind: "Job", name: "work", uid: "job-uid", controller: true },
        unrelatedOwner,
      ] }, spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] }, status: { phase: "Pending" } });

    await controller.reconcile(jobs, pods);
    const released = await store.get(pods, "ns", "stale");
    assert.deepEqual(released?.metadata.ownerReferences, [unrelatedOwner]);
    assert.deepEqual(released?.metadata.finalizers, ["example.test/hold"]);
    assert.deepEqual(errors, []);
  } finally {
    await store.close();
  }
});

test("Job cleanup removes its finalizer and marks Pods with other finalizers for deletion", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const controller = new JobController(store, registry) as unknown as {
    removeJobControllerFinalizer(namespace: string, name: string, uid: string, resource: ResourceDefinition): Promise<void>;
    deleteObject(object: KubernetesObject, resource: ResourceDefinition): Promise<boolean>;
  };
  try {
    const job = await store.create(jobs, {
      apiVersion: "batch/v1", kind: "Job",
      metadata: { name: "finished", namespace: "ns", uid: "job-uid", deletionTimestamp: "2026-12-20T00:00:00.000Z",
        finalizers: ["batch.kubernetes.io/job-controller-cleanup"] },
    });
    await controller.removeJobControllerFinalizer("ns", "finished", job.metadata.uid!, jobs);
    assert.equal(await store.get(jobs, "ns", "finished"), undefined);

    const pod = await store.create(pods, {
      apiVersion: "v1", kind: "Pod", metadata: { name: "held", namespace: "ns", finalizers: ["example.test/hold"] },
      spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] },
    });
    assert.equal(await controller.deleteObject(pod, pods), false);
    const deleting = await store.get(pods, "ns", "held");
    assert.equal(typeof deleting?.metadata.deletionTimestamp, "string");
    assert.equal(deleting?.metadata.deletionGracePeriodSeconds, 0);
    assert.deepEqual(deleting?.metadata.finalizers, ["example.test/hold"]);
  } finally {
    await store.close();
  }
});

test("Indexed Jobs skip incomplete success-policy rules and use the first matching rule", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const jobs = registry.getByPlural("jobs", "batch", "v1")!;
  const pods = registry.getByPlural("pods")!;
  const errors: unknown[] = [];
  const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(jobs: ResourceDefinition, pods: ResourceDefinition): Promise<void>;
  };

  try {
    await store.create(jobs, {
      apiVersion: "batch/v1", kind: "Job", metadata: { name: "policy", namespace: "ns", uid: "policy-uid", generation: 1 },
      spec: {
        manualSelector: true,
        completionMode: "Indexed",
        completions: 4,
        selector: { matchLabels: { app: "work" } },
        successPolicy: { rules: [
          null,
          { succeededIndexes: "4" },
          { succeededCount: 2 },
          { succeededCount: 2, succeededIndexes: "0-1" },
          { succeededIndexes: "0-1" },
          { succeededCount: 1, succeededIndexes: "0-1" },
        ] },
        template: { metadata: { labels: { app: "work" } }, spec: {
          restartPolicy: "Never", containers: [{ name: "work", image: "example" }],
        } },
      },
      status: { completedIndexes: "0" },
    });

    await controller.reconcile(jobs, pods);

    const conditions = records((await store.get(jobs, "ns", "policy"))?.status?.conditions);
    const complete = conditions.find((condition) => condition.type === "Complete" && condition.status === "True");
    assert.deepEqual(errors, []);
    assert.equal(complete?.reason, "SuccessPolicy");
    assert.equal(complete?.message, "Matched rules at index 5");
  } finally {
    await store.close();
  }
});
