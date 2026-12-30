import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject, OwnerReference } from "../../src/api/types.js";
import { DaemonSetController } from "../../src/cluster/daemon-set-controller.js";
import { DeploymentController } from "../../src/cluster/deployment-controller.js";
import { GarbageCollectorController } from "../../src/cluster/garbage-collector.js";
import { JobController } from "../../src/cluster/job-controller.js";
import { ReplicaController } from "../../src/cluster/replica-controller.js";
import { StatefulSetController } from "../../src/cluster/stateful-set-controller.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

class UidStore extends MemoryObjectStore {
  private nextUid = 0;
  override create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    return super.create(resource, object.metadata.uid === undefined
      ? { ...object, metadata: { ...object.metadata, uid: "generated-" + ++this.nextUid } } : object);
  }
}

const template = { metadata: { labels: { app: "shared" } }, spec: { containers: [{ name: "main", image: "example" }] } };
const foreignKinds = ["DaemonSet", "ReplicaSet", "Deployment", "StatefulSet", "Job"] as const;

function foreignOwner(kind: string): OwnerReference {
  return { apiVersion: "apps.kruise.io/v1", kind, name: "foreign", uid: "foreign-" + kind, controller: true, blockOwnerDeletion: true };
}

function foreignPod(kind: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "foreign-" + kind.toLowerCase(), namespace: "default",
    uid: "pod-" + kind, labels: { app: "shared" }, ownerReferences: [foreignOwner(kind)] },
  spec: { nodeName: "worker", containers: [{ name: "main", image: "example" }] }, status: { phase: "Running" } };
}

test("workload controllers leave Pods of same-named kinds in other API groups alone", async () => {
  const registry = new ResourceRegistry(), store = new UidStore();
  const pods = registry.getByPlural("pods")!;
  const revisions = registry.getByPlural("controllerrevisions", "apps", "v1")!;
  const selector = { matchLabels: { app: "shared" } };
  try {
    await store.create(registry.getByPlural("nodes")!, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
    const foreign: KubernetesObject[] = [];
    for (const kind of foreignKinds) foreign.push(await store.create(pods, foreignPod(kind)));
    const foreignRevision = await store.create(revisions, { apiVersion: "apps/v1", kind: "ControllerRevision", metadata: {
      name: "foreign-revision", namespace: "default", uid: "foreign-revision", labels: { app: "shared" },
      ownerReferences: [foreignOwner("DaemonSet")] }, data: {}, revision: 1 });
    const workload = (kind: string, spec: Record<string, unknown>): KubernetesObject => ({ apiVersion: "apps/v1", kind,
      metadata: { name: kind.toLowerCase(), namespace: "default", uid: kind + "-uid", generation: 1 }, spec: { selector, template, ...spec } });
    await store.create(registry.getByPlural("daemonsets", "apps", "v1")!, workload("DaemonSet", {}));
    await store.create(registry.getByPlural("replicasets", "apps", "v1")!, workload("ReplicaSet", { replicas: 0 }));
    await store.create(registry.getByPlural("deployments", "apps", "v1")!, workload("Deployment", { replicas: 0 }));
    await store.create(registry.getByPlural("statefulsets", "apps", "v1")!, workload("StatefulSet", { replicas: 0, serviceName: "" }));
    await store.create(registry.getByPlural("jobs", "batch", "v1")!, { apiVersion: "batch/v1", kind: "Job",
      metadata: { name: "job", namespace: "default", uid: "job-uid" }, spec: { parallelism: 0, selector, template: {
        ...template, spec: { ...template.spec, restartPolicy: "Never" } } } });

    const errors: unknown[] = [];
    const onError = (error: unknown): void => { errors.push(error); };
    const stop = new AbortController();
    const running = [DaemonSetController, ReplicaController, DeploymentController, StatefulSetController, JobController]
      .map((Controller) => new Controller(store, registry, { onError }).run(stop.signal));
    try {
      const own = async (): Promise<KubernetesObject | undefined> => (await store.list(pods, "default")).items
        .find((pod) => pod.metadata.ownerReferences?.[0]?.uid === "DaemonSet-uid");
      const deadline = Date.now() + 5_000;
      while (await own() === undefined) {
        if (Date.now() > deadline) assert.fail("the DaemonSet did not create its Pod");
        await delay(10);
      }
      await delay(300);
    } finally {
      stop.abort();
      await Promise.all(running);
    }
    assert.deepEqual(errors, []);
    for (const pod of foreign) assert.deepEqual(await store.get(pods, "default", pod.metadata.name!), pod);
    assert.deepEqual(await store.get(revisions, "default", "foreign-revision"), foreignRevision);
  } finally { await store.close(); }
});

test("a DaemonSet missing from the listed snapshot does not lose its Pods", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!;
  const resources = { daemonSets: registry.getByPlural("daemonsets", "apps", "v1")!, pods,
    nodes: registry.getByPlural("nodes")!, revisions: registry.getByPlural("controllerrevisions", "apps", "v1")! };
  const controller = new DaemonSetController(store, registry) as unknown as {
    reconcile(used: typeof resources, namespace?: string): Promise<void>;
  };
  try {
    const pod = foreignPod("DaemonSet");
    pod.metadata.ownerReferences = [{ apiVersion: "apps/v1", kind: "DaemonSet", name: "new", uid: "new-uid", controller: true }];
    await store.create(pods, pod);
    await controller.reconcile(resources, "default");
    assert.ok(await store.get(pods, "default", pod.metadata.name!));
  } finally { await store.close(); }
});

test("garbage collection keeps dependents whose owner kind is not served", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!;
  const deleted: string[] = [];
  const remove = async (resource: ResourceDefinition, object: KubernetesObject): Promise<void> => {
    deleted.push(object.metadata.name!);
    await store.delete(resource, object.metadata.namespace, object.metadata.name!, object.metadata.resourceVersion);
  };
  const controller = new GarbageCollectorController(store, registry,
    async (resource, object) => { await store.update(resource, object, object.metadata.resourceVersion); }, remove);
  for (const kind of foreignKinds) await store.create(pods, foreignPod(kind));
  const dangling = foreignPod("DaemonSet");
  dangling.metadata = { ...dangling.metadata, name: "dangling", uid: "dangling", ownerReferences: [
    { apiVersion: "apps/v1", kind: "DaemonSet", name: "gone", uid: "gone-uid", controller: true }] };
  await store.create(pods, dangling);
  const stop = new AbortController(), running = controller.run(stop.signal);
  try {
    const deadline = Date.now() + 5_000;
    while (deleted.length === 0) {
      if (Date.now() > deadline) assert.fail("the dependent of a deleted served owner was kept");
      await delay(10);
    }
    await delay(200);
    assert.deepEqual(deleted, ["dangling"]);
    assert.equal((await store.list(pods, "default")).items.length, foreignKinds.length);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});

test("failed daemon Pods are replaced with a growing delay", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods")!;
  let created = 0;
  class RejectingKubelet extends MemoryObjectStore {
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "pods") {
        created += 1;
        return super.create(resource, { ...object, status: { phase: "Failed", reason: "OutOfcpu" } });
      }
      return super.create(resource, object);
    }
  }
  const rejecting = new RejectingKubelet();
  await rejecting.create(registry.getByPlural("nodes")!, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
  await rejecting.create(registry.getByPlural("daemonsets", "apps", "v1")!, { apiVersion: "apps/v1", kind: "DaemonSet",
    metadata: { name: "agent", namespace: "default", uid: "agent-uid", generation: 1 },
    spec: { selector: { matchLabels: { app: "shared" } }, template } });
  const stop = new AbortController();
  const running = new DaemonSetController(rejecting, registry, { onError: (error) => assert.fail(String(error)) }).run(stop.signal);
  try {
    await delay(700);
    assert.equal(created, 2, "the first failure is replaced at once and the second waits");
    const deadline = Date.now() + 3_000;
    while (created < 3) {
      if (Date.now() > deadline) assert.fail("the failed Pod was not replaced after its delay");
      await delay(20);
    }
    await delay(500);
    assert.equal(created, 3);
    assert.equal((await rejecting.list(pods, "default")).items.length, 1);
  } finally {
    stop.abort();
    await running;
    await rejecting.close();
  }
});

test("a rejected daemon Pod does not hide the progress on other nodes", async () => {
  const registry = new ResourceRegistry();
  const daemonSets = registry.getByPlural("daemonsets", "apps", "v1")!;
  class QuotaStore extends MemoryObjectStore {
    attempts = 0;
    override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
      if (resource.plural === "pods") {
        this.attempts += 1;
        throw new ApiError("Forbidden", "exceeded quota");
      }
      return super.create(resource, object);
    }
  }
  const store = new QuotaStore();
  for (let index = 0; index < 40; index += 1) {
    await store.create(registry.getByPlural("nodes")!, { apiVersion: "v1", kind: "Node", metadata: { name: "node-" + index } });
  }
  await store.create(daemonSets, { apiVersion: "apps/v1", kind: "DaemonSet",
    metadata: { name: "agent", namespace: "default", uid: "agent-uid", generation: 3 },
    spec: { selector: { matchLabels: { app: "shared" } }, template } });
  const errors: unknown[] = [];
  const controller = new DaemonSetController(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    reconcile(resources: Record<string, ResourceDefinition>, namespace?: string): Promise<void>;
  };
  try {
    await controller.reconcile({ daemonSets, pods: registry.getByPlural("pods")!, nodes: registry.getByPlural("nodes")!,
      revisions: registry.getByPlural("controllerrevisions", "apps", "v1")! }, "default");
    const status = (await store.get(daemonSets, "default", "agent"))?.status;
    assert.equal(status?.observedGeneration, 3);
    assert.equal(status.desiredNumberScheduled, 40);
    assert.equal(status.numberUnavailable, 40);
    assert.equal(store.attempts, 1, "slow start stops after the first rejected batch");
    assert.equal(errors.length, 1);
  } finally { await store.close(); }
});
