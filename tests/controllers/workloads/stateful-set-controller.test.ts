import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { StatefulSetController } from "../../../src/cluster/stateful-set-controller.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

interface ControllerResources {
  statefulSets: ResourceDefinition;
  pods: ResourceDefinition;
  claims: ResourceDefinition;
  revisions: ResourceDefinition;
}

interface StatefulSetReconciliationAccess {
  reconcileStatefulSet(
    set: KubernetesObject,
    pods: KubernetesObject[],
    claims: KubernetesObject[],
    revisions: KubernetesObject[],
    resources: ControllerResources,
  ): Promise<void>;
}

interface StatefulSetClaimAccess {
  claimPods(
    context: { name: string; namespace: string; uid: string; object: KubernetesObject; selectorMatches: (labels: Record<string, string>) => boolean },
    pods: KubernetesObject[], resource: ResourceDefinition,
  ): Promise<KubernetesObject[]>;
}

async function cleanClaimForDesiredPod(replicas: number): Promise<KubernetesObject | undefined> {
  const registry = new ResourceRegistry();
  const resources = {
    statefulSets: registry.getByPlural("statefulsets", "apps", "v1"),
    pods: registry.getByPlural("pods", "", "v1"),
    claims: registry.getByPlural("persistentvolumeclaims", "", "v1"),
    revisions: registry.getByPlural("controllerrevisions", "apps", "v1"),
  };
  assert.ok(resources.statefulSets && resources.pods && resources.claims && resources.revisions);
  const store = new MemoryObjectStore();
  const set = await store.create(resources.statefulSets, {
    apiVersion: "apps/v1",
    kind: "StatefulSet",
    metadata: { name: "web", namespace: "default", uid: "set-uid", finalizers: ["apps.kubernetes.io/statefulset-pvc-retention"] },
    spec: {
      replicas,
      selector: { matchLabels: { app: "web" } },
      serviceName: "web",
      template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "main", image: "test" }] } },
      volumeClaimTemplates: [{ metadata: { name: "data" }, spec: { accessModes: ["ReadWriteOnce"] } }],
      persistentVolumeClaimRetentionPolicy: { whenScaled: "Delete", whenDeleted: "Retain" },
    },
  });
  const pod = await store.create(resources.pods, {
    apiVersion: "v1",
    kind: "Pod",
    metadata: {
      name: "web-0",
      namespace: "default",
      uid: "pod-uid",
      labels: { app: "web" },
      ...(replicas > 0 ? { deletionTimestamp: "2026-12-14T00:00:00.000Z" } : {}),
      ownerReferences: [{ apiVersion: "apps/v1", kind: "StatefulSet", name: "web", uid: "set-uid", controller: true }],
    },
    spec: { containers: [{ name: "main", image: "test" }] },
  });
  const claim = await store.create(resources.claims, {
    apiVersion: "v1",
    kind: "PersistentVolumeClaim",
    metadata: {
      name: "data-web-0",
      namespace: "default",
      uid: "claim-uid",
      ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "web-0", uid: "pod-uid" }],
    },
    spec: { accessModes: ["ReadWriteOnce"] },
  });

  const controller = new StatefulSetController(store, registry);
  await (controller as unknown as StatefulSetReconciliationAccess).reconcileStatefulSet(
    set, [pod], [claim], [], resources as ControllerResources,
  );
  return store.get(resources.claims, "default", "data-web-0");
}

test("StatefulSets release nonmatching Pods and readopt matching orphans", async () => {
  const registry = new ResourceRegistry();
  const pods = registry.getByPlural("pods", "", "v1");
  assert.ok(pods);
  const store = new MemoryObjectStore();
  const set: KubernetesObject = { apiVersion: "apps/v1", kind: "StatefulSet", metadata: { name: "web", namespace: "default", uid: "set-uid" } };
  const context = { name: "web", namespace: "default", uid: "set-uid", object: set, selectorMatches: (labels: Record<string, string>) => labels.app === "web" };
  const owner = { apiVersion: "apps/v1", kind: "StatefulSet", name: "web", uid: "set-uid", controller: true, blockOwnerDeletion: true };
  const observer = { apiVersion: "v1", kind: "ConfigMap", name: "observer", uid: "observer-uid" };
  const original = await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
    name: "web-0", namespace: "default", uid: "pod-uid", labels: { app: "other" }, ownerReferences: [observer, owner],
  } });
  const controller = new StatefulSetController(store, registry) as unknown as StatefulSetClaimAccess;
  assert.deepEqual(await controller.claimPods(context, [original], pods), []);
  const released = await store.get(pods, "default", "web-0");
  assert.ok(released);
  assert.deepEqual(released.metadata.ownerReferences, [observer]);
  const matching = await store.update(pods, { ...released, metadata: { ...released.metadata, labels: { app: "web" } } }, released.metadata.resourceVersion);
  const adopted = await controller.claimPods(context, [matching], pods);
  assert.equal(adopted[0]?.metadata.ownerReferences?.at(-1)?.uid, "set-uid");
  assert.deepEqual(adopted[0]?.metadata.ownerReferences?.[0], observer);
});

test("terminating in-range StatefulSet Pods keep their PVCs with whenScaled Delete", async () => {
  assert.ok(await cleanClaimForDesiredPod(1));
});

test("scaled-out StatefulSet Pods own their PVCs for garbage collection", async () => {
  const claim = await cleanClaimForDesiredPod(0);
  assert.deepEqual(claim?.metadata.ownerReferences, [{
    apiVersion: "v1", kind: "Pod", name: "web-0", uid: "pod-uid", controller: true, blockOwnerDeletion: true,
  }]);
});

test("StatefulSet reconciliation preserves user finalizers and removes its legacy retention finalizer", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resources = {
    statefulSets: registry.getByPlural("statefulsets", "apps", "v1")!,
    pods: registry.getByPlural("pods", "", "v1")!,
    claims: registry.getByPlural("persistentvolumeclaims", "", "v1")!,
    revisions: registry.getByPlural("controllerrevisions", "apps", "v1")!,
  };
  const set = await store.create(resources.statefulSets, {
    apiVersion: "apps/v1", kind: "StatefulSet",
    metadata: { name: "web", namespace: "default", uid: "set-uid",
      finalizers: ["example.com/keep", "apps.kubernetes.io/statefulset-pvc-retention"] },
    spec: { replicas: 0, serviceName: "web", selector: { matchLabels: { app: "web" } },
      template: { metadata: { labels: { app: "web" } }, spec: { containers: [{ name: "main", image: "test" }] } } },
  });
  const controller = new StatefulSetController(store, registry) as unknown as StatefulSetReconciliationAccess;
  await controller.reconcileStatefulSet(set, [], [], [], resources);
  assert.deepEqual((await store.get(resources.statefulSets, "default", "web"))?.metadata.finalizers, ["example.com/keep"]);
  const current = await store.get(resources.statefulSets, "default", "web");
  assert.ok(current);
  await controller.reconcileStatefulSet(current, [], [], [], resources);
  assert.deepEqual((await store.get(resources.statefulSets, "default", "web"))?.metadata.finalizers, ["example.com/keep"]);
});
