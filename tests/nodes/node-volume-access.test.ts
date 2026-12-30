import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import type { UserInfo } from "../../src/auth/authentication.js";
import { NodeAuthorization } from "../../src/auth/node-authorization.js";
import { NodeRestriction } from "../../src/auth/node-restriction.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();
const nodeUser: UserInfo = { username: "system:node:worker", groups: ["system:nodes"] };
const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
const isForbidden = (error: unknown): boolean => error instanceof ApiError && error.reason === "Forbidden";

async function podWithVolumes(store: MemoryObjectStore, volumes: unknown[], node = "worker"): Promise<void> {
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" },
    spec: { nodeName: node, containers: [{ name: "app" }], volumes } });
}

async function claimedVolume(store: MemoryObjectStore, spec: Record<string, unknown>, annotations: Record<string, string> = {}): Promise<void> {
  await store.create(registry.getByPlural("persistentvolumeclaims")!, { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns" }, spec: { volumeName: "pv" } });
  await store.create(registry.getByPlural("persistentvolumes")!, { apiVersion: "v1", kind: "PersistentVolume",
    metadata: { name: "pv", annotations }, spec: { claimRef: { namespace: "ns", name: "claim" }, ...spec } });
}

async function visibleSecrets(spec: Record<string, unknown>, options: { annotations?: Record<string, string>; node?: string } = {}): Promise<string[]> {
  const store = new MemoryObjectStore();
  try {
    await podWithVolumes(store, [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }], options.node);
    await claimedVolume(store, spec, options.annotations);
    const authorization = new NodeAuthorization(store, registry);
    const visible: string[] = [];
    for (const namespace of ["ns", "storage", "default"]) {
      for (const name of ["secret", "controller", "unrelated"]) {
        if (await authorization.allows("worker", { verb: "get", group: "", resource: "secrets", namespace, name })) visible.push(namespace + "/" + name);
      }
    }
    return visible;
  } finally { await store.close(); }
}

test("a node reads the Secrets of in-tree persistent volumes used by its Pods", async () => {
  for (const source of ["cephfs", "flexVolume", "rbd", "scaleIO", "iscsi"]) {
    assert.deepEqual(await visibleSecrets({ [source]: { secretRef: { name: "secret" } } }), ["ns/secret"], source);
    assert.deepEqual(await visibleSecrets({ [source]: { secretRef: { name: "secret", namespace: "storage" } } }), ["storage/secret"], source);
    assert.deepEqual(await visibleSecrets({ [source]: { secretRef: { name: "secret" } } }, { node: "other" }), [], source);
    assert.deepEqual(await visibleSecrets({ [source]: {} }), [], source);
  }
  // These sources have no default namespace.
  for (const source of ["cinder", "storageos"]) {
    assert.deepEqual(await visibleSecrets({ [source]: { secretRef: { name: "secret", namespace: "storage" } } }), ["storage/secret"], source);
    assert.deepEqual(await visibleSecrets({ [source]: { secretRef: { name: "secret" } } }), [], source);
  }
  assert.deepEqual(await visibleSecrets({ azureFile: { secretName: "secret", shareName: "share" } }), ["ns/secret"]);
  assert.deepEqual(await visibleSecrets({ azureFile: { secretName: "secret", secretNamespace: "storage", shareName: "share" } }), ["storage/secret"]);
});

test("a node does not read Secrets used only by storage controllers", async () => {
  const secret = { name: "secret", namespace: "storage" }, controller = { name: "controller", namespace: "storage" };
  for (const key of ["nodePublishSecretRef", "nodeStageSecretRef", "nodeExpandSecretRef"]) {
    assert.deepEqual(await visibleSecrets({ csi: { driver: "example.csi", [key]: secret,
      controllerPublishSecretRef: controller, controllerExpandSecretRef: controller } }), ["storage/secret"], key);
  }
  assert.deepEqual(await visibleSecrets({ portworxVolume: { volumeID: "disk" } }, { annotations: {
    "openstorage.io/auth-secret-name": "secret", "openstorage.io/auth-secret-namespace": "storage" } }), []);
});

function mirrorPod(volume: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "mirror", namespace: "kube-system",
    annotations: { "kubernetes.io/config.mirror": "hash" },
    ownerReferences: [{ apiVersion: "v1", kind: "Node", name: "worker", uid: "node-uid", controller: true }] },
  spec: { nodeName: "worker", volumes: [{ name: "data", ...volume }] } };
}

test("mirror Pods may use volumes that do not refer to API objects", async () => {
  const store = new MemoryObjectStore();
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "node-uid" } });
  const restriction = new NodeRestriction(store, registry);
  const write = (volume: Record<string, unknown>) => restriction.write(nodeUser, pods, mirrorPod(volume), undefined);
  try {
    for (const source of ["awsElasticBlockStore", "azureDisk", "cephfs", "cinder", "downwardAPI", "emptyDir", "fc", "flexVolume", "flocker",
      "gcePersistentDisk", "gitRepo", "hostPath", "image", "iscsi", "nfs", "photonPersistentDisk", "portworxVolume", "quobyte", "rbd",
      "scaleIO", "storageos", "vsphereVolume"]) await write({ [source]: {} });
    for (const source of ["cephfs", "cinder", "flexVolume", "iscsi", "rbd", "scaleIO", "storageos"]) {
      await assert.rejects(write({ [source]: { secretRef: { name: "secret" } } }), isForbidden, source);
    }
    for (const volume of [{ secret: { secretName: "secret" } }, { configMap: { name: "config" } }, { csi: { driver: "example.csi" } },
      { persistentVolumeClaim: { claimName: "claim" } }, { ephemeral: {} }, { azureFile: { secretName: "secret" } },
      { glusterfs: { endpoints: "gluster" } }, { projected: { sources: [{ secret: { name: "secret" } }] } }, { futureVolume: {} }]) {
      await assert.rejects(write(volume), isForbidden, JSON.stringify(volume));
    }
  } finally { await store.close(); }
});

test("token audiences of migrated in-tree volumes come from their CSI driver", async () => {
  const request = { spec: { audiences: ["storage"], boundObjectRef: { apiVersion: "v1", kind: "Pod", name: "app", uid: "pod-uid" } } };
  const token = async (volume: Record<string, unknown>, driver: string | undefined, spec?: Record<string, unknown>, fallback = false) => {
    const store = new MemoryObjectStore();
    let checks = 0;
    try {
      await podWithVolumes(store, [{ name: "data", ...volume }]);
      if (spec !== undefined) await claimedVolume(store, spec);
      if (driver !== undefined) {
        await store.create(registry.getByPlural("csidrivers", "storage.k8s.io")!, { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver",
          metadata: { name: driver }, spec: { tokenRequests: driver === "file.csi.azure.com" || driver === "disk.csi.azure.com" ? [{ audience: "storage" }] : [] } });
      }
      await new NodeRestriction(store, registry).token(nodeUser, "ns", "default", request, async () => { checks += 1; return fallback; });
      return checks;
    } finally { await store.close(); }
  };
  const claim = { persistentVolumeClaim: { claimName: "claim" } };
  const azureFile = { azureFile: { secretName: "secret", shareName: "share" } };
  assert.equal(await token(claim, "file.csi.azure.com", azureFile), 0);
  assert.equal(await token(azureFile, "file.csi.azure.com"), 0);
  assert.equal(await token({ azureDisk: { diskName: "disk", diskURI: "/disk", kind: "Managed" } }, "disk.csi.azure.com"), 0);

  // The authorizer decides only when every volume could be checked.
  assert.equal(await token(claim, "example.csi", { csi: { driver: "example.csi" } }, true), 1);
  assert.equal(await token({ emptyDir: {} }, undefined, undefined, true), 1);
  await assert.rejects(token(claim, "example.csi", { csi: { driver: "example.csi" } }), isForbidden);
  await assert.rejects(token(claim, undefined, undefined, true), isForbidden);
  await assert.rejects(token(claim, undefined, { csi: { driver: "missing.csi" } }, true), isForbidden);
  await assert.rejects(token(azureFile, undefined, undefined, true), isForbidden);
});

test("NodeRestriction treats unset and empty lists as equal", async () => {
  const store = new MemoryObjectStore();
  const restriction = new NodeRestriction(store, registry);
  const node = (metadata: Record<string, unknown>, spec: Record<string, unknown>): KubernetesObject =>
    ({ apiVersion: "v1", kind: "Node", metadata: { name: "worker", ...metadata }, spec });
  const pod = (metadata: Record<string, unknown>, status: Record<string, unknown>): KubernetesObject =>
    ({ apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", ...metadata }, spec: { nodeName: "worker" }, status });
  try {
    await restriction.write(nodeUser, nodes, node({ ownerReferences: [] }, { taints: [] }), node({}, {}));
    await restriction.write(nodeUser, pods, pod({ labels: {} }, { resourceClaimStatuses: [] }), pod({}, {}), "status");
    await assert.rejects(restriction.write(nodeUser, nodes, node({}, { taints: [{ key: "a", effect: "NoSchedule" }] }), node({}, {})), isForbidden);
    await assert.rejects(restriction.write(nodeUser, nodes, node({}, { configSource: {} }), node({}, {})), isForbidden);
    await assert.rejects(restriction.write(nodeUser, pods, pod({ labels: { a: "" } }, {}), pod({}, {}), "status"), isForbidden);
    await assert.rejects(restriction.write(nodeUser, pods, pod({}, { extendedResourceClaimStatus: {} }), pod({}, {}), "status"), isForbidden);
  } finally { await store.close(); }
});
