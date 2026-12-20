import assert from "node:assert/strict";
import { generateKeyPairSync } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { bootstrapSystemRbac } from "../src/auth/system-rbac-bootstrap.js";
import { RbacAuthorizer } from "../src/auth/rbac-authorizer.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { StaticPodManager } from "../src/node/static-pod-manager.js";
import type { PodRuntimeReconciler } from "../src/node/pod-runtime-reconciler.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

const node = { username: "system:node:worker", groups: ["system:nodes", "system:authenticated"] };

async function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const put = async (plural: string, object: KubernetesObject, group = "") => store.create(registry.getByPlural(plural, group)!, object);
  await put("nodes", { apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "node-uid" } });
  await put("pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "pod-uid" }, spec: {
    nodeName: "worker", serviceAccountName: "app", imagePullSecrets: [{ name: "pull" }],
    containers: [{ name: "app", env: [{ valueFrom: { secretKeyRef: { name: "env" } } }] }],
    initContainers: [{ name: "init", envFrom: [{ configMapRef: { name: "init-config" } }] }],
    ephemeralContainers: [{ name: "debug", envFrom: [{ secretRef: { name: "debug-secret" } }] }],
    volumes: [{ name: "claim", persistentVolumeClaim: { claimName: "claim" } },
      { name: "scratch", ephemeral: { volumeClaimTemplate: {} } },
      { name: "config", projected: { sources: [{ configMap: { name: "projected" } }, { serviceAccountToken: { audience: "api" } }] } }],
    resourceClaims: [{ name: "device", resourceClaimName: "device-claim" }],
  } });
  await put("pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "other", namespace: "ns", uid: "other-uid" },
    spec: { nodeName: "other", serviceAccountName: "other", volumes: [{ name: "s", secret: { secretName: "other-secret" } }] } });
  await put("pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "mirror", namespace: "ns", uid: "mirror-uid",
    annotations: { "kubernetes.io/config.mirror": "hash" } }, spec: { nodeName: "worker", serviceAccountName: "mirror-account",
    volumes: [{ name: "s", secret: { secretName: "mirror-secret" } }] } });
  await put("persistentvolumes", { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" }, spec: {
    claimRef: { namespace: "ns", name: "claim" }, csi: { driver: "driver", volumeHandle: "handle",
      nodeStageSecretRef: { namespace: "storage", name: "stage" }, controllerPublishSecretRef: { namespace: "storage", name: "controller" } },
  } });
  await put("volumeattachments", { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: { name: "attachment" },
    spec: { nodeName: "worker" } }, "storage.k8s.io");
  await put("resourceslices", { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: { name: "slice" },
    spec: { nodeName: "worker" } }, "resource.k8s.io");
  await bootstrapSystemRbac(store, registry);
  return { store, registry, auth: new RbacAuthorizer(store, registry) };
}

test("node access follows Pod, volume and device relationships", async () => {
  const { auth } = await fixture();
  const allowed = (resource: string, name: string, namespace?: string, group = "") =>
    auth.isAllowed(node, { verb: "get", group, resource, name, ...(namespace === undefined ? {} : { namespace }) });
  for (const secret of ["pull", "env", "debug-secret"]) assert.equal(await allowed("secrets", secret, "ns"), true);
  for (const secret of ["other-secret", "mirror-secret", "stage"]) assert.equal(await allowed("secrets", secret, "ns"), false);
  assert.equal(await allowed("secrets", "stage", "storage"), true);
  assert.equal(await allowed("secrets", "controller", "storage"), false);
  assert.equal(await allowed("configmaps", "init-config", "ns"), true);
  assert.equal(await allowed("configmaps", "projected", "ns"), true);
  assert.equal(await allowed("persistentvolumeclaims", "app-scratch", "ns"), true);
  assert.equal(await allowed("persistentvolumes", "pv"), true);
  assert.equal(await allowed("resourceclaims", "device-claim", "ns", "resource.k8s.io"), true);
  assert.equal(await allowed("volumeattachments", "attachment", undefined, "storage.k8s.io"), true);
  assert.equal(await allowed("resourceslices", "slice", undefined, "resource.k8s.io"), true);
  assert.equal(await allowed("serviceaccounts", "app", "ns"), true);
  assert.equal(await allowed("serviceaccounts", "mirror-account", "ns"), false);
  assert.equal(await auth.isAllowed(node, { verb: "list", group: "", resource: "pods" }), false);
  assert.equal(await auth.isAllowed(node, { verb: "watch", group: "", resource: "pods", fieldSelector: "spec.nodeName=worker" }), true);
  assert.equal(await auth.isAllowed(node, { verb: "watch", group: "", resource: "pods", fieldSelector: "spec.nodeName=other" }), false);
  assert.equal(await auth.isAllowed(node, { verb: "list", group: "", resource: "secrets", namespace: "ns" }), false);
  assert.equal(await auth.isAllowed(node, { verb: "list", group: "", resource: "secrets", namespace: "ns", name: "env",
    fieldSelector: "metadata.name=env" }), true);
  assert.equal(await auth.isAllowed(node, { verb: "list", group: "", resource: "secrets", name: "env" }), false);
  assert.equal(await auth.isAllowed(node, { verb: "get", group: "", resource: "nodes", name: "other" }), false);
  assert.equal(await auth.isAllowed(node, { verb: "create", group: "", resource: "serviceaccounts", subresource: "token", namespace: "ns", name: "other" }), false);
});

test("bootstrap replaces only the old default network bindings", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io")!;
  for (const name of ["system:dns", "system:node-network-policy"]) {
    await store.create(bindings, {
      apiVersion: "rbac.authorization.k8s.io/v1", kind: "ClusterRoleBinding",
      metadata: { name, labels: { "kubernetes.io/bootstrapping": "rbac-defaults" },
        annotations: { "rbac.authorization.kubernetes.io/autoupdate": "true" } },
      roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name },
      subjects: [{ apiGroup: "rbac.authorization.k8s.io", kind: "Group", name: "system:nodes" },
        ...(name === "system:dns" ? [{ apiGroup: "rbac.authorization.k8s.io", kind: "Group", name: "custom" }] : [])],
    });
  }
  await bootstrapSystemRbac(store, registry);
  assert.ok(await store.get(bindings, undefined, "system:dns"));
  assert.equal(await store.get(bindings, undefined, "system:node-network-policy"), undefined);
  await bootstrapSystemRbac(store, registry);
  assert.ok(await store.get(bindings, undefined, "system:dns"));
  assert.equal(await store.get(bindings, undefined, "system:node-network-policy"), undefined);
});

test("node admission restricts writes and Pod-bound token audiences", async () => {
  const { auth, registry } = await fixture();
  const restriction = auth.nodeRestriction;
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!, claims = registry.getByPlural("persistentvolumeclaims")!;
  const original: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "worker", labels: { "kubernetes.io/hostname": "worker" } }, spec: {} };
  await restriction.write(node, nodes, original, undefined);
  await assert.rejects(restriction.write(node, nodes, { ...original, metadata: { name: "other" } }, undefined), ApiError);
  await assert.rejects(restriction.write(node, nodes, { ...original, metadata: { ...original.metadata,
    labels: { ...original.metadata.labels, "node-restriction.kubernetes.io/trusted": "yes" } } }, original), ApiError);
  await assert.rejects(restriction.write(node, nodes, { ...original, metadata: { ...original.metadata,
    labels: { ...original.metadata.labels, "node-role.kubernetes.io/worker": "" } } }, undefined), ApiError);
  await assert.rejects(restriction.write(node, nodes, { ...original, spec: { taints: [{ key: "dedicated" }] } }, original), ApiError);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns" },
    spec: { nodeName: "worker" }, status: { resourceClaimStatuses: [] } };
  await restriction.write(node, pods, { ...pod, status: { ...pod.status, phase: "Running" } }, pod, "status");
  await assert.rejects(restriction.write(node, pods, { ...pod, status: { resourceClaimStatuses: [{ name: "device" }] } }, pod, "status"), ApiError);
  const pvc: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "data", namespace: "ns", resourceVersion: "1", managedFields: [{ manager: "test" }] },
    spec: { storageClassName: "fast" },
    status: { phase: "Bound", capacity: { storage: "1Gi" }, conditions: [{ type: "Resizing", status: "True" }],
      allocatedResourceStatuses: { storage: "ControllerResizeInProgress" }, allocatedResources: { storage: "2Gi" } },
  };
  const pvcStatus = structuredClone(pvc);
  pvcStatus.metadata.resourceVersion = "2";
  pvcStatus.metadata.managedFields = [{ manager: "other" }];
  pvcStatus.status = { ...pvc.status, capacity: { storage: "2Gi" }, conditions: [],
    allocatedResourceStatuses: { storage: "NodeResizePending" }, allocatedResources: { storage: "3Gi" } };
  await restriction.write(node, claims, pvcStatus, pvc, "status");
  await assert.rejects(restriction.write(node, claims, {
    ...pvcStatus, status: { ...pvcStatus.status, phase: "Lost" },
  }, pvc, "status"), ApiError);
  const otherPod = { ...pod, spec: { nodeName: "other" } };
  await assert.rejects(restriction.write(node, pods, otherPod, otherPod, "status"), ApiError);
  await assert.rejects(restriction.write(node, pods, pod, undefined), ApiError);
  const mirror = { ...pod, metadata: { ...pod.metadata, annotations: { "kubernetes.io/config.mirror": "hash" },
    ownerReferences: [{ apiVersion: "v1", kind: "Node", name: "worker", uid: "node-uid", controller: true }] },
    spec: { nodeName: "worker", volumes: [{ name: "scratch", emptyDir: {} }] } };
  await restriction.write(node, pods, mirror, undefined);
  await assert.rejects(restriction.write(node, pods, { ...mirror, spec: { ...mirror.spec,
    volumes: [{ name: "secret", secret: { secretName: "secret" } }] } }, undefined), ApiError);
  const token = (audience: string) => ({ spec: { audiences: [audience], boundObjectRef: {
    apiVersion: "v1", kind: "Pod", name: "app", uid: "pod-uid",
  } } });
  await restriction.token(node, "ns", "app", token("api"), async () => false);
  await assert.rejects(restriction.token(node, "ns", "app", token("other"), async () => false), ApiError);
  await restriction.token(node, "ns", "app", token("other"), async () => true);
  await assert.rejects(restriction.token(node, "ns", "other", token("api"), async () => true), ApiError);
  await assert.rejects(restriction.token(node, "ns", "app", { spec: {} }, async () => true), ApiError);
});

test("node credentials can register, renew leases and request only bound tokens through the API", async () => {
  const directory = await mkdtemp(join(tmpdir(), "node-auth-"));
  const tokenFile = join(directory, "tokens.csv"), keyFile = join(directory, "key.pem");
  const key = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey;
  await writeFile(tokenFile, "node-token,system:node:worker,,system:nodes\n");
  await writeFile(keyFile, key.export({ type: "pkcs8", format: "pem" }));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token", tokenAuthFile: tokenFile,
    serviceAccountSigningKeyFile: keyFile, serviceAccountIssuer: "https://api.example.test" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = `http://127.0.0.1:${address.port}`;
  const send = (path: string, method = "GET", body?: unknown, token = "node-token") => fetch(base + path, {
    method, headers: { authorization: "Bearer " + token, "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const expect = async (response: Response, status: number) => assert.equal(response.status, status, await response.text());
  try {
    const registry = server.registry;
    const accounts = registry.getByPlural("serviceaccounts")!, pods = registry.getByPlural("pods")!;
    await server.store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount", metadata: { name: "app", namespace: "default", uid: "sa-uid" } });
    await server.store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "default", uid: "pod-uid" },
      spec: { nodeName: "worker", serviceAccountName: "app", volumes: [{ name: "token", projected: { sources: [{ serviceAccountToken: { path: "token" } }] } }] } });
    await server.store.create(registry.getByPlural("secrets")!, { apiVersion: "v1", kind: "Secret", metadata: { name: "unused", namespace: "default" } });
    await expect(await send("/api/v1/nodes", "POST", { apiVersion: "v1", kind: "Node", metadata: { name: "worker", labels: { "kubernetes.io/hostname": "worker" } } }), 201);
    await expect(await send("/api/v1/nodes", "POST", { apiVersion: "v1", kind: "Node", metadata: { name: "other" } }), 403);
    await expect(await send("/api/v1/pods"), 403);
    await expect(await send("/api/v1/pods?fieldSelector=spec.nodeName%3Dworker"), 200);
    await expect(await send("/api/v1/namespaces/default/secrets/unused"), 403);
    await expect(await send("/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases", "POST", { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
      metadata: { name: "worker", namespace: "kube-node-lease" }, spec: { holderIdentity: "worker" } }), 201);
    await expect(await send("/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases", "POST", { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
      metadata: { name: "other", namespace: "kube-node-lease" }, spec: { holderIdentity: "other" } }), 403);
    const tokenPath = "/api/v1/namespaces/default/serviceaccounts/app/token";
    const tokenRequest = { apiVersion: "authentication.k8s.io/v1", kind: "TokenRequest", spec: {
      boundObjectRef: { apiVersion: "v1", kind: "Pod", name: "app", uid: "pod-uid" },
    } };
    await expect(await send(tokenPath, "POST", tokenRequest), 201);
    await expect(await send(tokenPath, "POST", { ...tokenRequest, spec: {} }), 403);
    await expect(await send(tokenPath, "POST", { ...tokenRequest, spec: { ...tokenRequest.spec, audiences: ["other"] } }), 403);
    const manifest = join(directory, "static.json");
    await writeFile(manifest, JSON.stringify({ apiVersion: "v1", kind: "Pod", metadata: { name: "static", namespace: "default" },
      spec: { containers: [{ name: "app", image: "example/app" }] } }));
    const runtime = { reconcile: async () => undefined, terminatePod: async () => undefined } as unknown as PodRuntimeReconciler;
    const staticPods = new StaticPodManager(new KubernetesApiClient(base, "node-token"), runtime, { nodeName: "worker", manifestPath: manifest });
    const signal = new AbortController().signal;
    await staticPods.sync(signal);
    const mirror = await server.store.get(pods, "default", "static-worker");
    assert.ok(mirror?.metadata.annotations?.["kubernetes.io/config.mirror"]);
    await writeFile(manifest, "");
    await staticPods.sync(signal);
    assert.equal(await server.store.get(pods, "default", "static-worker"), undefined);
  } finally {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});
