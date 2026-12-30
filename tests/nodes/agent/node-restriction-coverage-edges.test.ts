import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { NodeRestriction } from "../../../src/auth/node-restriction.js";
import type { UserInfo } from "../../../src/auth/authentication.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const runFile = promisify(execFile);
const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

const nodeUser: UserInfo = { username: "system:node:worker", groups: ["system:nodes"] };
const outsideUser: UserInfo = { username: "system:serviceaccount:default:reader", groups: ["system:authenticated"] };
const emptyNodeUser: UserInfo = { username: "system:node:", groups: ["system:nodes"] };

function fixture() {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  return { registry, store, restriction: new NodeRestriction(store, registry) };
}

function nodeObject(overrides: Partial<KubernetesObject> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name: "worker" }, spec: {}, ...overrides };
}

function mirrorPod(overrides: Partial<KubernetesObject> = {}): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: {
      name: "mirror",
      namespace: "kube-system",
      annotations: { "kubernetes.io/config.mirror": "hash" },
      ownerReferences: [{ apiVersion: "v1", kind: "Node", name: "worker", uid: "node-uid", controller: true }],
    },
    spec: { nodeName: "worker", volumes: [{ name: "scratch", emptyDir: {} }] },
    ...overrides,
  };
}

test("NodeRestriction covers Node identity, lifecycle and label boundaries", async () => {
  const { registry, restriction } = fixture();
  const nodes = registry.getByPlural("nodes")!;
  const original = nodeObject({ metadata: { name: "worker", labels: { "kubernetes.io/hostname": "worker", retired: "yes" } } });

  await restriction.write(outsideUser, nodes, nodeObject({ metadata: { name: "other" } }), undefined);
  await assert.rejects(restriction.write(emptyNodeUser, nodes, original, undefined), ApiError);
  await restriction.write(nodeUser, nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } }, undefined);
  const unchangedLabels = nodeObject({ metadata: { name: "worker", labels: { "example.net/preserved": "same" } } });
  await restriction.write(nodeUser, nodes, unchangedLabels, structuredClone(unchangedLabels));
  await restriction.write(nodeUser, nodes, original, undefined, undefined, "delete");
  await assert.rejects(restriction.write(nodeUser, nodes, nodeObject({ metadata: { name: "other" } }), undefined, undefined, "delete"), ApiError);

  const config = { apiVersion: "v1", kind: "Node", metadata: { name: "worker" },
    spec: { configSource: { configMap: { name: "bootstrap" } } } } satisfies KubernetesObject;
  await restriction.write(nodeUser, nodes, structuredClone(config), config);
  await assert.rejects(restriction.write(nodeUser, nodes, { ...config, spec: { configSource: { configMap: { name: "other" } } } }, config), ApiError);

  const allowedLabels = {
    "kubernetes.io/hostname": "worker-2",
    "kubelet.kubernetes.io/managed": "true",
    "node.kubernetes.io/instance-type": "small",
    "example.net/ordinary": "allowed",
    local: "allowed",
  };
  await restriction.write(nodeUser, nodes, nodeObject({ metadata: { name: "worker", labels: allowedLabels } }), original);
  await restriction.write(nodeUser, nodes, nodeObject({ metadata: { name: "worker" }, spec: {} }),
    nodeObject({ metadata: { name: "worker", labels: { retired: "yes" } } }));
  await assert.rejects(restriction.write(nodeUser, nodes, nodeObject({ metadata: {
    name: "worker", labels: { "example.kubernetes.io/private": "true" },
  } }), original), ApiError);
  await assert.rejects(restriction.write(nodeUser, nodes, nodeObject({ metadata: {
    name: "worker", labels: { "example.k8s.io/private": "true" },
  } }), original), ApiError);
  await assert.rejects(restriction.write(nodeUser, nodes, nodeObject({ metadata: {
    name: "worker", ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "changed", uid: "owner-uid" }],
  } }), nodeObject({ metadata: { name: "worker", ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: "old", uid: "owner-uid" }] } })), ApiError);
});

test("NodeRestriction rejects kubelet CSRs with a mismatched node common name", { skip: !opensslAvailable }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "node-restriction-csr-"));
  try {
    const keyPath = join(directory, "key.pem");
    const requestPath = join(directory, "request.pem");
    await runFile("openssl", ["req", "-new", "-newkey", "rsa:2048", "-nodes", "-keyout", keyPath,
      "-out", requestPath, "-subj", "/CN=system:node:other/O=system:nodes"]);
    const request = Buffer.from(await readFile(requestPath)).toString("base64");
    const { registry, restriction } = fixture();
    const resource = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io")!;
    await assert.rejects(restriction.write(nodeUser, resource, { apiVersion: "certificates.k8s.io/v1",
      kind: "CertificateSigningRequest", metadata: { name: "wrong-node" },
      spec: { signerName: "kubernetes.io/kube-apiserver-client-kubelet", request },
    }, undefined, undefined, "create"), ApiError);
    await assert.rejects(restriction.write(nodeUser, resource, { apiVersion: "certificates.k8s.io/v1",
      kind: "CertificateSigningRequest", metadata: { name: "invalid-request" },
      spec: { signerName: "kubernetes.io/kube-apiserver-client-kubelet", request: Buffer.from("invalid request").toString("base64") },
    }, undefined, undefined, "create"), ApiError);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("NodeRestriction covers Pod status, eviction, deletion and mirror reference shapes", async () => {
  const { registry, store, restriction } = fixture();
  const pods = registry.getByPlural("pods")!;
  const nodes = registry.getByPlural("nodes")!;
  await store.create(nodes, nodeObject({ metadata: { name: "worker", uid: "node-uid" } }));
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "local", namespace: "ns" }, spec: { nodeName: "worker" } });
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "local", namespace: "ns", labels: { app: "web" } },
    spec: { nodeName: "worker" }, status: { resourceClaimStatuses: [{ name: "device" }] } };

  await restriction.write(nodeUser, pods, { ...pod, status: { ...pod.status, phase: "Running" } }, pod, "status", "update");
  await restriction.write(nodeUser, pods, { ...pod, spec: { nodeName: "worker" } }, undefined, undefined, "delete");
  await restriction.write(nodeUser, pods, { apiVersion: "policy/v1", kind: "Eviction", metadata: { name: "local", namespace: "ns" } },
    undefined, "eviction", "create");
  await assert.rejects(restriction.write(nodeUser, pods, { ...pod, metadata: { ...pod.metadata, labels: { app: "changed" } } }, pod, "status", "update"), ApiError);
  await assert.rejects(restriction.write(nodeUser, pods, pod, { ...pod, spec: { nodeName: "elsewhere" } }, "status", "update"), ApiError);
  await assert.rejects(restriction.write(nodeUser, pods, { ...pod, spec: { nodeName: "elsewhere" } }, undefined, undefined, "delete"), ApiError);
  await assert.rejects(restriction.write(nodeUser, pods, { ...pod, metadata: { name: "missing", namespace: "ns" } }, undefined, "eviction", "create"), ApiError);
  await assert.rejects(restriction.write(nodeUser, pods, { apiVersion: "policy/v1", kind: "Eviction", metadata: { namespace: "ns" } },
    undefined, "eviction", "create"), ApiError);
  await assert.rejects(restriction.write(nodeUser, pods, pod, undefined, "exec", "create"), ApiError);
  await assert.rejects(restriction.write(nodeUser, pods, pod, pod, undefined, "update"), ApiError);

  await restriction.write(nodeUser, pods, mirrorPod(), undefined);
  const ownerlessMirror = mirrorPod();
  delete ownerlessMirror.metadata.ownerReferences;
  await assert.rejects(restriction.write(nodeUser, pods, ownerlessMirror, undefined), ApiError);
  await restriction.write(nodeUser, pods, mirrorPod({ spec: { nodeName: "worker", containers: [{ name: "app",
    envFrom: [{ configMapRef: null }], env: [{ valueFrom: { fieldRef: { fieldPath: "metadata.name" } } }] }] } }), undefined);
  await restriction.write(nodeUser, pods, mirrorPod({ spec: { nodeName: "worker", volumes: [{ name: "projected", projected: {
    sources: [{ downwardAPI: { items: [] } }, { downwardAPI: { items: [{ path: "name", fieldRef: { fieldPath: "metadata.name" } }] } }],
  } }] } }), undefined);
  for (const spec of [
    { nodeName: "worker", serviceAccountName: "default", volumes: [] },
    { nodeName: "worker", containers: [{ name: "app", envFrom: [{ secretRef: { name: "secret" } }] }] },
    { nodeName: "worker", containers: [{ name: "app", env: [{ valueFrom: { configMapKeyRef: { name: "config" } } }] }] },
    { nodeName: "worker", volumes: [{ name: "bad", emptyDir: {}, hostPath: { path: "/tmp" } }] },
    { nodeName: "worker", volumes: [{ name: "bad", projected: { sources: [{ secret: { name: "secret" } }] } }] },
  ]) await assert.rejects(restriction.write(nodeUser, pods, mirrorPod({ spec }), undefined), ApiError);
  await assert.rejects(restriction.write(nodeUser, pods, mirrorPod({ metadata: {
    name: "mirror", namespace: "kube-system", annotations: { "kubernetes.io/config.mirror": "hash" },
    ownerReferences: [{ apiVersion: "v1", kind: "Node", name: "worker", uid: "old-uid", controller: true }],
  } }), undefined), ApiError);

  const noNodeRegistry = { getByPlural(plural: string, group?: string, version?: string) {
    return plural === "nodes" ? undefined : registry.getByPlural(plural, group, version);
  } } as unknown as ResourceRegistry;
  await assert.rejects(new NodeRestriction(store, noNodeRegistry).write(nodeUser, pods, mirrorPod(), undefined), ApiError);
});

test("NodeRestriction validates PVC, Lease, CSINode and ResourceSlice writes", async () => {
  const { registry, restriction } = fixture();
  const pvcResource = registry.getByPlural("persistentvolumeclaims")!;
  const pvc: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "ns" },
    spec: { storageClassName: "fast" }, status: { phase: "Bound", capacity: { storage: "1Gi" } } };
  await restriction.write(nodeUser, pvcResource, { ...pvc, status: { ...pvc.status, capacity: { storage: "2Gi" } } }, pvc, "status", "update");
  await restriction.write(nodeUser, pvcResource, { ...pvc, status: undefined }, { ...pvc, status: undefined }, "status", "update");
  await assert.rejects(restriction.write(nodeUser, pvcResource, pvc, undefined, "status", "create"), ApiError);

  const leaseResource = registry.getByPlural("leases", "coordination.k8s.io")!;
  await restriction.write(nodeUser, leaseResource, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "worker", namespace: "kube-node-lease" } }, undefined);
  await assert.rejects(restriction.write(nodeUser, leaseResource, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "worker", namespace: "default" } }, undefined), ApiError);
  await assert.rejects(restriction.write(nodeUser, leaseResource, { apiVersion: "coordination.k8s.io/v1", kind: "Lease",
    metadata: { name: "other", namespace: "kube-node-lease" } }, undefined), ApiError);

  const csiNodeResource = registry.getByPlural("csinodes", "storage.k8s.io")!;
  const csiNode: KubernetesObject = { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "worker" }, spec: { drivers: [] } };
  await restriction.write(nodeUser, csiNodeResource, structuredClone(csiNode), csiNode, "status", "update");
  await restriction.write(nodeUser, csiNodeResource, csiNode, undefined);
  await assert.rejects(restriction.write(nodeUser, csiNodeResource, { ...csiNode, spec: { drivers: [{ name: "changed" }] } },
    csiNode, "status", "update"), ApiError);
  await assert.rejects(restriction.write(nodeUser, csiNodeResource, { ...csiNode, metadata: { name: "other" } }, undefined), ApiError);

  const sliceResource = registry.getByPlural("resourceslices", "resource.k8s.io")!;
  const slice: KubernetesObject = { apiVersion: "resource.k8s.io/v1", kind: "ResourceSlice", metadata: { name: "slice" }, spec: { nodeName: "worker" } };
  await restriction.write(nodeUser, sliceResource, slice, undefined);
  await assert.rejects(restriction.write(nodeUser, sliceResource, { ...slice, spec: { nodeName: "other" } }, undefined), ApiError);
  await assert.rejects(restriction.write(nodeUser, sliceResource, slice, { ...slice, spec: { nodeName: "other" } }, undefined, "update"), ApiError);
});

test("NodeRestriction enforces token bindings, audience rules, and CSI audience references", async () => {
  const { registry, store, restriction } = fixture();
  const pods = registry.getByPlural("pods")!;
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "token-pod", namespace: "ns", uid: "pod-uid" },
    spec: { nodeName: "worker", volumes: [{ name: "projected", projected: { sources: [
      { serviceAccountToken: { audience: "projected-audience" } },
      { serviceAccountToken: {} },
    ] } }, { name: "claim", persistentVolumeClaim: { claimName: "claim" } }] } });
  await store.create(registry.getByPlural("persistentvolumeclaims")!, { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns" }, spec: { volumeName: "pv" } });
  await store.create(registry.getByPlural("persistentvolumes")!, { apiVersion: "v1", kind: "PersistentVolume",
    metadata: { name: "pv" }, spec: { csi: { driver: "example.csi" } } });
  await store.create(registry.getByPlural("csidrivers", "storage.k8s.io")!, { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver",
    metadata: { name: "example.csi" }, spec: { tokenRequests: [{ audience: "csi-audience" }] } });

  const request = (name: string, audience?: unknown, uid = "pod-uid") => ({ spec: { audiences: audience === undefined ? [] : [audience],
    boundObjectRef: { apiVersion: "v1", kind: "Pod", name, uid } } });
  let checks = 0;
  const allowed = async () => { checks++; return true; };
  await restriction.token(outsideUser, "ns", "default", {}, allowed);
  await assert.rejects(restriction.token(emptyNodeUser, "ns", "default", {}, allowed), ApiError);
  await assert.rejects(restriction.token(nodeUser, "ns", "default", {}, allowed), ApiError);
  await assert.rejects(restriction.token(nodeUser, "ns", "default", { spec: {} }, allowed), ApiError);
  await assert.rejects(restriction.token(nodeUser, "ns", "default", request("token-pod", "api", "wrong-uid"), allowed), ApiError);
  await assert.rejects(restriction.token(nodeUser, "ns", "wrong-account", request("token-pod", "api"), allowed), ApiError);
  await restriction.token(nodeUser, "ns", "default", request("token-pod", "projected-audience"), allowed);
  await restriction.token(nodeUser, "ns", "default", request("token-pod", "csi-audience"), allowed);
  await restriction.token(nodeUser, "ns", "default", request("token-pod", "unreferenced"), allowed);
  await restriction.token(nodeUser, "ns", "default", request("token-pod"), allowed);
  await restriction.token(nodeUser, "ns", "default", { spec: { ...request("token-pod").spec, audiences: "malformed" } }, allowed);
  assert.equal(checks, 1);
  await assert.rejects(restriction.token(nodeUser, "ns", "default", request("token-pod", "denied"), async () => false), ApiError);
  await assert.rejects(restriction.token(nodeUser, "ns", "default", { ...request("token-pod", "a"), spec: {
    ...request("token-pod", "a").spec, audiences: ["a", "b"],
  } }, allowed), ApiError);
  await assert.rejects(restriction.token(nodeUser, "ns", "default", { ...request("token-pod", "a"), spec: {
    ...request("token-pod", "a").spec, audiences: [1],
  } }, allowed), ApiError);

  const unrestricted = new NodeRestriction(store, registry, false);
  await unrestricted.token(nodeUser, "ns", "default", { ...request("token-pod", "a"), spec: {
    ...request("token-pod", "a").spec, audiences: ["a", "b"],
  } }, allowed);

  const missingPodsRegistry = { getByPlural(plural: string, group?: string, version?: string) {
    return plural === "pods" ? undefined : registry.getByPlural(plural, group, version);
  } } as unknown as ResourceRegistry;
  await assert.rejects(new NodeRestriction(store, missingPodsRegistry).token(nodeUser, "ns", "default",
    request("token-pod", "api"), allowed), ApiError);

  const missingClaimsRegistry = { getByPlural(plural: string, group?: string, version?: string) {
    return plural === "persistentvolumeclaims" ? undefined : registry.getByPlural(plural, group, version);
  } } as unknown as ResourceRegistry;
  await assert.rejects(new NodeRestriction(store, missingClaimsRegistry).token(nodeUser, "ns", "default",
    request("token-pod", "unreferenced"), allowed), /persistentvolumeclaims claim not found/);

  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "direct-csi", namespace: "ns", uid: "csi-pod-uid" },
    spec: { nodeName: "worker", volumes: [{ name: "direct", csi: { driver: "missing.csi" } }] } });
  const missingDriversRegistry = { getByPlural(plural: string, group?: string, version?: string) {
    return plural === "csidrivers" ? undefined : registry.getByPlural(plural, group, version);
  } } as unknown as ResourceRegistry;
  await assert.rejects(new NodeRestriction(store, missingDriversRegistry).token(nodeUser, "ns", "default",
    request("direct-csi", "unreferenced", "csi-pod-uid"), allowed), /csidrivers missing.csi not found/);
});
