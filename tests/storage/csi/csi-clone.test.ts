import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
const driver = "example.csi.test";
const cloneFinalizer = "provisioner.storage.kubernetes.io/cloning-protection";

async function waitFor(check: () => Promise<boolean> | boolean): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail("CSI reconciliation did not finish");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

test("CSI clones bound claims and protects the source through binding", { timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "csi-clone-"));
  const server = new grpc.Server();
  const stop = new AbortController();
  let task: Promise<void> | undefined;
  const requests: Message[] = [];
  const deletions: Message[] = [];
  const errors: unknown[] = [];
  let wrongSource = false;
  try {
    const proto = fileURLToPath(new URL("../../../upstream/v1.37/csi/csi.proto", import.meta.url));
    const definition = protoLoader.loadSync(proto, { keepCase: true, longs: String, enums: String,
      defaults: true, arrays: true, objects: true, oneofs: true });
    const services = grpc.loadPackageDefinition(definition) as unknown as {
      csi: { v1: { Controller: grpc.ServiceClientConstructor; Identity: grpc.ServiceClientConstructor } };
    };
    const respond = (callback: grpc.sendUnaryData<object>, response: object): void => callback(null, response);
    server.addService(services.csi.v1.Identity.service, {
      getPluginCapabilities: (_call: grpc.ServerUnaryCall<object, object>, callback: grpc.sendUnaryData<object>) =>
        respond(callback, { capabilities: [] }),
    });
    server.addService(services.csi.v1.Controller.service, {
      controllerGetCapabilities: (_call: grpc.ServerUnaryCall<object, object>, callback: grpc.sendUnaryData<object>) =>
        respond(callback, { capabilities: ["CREATE_DELETE_VOLUME", "CLONE_VOLUME"].map((type) => ({ rpc: { type } })) }),
      createVolume: (call: grpc.ServerUnaryCall<Message, object>, callback: grpc.sendUnaryData<object>) => {
        requests.push(call.request);
        const source = call.request.volume_content_source as { volume: { volume_id: string } };
        respond(callback, { volume: { volume_id: "new-" + String(call.request.name), capacity_bytes: "2147483648",
          content_source: { volume: { volume_id: wrongSource ? "wrong" : source.volume.volume_id } } } });
      },
      deleteVolume: (call: grpc.ServerUnaryCall<Message, object>, callback: grpc.sendUnaryData<object>) => {
        deletions.push(call.request);
        respond(callback, {});
      },
    });
    const socket = "unix://" + join(directory, "csi.sock");
    await new Promise<void>((resolve, reject) => server.bindAsync(socket, grpc.ServerCredentials.createInsecure(),
      (error) => error === null ? resolve() : reject(error)));
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    const claims = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
    const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
    const classes = registry.getByPlural("storageclasses", "storage.k8s.io", "v1")!;
    const claim = (name: string, uid: string, spec: Message, status?: Message): KubernetesObject => ({
      apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name, namespace: "ns", uid,
        finalizers: ["kubernetes.io/pvc-protection"] }, spec: { storageClassName: "fast", accessModes: ["ReadWriteOnce"],
        resources: { requests: { storage: "1Gi" } }, ...spec }, ...(status === undefined ? {} : { status }),
    });
    await store.create(classes, { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
      provisioner: driver, reclaimPolicy: "Delete", volumeBindingMode: "Immediate" });
    await store.create(claims, claim("source", "source-uid", { volumeName: "source-pv" }, { phase: "Bound" }));
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "source-pv", uid: "pv-uid" },
      spec: { volumeMode: "Filesystem", claimRef: { name: "source", namespace: "ns", uid: "source-uid" },
        csi: { driver, volumeHandle: "source-handle" } }, status: { phase: "Bound" } });
    await store.create(claims, claim("copy", "copy-uid", { volumeName: "", dataSource: { kind: "PersistentVolumeClaim", name: "source" } }));
    task = new CsiControllerManager(store, registry, { endpoints: { [driver]: socket, "ebs.csi.aws.com": socket }, retryIntervalMs: 50,
      requestTimeoutMs: 2_000, onError: (error) => errors.push(error) }).run(stop.signal);
    await waitFor(async () => (await store.get(volumes, undefined, "pvc-copy-uid")) !== undefined);
    assert.equal(requests.length, 1);
    assert.deepEqual((requests[0]?.volume_content_source as { volume: Message }).volume.volume_id, "source-handle");
    assert.ok((await store.get(claims, "ns", "source"))?.metadata.finalizers?.includes(cloneFinalizer));
    assert.ok((await store.get(volumes, undefined, "pvc-copy-uid"))?.metadata.finalizers?.includes("kubernetes.io/pv-protection"));
    const copy = (await store.get(claims, "ns", "copy"))!;
    await store.update(claims, { ...copy, spec: { ...copy.spec, volumeName: "pvc-copy-uid" }, status: { phase: "Bound" } },
      copy.metadata.resourceVersion);
    await waitFor(async () => !(await store.get(claims, "ns", "source"))?.metadata.finalizers?.includes(cloneFinalizer));
    const cloned = (await store.get(volumes, undefined, "pvc-copy-uid"))!;
    await store.update(volumes, { ...cloned, metadata: { ...cloned.metadata, deletionTimestamp: new Date().toISOString() },
      status: { phase: "Bound" } }, cloned.metadata.resourceVersion);
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(deletions.length, 0);
    const boundCopy = (await store.get(claims, "ns", "copy"))!;
    await store.delete(claims, "ns", "copy", boundCopy.metadata.resourceVersion);
    const deleting = (await store.get(volumes, undefined, "pvc-copy-uid"))!;
    await store.update(volumes, { ...deleting, status: { phase: "Released" } }, deleting.metadata.resourceVersion);
    await waitFor(() => deletions.length > 0);
    assert.equal(deletions[0]?.volume_id, "new-pvc-copy-uid");
    await store.create(claims, claim("active", "active-uid", { volumeName: "active-pv" }, { phase: "Bound" }));
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "active-pv", uid: "active-pv-uid", finalizers: ["external-provisioner.volume.kubernetes.io/finalizer"],
      annotations: { "pv.kubernetes.io/provisioned-by": driver },
    }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name: "active", namespace: "ns", uid: "active-uid" },
      csi: { driver, volumeHandle: "active-handle" } }, status: { phase: "Released" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "auto-pv", uid: "auto-pv-uid", finalizers: ["external-provisioner.volume.kubernetes.io/finalizer"],
      annotations: { "pv.kubernetes.io/provisioned-by": driver },
    }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name: "gone", namespace: "ns", uid: "gone-uid" },
      csi: { driver, volumeHandle: "auto-handle" } }, status: { phase: "Released" } });
    await waitFor(async () => deletions.some((request) => request.volume_id === "auto-handle") &&
      (await store.get(volumes, undefined, "auto-pv")) === undefined);
    assert.equal((await store.get(volumes, undefined, "active-pv"))?.metadata.deletionTimestamp, undefined);
    assert.ok(!deletions.some((request) => request.volume_id === "active-handle"));
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "policy-pv", uid: "policy-pv-uid", finalizers: ["example.test/keep"],
      annotations: { "pv.kubernetes.io/provisioned-by": driver },
    }, spec: { persistentVolumeReclaimPolicy: "Retain", claimRef: { name: "policy", namespace: "ns", uid: "policy-uid" },
      csi: { driver, volumeHandle: "policy-handle" } }, status: { phase: "Bound" } });
    let policyVolume = (await store.get(volumes, undefined, "policy-pv"))!;
    await store.update(volumes, { ...policyVolume, spec: { ...policyVolume.spec, persistentVolumeReclaimPolicy: "Delete" } },
      policyVolume.metadata.resourceVersion);
    const hasProtection = async () => (await store.get(volumes, undefined, "policy-pv"))?.metadata.finalizers
      ?.includes("external-provisioner.volume.kubernetes.io/finalizer") === true;
    await waitFor(hasProtection);
    policyVolume = (await store.get(volumes, undefined, "policy-pv"))!;
    await store.update(volumes, { ...policyVolume, spec: { ...policyVolume.spec, persistentVolumeReclaimPolicy: "Retain" } },
      policyVolume.metadata.resourceVersion);
    await waitFor(async () => !(await hasProtection()));
    assert.deepEqual((await store.get(volumes, undefined, "policy-pv"))?.metadata.finalizers, ["example.test/keep"]);
    assert.ok(!deletions.some((request) => request.volume_id === "policy-handle"));
    const protection = "external-provisioner.volume.kubernetes.io/finalizer";
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "retained-deleting", uid: "retained-deleting-uid", finalizers: [protection], deletionTimestamp: new Date().toISOString(),
    }, spec: { persistentVolumeReclaimPolicy: "Retain", csi: { driver, volumeHandle: "retained-handle" } }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "available", uid: "available-uid",
    }, spec: { persistentVolumeReclaimPolicy: "Delete", csi: { driver, volumeHandle: "available-handle" } }, status: { phase: "Available" } });
    await waitFor(async () => (await store.get(volumes, undefined, "retained-deleting")) === undefined);
    assert.equal((await store.get(volumes, undefined, "available"))?.metadata.finalizers, undefined);
    assert.ok(!deletions.some((request) => request.volume_id === "retained-handle" || request.volume_id === "available-handle"));
    const sources = [
      { name: "static", source: { csi: { driver, volumeHandle: "static-handle" } }, annotations: {} as Record<string, string> },
      { name: "migrated", source: { awsElasticBlockStore: { volumeID: "aws://us-east-1a/vol-123" } },
        annotations: { "pv.kubernetes.io/provisioned-by": "kubernetes.io/aws-ebs", "pv.kubernetes.io/migrated-to": "ebs.csi.aws.com" } },
    ];
    for (const { name, source, annotations } of sources) {
      await store.create(claims, claim(name, name + "-uid", { volumeName: name + "-pv" }, { phase: "Bound" }));
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
        name: name + "-pv", uid: name + "-pv-uid", annotations,
      }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name, namespace: "ns", uid: name + "-uid" },
        ...source }, status: { phase: "Bound" } });
    }
    await waitFor(async () => (await store.get(volumes, undefined, "static-pv"))?.metadata.finalizers?.includes(protection) === true &&
      (await store.get(volumes, undefined, "migrated-pv"))?.metadata.finalizers?.includes(protection) === true);
    for (const { name } of sources) {
      const volume = (await store.get(volumes, undefined, name + "-pv"))!;
      await store.update(volumes, { ...volume, metadata: { ...volume.metadata, deletionTimestamp: new Date().toISOString() },
        status: { phase: "Released" } }, volume.metadata.resourceVersion);
    }
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.ok(!deletions.some((request) => request.volume_id === "static-handle" || request.volume_id === "vol-123"));
    for (const { name } of sources) {
      const sourceClaim = (await store.get(claims, "ns", name))!;
      await store.delete(claims, "ns", name, sourceClaim.metadata.resourceVersion);
    }
    await waitFor(async () => (await store.get(volumes, undefined, "static-pv")) === undefined &&
      (await store.get(volumes, undefined, "migrated-pv")) === undefined);
    assert.ok(deletions.some((request) => request.volume_id === "static-handle"));
    assert.ok(deletions.some((request) => request.volume_id === "vol-123"));
    wrongSource = true;
    await store.create(claims, claim("bad-copy", "bad-uid", {
      dataSourceRef: { kind: "PersistentVolumeClaim", name: "source" },
    }));
    await waitFor(() => deletions.some((request) => request.volume_id === "new-pvc-bad-uid") &&
      errors.some((error) => String(error).includes("requested content source")));
    assert.equal(await store.get(volumes, undefined, "pvc-bad-uid"), undefined);
    assert.ok(errors.some((error) => String(error).includes("requested content source")));
  } finally {
    stop.abort();
    await task;
    server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});
