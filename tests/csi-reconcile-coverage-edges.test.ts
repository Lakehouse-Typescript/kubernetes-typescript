import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { CsiControllerManager } from "../src/cluster/csi-controller-manager.js";
import { csiAttachmentName } from "../src/storage/csi-identifiers.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

type RecordValue = Record<string, unknown>;
type ReconcileProbe = {
  clients: Map<string, object>;
  reconcile(signal: AbortSignal): Promise<void>;
};

function setup(options: { onError?: (error: unknown) => void } = {}) {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const resource = (plural: string, group = "") => registry.getByPlural(plural, group, "v1")!;
  const resources = {
    pods: resource("pods"),
    claims: resource("persistentvolumeclaims"),
    volumes: resource("persistentvolumes"),
    attachments: resource("volumeattachments", "storage.k8s.io"),
  };
  const manager = new CsiControllerManager(store, registry, options) as unknown as ReconcileProbe;
  return { registry, store, resources, manager };
}

function object(kind: string, name: string, spec: RecordValue, namespace?: string,
  metadata: Record<string, unknown> = {}): KubernetesObject {
  return {
    apiVersion: kind === "VolumeAttachment" ? "storage.k8s.io/v1" : "v1",
    kind,
    metadata: { name, ...(namespace === undefined ? {} : { namespace }), ...metadata },
    spec,
  };
}

test("CSI reports malformed sources and recovers from a concurrent attachment create", async () => {
  const errors: unknown[] = [];
  const f = setup({ onError: (error) => errors.push(error) });
  const driver = "example.csi.test";
  const originalCreate = f.store.create.bind(f.store);
  let raced = false;
  f.store.create = async (resource, value) => {
    if (resource.kind === "VolumeAttachment" && !raced) {
      raced = true;
      await originalCreate(resource, value);
      throw Object.assign(new Error("attachment appeared concurrently"), { reason: "AlreadyExists" });
    }
    return originalCreate(resource, value);
  };
  try {
    await f.store.create(f.resources.volumes, object("PersistentVolume", "invalid-aws", {
      awsElasticBlockStore: { volumeID: "aws://broken/path/extra" },
    }));
    await f.store.create(f.resources.volumes, object("PersistentVolume", "good", {
      csi: { driver, volumeHandle: "disk-1" },
    }));
    await f.store.create(f.resources.claims, object("PersistentVolumeClaim", "bad-claim", { volumeName: "invalid-aws" }, "ns"));
    await f.store.create(f.resources.claims, object("PersistentVolumeClaim", "good-claim", { volumeName: "good" }, "ns"));
    await f.store.create(f.resources.pods, object("Pod", "pod", { nodeName: "worker", volumes: [
      { name: "bad", persistentVolumeClaim: { claimName: "bad-claim" } },
      { name: "invalid-inline", azureDisk: { kind: "Shared", diskURI: "disk" } },
      { name: "good", persistentVolumeClaim: { claimName: "good-claim" } },
    ] }, "ns"));

    await f.manager.reconcile(new AbortController().signal);

    assert.equal(raced, true);
    assert.equal((await f.store.list(f.resources.attachments)).items.length, 1);
    assert.ok(errors.some((error) => /Invalid AWS EBS volume ID/.test(String(error))));
    assert.ok(errors.some((error) => /Azure Disk kind Shared/.test(String(error))));
  } finally {
    await f.store.close();
  }
});

test("CSI orphan cleanup protects an attached volume and reports missing detach sources", async () => {
  const f = setup();
  const driver = "example.csi.test";
  f.manager.clients.set(driver, {});
  try {
    const handle = "orphan-disk";
    await f.store.create(f.resources.volumes, object("PersistentVolume", "orphan-pv", {
      csi: { driver, volumeHandle: handle },
    }));
    const orphanName = csiAttachmentName(handle, driver, "worker");
    await f.store.create(f.resources.attachments, object("VolumeAttachment", orphanName, {
      attacher: driver, nodeName: "worker", source: { persistentVolumeName: "orphan-pv" },
    }, undefined, { status: undefined }));
    const attached = await f.store.get(f.resources.attachments, undefined, orphanName);
    assert.ok(attached);
    await f.store.update(f.resources.attachments, { ...attached, status: { attached: true } }, attached.metadata.resourceVersion);

    await f.store.create(f.resources.attachments, {
      ...object("VolumeAttachment", "missing-volume", {
        attacher: driver, nodeName: "worker", source: { persistentVolumeName: "gone" },
      }, undefined, { deletionTimestamp: "2026-12-20T00:00:00Z", finalizers: ["external-attacher/example-csi-test"] }),
      status: { attached: true },
    });

    await f.manager.reconcile(new AbortController().signal);

    const protectedOrphan = await f.store.get(f.resources.attachments, undefined, orphanName);
    assert.ok(protectedOrphan?.metadata.deletionTimestamp);
    assert.ok(protectedOrphan?.metadata.finalizers?.includes("external-attacher/example-csi-test"));
    const missingSource = await f.store.get(f.resources.attachments, undefined, "missing-volume");
    assert.match(String((missingSource?.status?.detachError as RecordValue)?.message), /source is unavailable/);
  } finally {
    await f.store.close();
  }
});

test("CSI attachment resolution reports storage read failures and stops reconciliation", async () => {
  const errors: unknown[] = [];
  const f = setup({ onError: (error) => errors.push(error) });
  const internal = f.manager as unknown as {
    resolveAttachmentVolume(volumeResource: ResourceDefinition, attachment: KubernetesObject): Promise<unknown>;
  };
  f.store.get = async () => { throw new Error("storage read failed"); };
  try {
    const resolved = await internal.resolveAttachmentVolume(f.resources.volumes, object("VolumeAttachment", "attach", {
      attacher: "example.csi.test", nodeName: "worker", source: { persistentVolumeName: "disk" },
    }));
    assert.equal(resolved, undefined);
    assert.deepEqual(errors.map((error) => String(error)), ["Error: storage read failed"]);
  } finally { await f.store.close(); }
});
