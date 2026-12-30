import assert from "node:assert/strict";
import { status as grpcStatus } from "@grpc/grpc-js";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { csiAttachmentName } from "../../../src/storage/csi-identifiers.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type RecordValue = Record<string, unknown>;
type ReconcileProbe = {
  clients: Map<string, object>;
  reconcile(signal: AbortSignal): Promise<void>;
  isFinalGroupSnapshotError(error: unknown): boolean;
  csiTimestampNanoseconds(value: unknown): number | undefined;
  attach(...args: unknown[]): Promise<void>;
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
    nodes: resource("csinodes", "storage.k8s.io"),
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

function signalWithAbortReads(reads: boolean[]): AbortSignal {
  let index = 0;
  return new Proxy(new AbortController().signal, {
    get(target, property) {
      if (property === "aborted") return reads[index++] ?? true;
      return Reflect.get(target, property, target) as unknown;
    },
  }) as AbortSignal;
}

test("CSI group snapshot error classification and timestamp parsing handle malformed values", async () => {
  const f = setup();
  try {
    assert.equal(f.manager.isFinalGroupSnapshotError(new Error("missing status")), false);
    assert.equal(f.manager.isFinalGroupSnapshotError({ code: "13" }), false);
    assert.equal(f.manager.isFinalGroupSnapshotError({ code: grpcStatus.UNAVAILABLE }), false);
    assert.equal(f.manager.isFinalGroupSnapshotError({ code: grpcStatus.INTERNAL }), true);

    assert.equal(f.manager.csiTimestampNanoseconds({ seconds: 3, nanos: 7 }), 3_000_000_007);
    assert.equal(f.manager.csiTimestampNanoseconds({ nanos: 5 }), 5);
    assert.equal(f.manager.csiTimestampNanoseconds({ seconds: "bad", nanos: 0 }), undefined);
    assert.equal(f.manager.csiTimestampNanoseconds({ seconds: "0", nanos: 1.5 }), undefined);
    assert.equal(f.manager.csiTimestampNanoseconds("malformed"), undefined);
  } finally {
    await f.store.close();
  }
});

test("CSI attachments encode supported persistent volume access modes", async () => {
  const f = setup();
  const published: RecordValue[] = [];
  const client = {
    controllerPublishVolume(request: unknown, _metadata: unknown, _options: unknown,
      callback: (error: Error | null, response: RecordValue) => void) {
      published.push(request as RecordValue);
      callback(null, { publish_context: {} });
      return { cancel() {} };
    },
  };
  const driver = "example.csi.test";
  try {
    const scenarios: Array<[string, number, boolean]> = [
      ["ReadWriteOncePod", 6, false], ["ReadWriteMany", 5, false], ["ReadOnlyMany", 3, false],
      ["ReadWriteOnce", 1, true],
    ];
    for (const [index, [accessMode, expected, block]] of scenarios.entries()) {
      const name = "volume-" + index;
      const volume = await f.store.create(f.resources.volumes, object("PersistentVolume", name, {
        accessModes: [accessMode], ...(block ? { volumeMode: "Block" } : {}), csi: { driver, volumeHandle: name },
      }));
      const attachment = await f.store.create(f.resources.attachments, object("VolumeAttachment", "attachment-" + index, {
        attacher: driver, nodeName: "worker", source: { persistentVolumeName: name },
      }, undefined, { status: { attached: false } }));

      await f.manager.attach(f.resources.attachments, f.resources.volumes, f.resources.nodes, attachment, {
        name: attachment.metadata.name!, driver, nodeName: "worker", nodeId: "worker-id",
        persistentVolumeName: name, volumeHandle: name, readOnly: false,
      }, client, new AbortController().signal);

      const capability = published[index]?.volume_capability as RecordValue | undefined;
      assert.equal((capability?.access_mode as RecordValue | undefined)?.mode, expected, accessMode);
      assert.equal(capability?.block !== undefined, block, accessMode);
      assert.ok((await f.store.get(f.resources.volumes, undefined, name))?.metadata.finalizers?.length);
      assert.equal(volume.metadata.finalizers, undefined);
    }
  } finally {
    await f.store.close();
  }
});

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

test("CSI reconciliation stops when cancellation arrives between its attachment passes", async () => {
  const f = setup();
  const driver = "example.csi.test";
  try {
    await f.store.create(f.resources.volumes, object("PersistentVolume", "disk", {
      csi: { driver, volumeHandle: "disk-handle" },
    }));
    await f.store.create(f.resources.claims, object("PersistentVolumeClaim", "claim", { volumeName: "disk" }, "ns"));
    await f.store.create(f.resources.pods, object("Pod", "pod", {
      nodeName: "worker", volumes: [{ name: "disk", persistentVolumeClaim: { claimName: "claim" } }],
    }, "ns"));

    await f.manager.reconcile(signalWithAbortReads([false, true]));
    assert.deepEqual((await f.store.list(f.resources.attachments)).items, []);

    await f.store.create(f.resources.attachments, object("VolumeAttachment", "stale", {
      attacher: driver, nodeName: "old-worker", source: { persistentVolumeName: "disk" },
    }));
    await f.manager.reconcile(signalWithAbortReads([false, false, true]));

    assert.ok(await f.store.get(f.resources.attachments, undefined,
      csiAttachmentName("disk-handle", driver, "worker")));
    assert.ok(await f.store.get(f.resources.attachments, undefined, "stale"));
  } finally {
    await f.store.close();
  }
});

test("CSI attachment create failures are reported and vanished AlreadyExists races are skipped", async () => {
  const driver = "example.csi.test";
  const prepareDesiredAttachment = async (f: ReturnType<typeof setup>) => {
    await f.store.create(f.resources.volumes, object("PersistentVolume", "disk", {
      csi: { driver, volumeHandle: "disk-handle" },
    }));
    await f.store.create(f.resources.claims, object("PersistentVolumeClaim", "claim", { volumeName: "disk" }, "ns"));
    await f.store.create(f.resources.pods, object("Pod", "pod", {
      nodeName: "worker", volumes: [{ name: "disk", persistentVolumeClaim: { claimName: "claim" } }],
    }, "ns"));
  };

  const errors: unknown[] = [];
  const failure = setup({ onError: (error) => errors.push(error) });
  const originalFailureCreate = failure.store.create.bind(failure.store);
  failure.store.create = async (resource, value) => {
    if (resource.kind === "VolumeAttachment") throw new Error("attachment storage unavailable");
    return originalFailureCreate(resource, value);
  };
  try {
    await prepareDesiredAttachment(failure);
    await failure.manager.reconcile(new AbortController().signal);
    assert.match(String(errors[0]), /attachment storage unavailable/);
  } finally {
    await failure.store.close();
  }

  const raced = setup();
  const originalRacedCreate = raced.store.create.bind(raced.store);
  const originalRacedGet = raced.store.get.bind(raced.store);
  raced.store.create = async (resource, value) => {
    if (resource.kind === "VolumeAttachment") {
      throw Object.assign(new Error("attachment was removed during create"), { reason: "AlreadyExists" });
    }
    return originalRacedCreate(resource, value);
  };
  raced.store.get = async (resource, namespace, name) => {
    if (resource.kind === "VolumeAttachment" && name === csiAttachmentName("disk-handle", driver, "worker")) {
      return undefined;
    }
    return originalRacedGet(resource, namespace, name);
  };
  try {
    await prepareDesiredAttachment(raced);
    await raced.manager.reconcile(new AbortController().signal);
    assert.deepEqual((await raced.store.list(raced.resources.attachments)).items, []);
  } finally {
    await raced.store.close();
  }
});

test("CSI orphan cleanup skips unnamed, vanished, driverless, and unprotected deleting attachments", async () => {
  const f = setup();
  const driver = "example.csi.test";
  f.manager.clients.set(driver, {});
  const originalList = f.store.list.bind(f.store);
  let injectedUnnamedAttachment = false;
  f.store.list = async (...args) => {
    const snapshot = await originalList(...args);
    if (args[0].kind !== "VolumeAttachment" || injectedUnnamedAttachment) return snapshot;
    injectedUnnamedAttachment = true;
    return {
      ...snapshot,
      items: [...snapshot.items, {
        apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: {}, spec: {},
      }],
    };
  };
  const originalGet = f.store.get.bind(f.store);
  f.store.get = async (resource, namespace, name) => {
    if (resource.kind === "VolumeAttachment" && name === "vanished") return undefined;
    return originalGet(resource, namespace, name);
  };
  try {
    await f.store.create(f.resources.volumes, object("PersistentVolume", "disk", {
      csi: { driver, volumeHandle: "disk-handle" },
    }));
    await f.store.create(f.resources.attachments, object("VolumeAttachment", "driverless", { nodeName: "worker" }));
    await f.store.create(f.resources.attachments, object("VolumeAttachment", "vanished", { attacher: driver }));
    await f.store.create(f.resources.attachments, object("VolumeAttachment", "external-deleting", {
      attacher: driver, nodeName: "worker", source: { persistentVolumeName: "disk" },
    }, undefined, { deletionTimestamp: "2026-12-20T00:00:00Z" }));

    await f.manager.reconcile(new AbortController().signal);

    const deleting = await originalGet(f.resources.attachments, undefined, "external-deleting");
    assert.equal(deleting?.metadata.deletionTimestamp, "2026-12-20T00:00:00Z");
    assert.equal(deleting?.status?.detached, undefined);
    assert.equal(injectedUnnamedAttachment, true);
  } finally {
    await f.store.close();
  }
});
