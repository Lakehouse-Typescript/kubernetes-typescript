import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { CsiControllerManager } from "../../../src/cluster/csi-controller-manager.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
function unary(handler: (request: Message) => Message) {
  return (request: Message, _metadata: unknown, _options: unknown, callback: (error: Error | null, response: Message) => void) => {
    queueMicrotask(() => {
      try { callback(null, handler(request)); } catch (error) { callback(error as Error, {}); }
    });
    return { cancel() {} };
  };
}

test("CSI deletion waits for claims and attachments, retries failures, and preserves other finalizers", async (context) => {
  let now = Date.now(), fail = true;
  context.mock.method(Date, "now", () => now);
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const protection = "external-provisioner.volume.kubernetes.io/finalizer";
  const errors: unknown[] = [], deletions: string[] = [];
  const manager = new CsiControllerManager(store, registry, { retryIntervalMs: 100, onError: (error) => errors.push(error) });
  const internal = manager as unknown as {
    clients: Map<string, object>;
    reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
      attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
  };
  internal.clients.set(driver, {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_VOLUME" } }] })),
    deleteVolume: unary((request) => {
      deletions.push(String(request.volume_id));
      if (fail) throw new Error("driver temporarily unavailable");
      return {};
    }),
  });
  const sync = () => internal.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, new AbortController().signal);
  const volume = async (name: string) => store.get(volumes, undefined, name);
  try {
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "ns", uid: "claim" },
      spec: { volumeName: "disk" }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "disk", uid: "volume", finalizers: ["example.test/keep"],
    }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name: "data", namespace: "ns", uid: "claim" },
      csi: { driver, volumeHandle: "handle" } }, status: { phase: "Bound" } });
    await sync();
    let disk = (await volume("disk"))!;
    assert.deepEqual(disk.metadata.finalizers, ["example.test/keep", protection]);
    await store.update(volumes, { ...disk, status: { phase: "Released" } });
    await sync();
    assert.equal((await volume("disk"))?.metadata.deletionTimestamp, undefined);
    await store.delete(claims, "ns", "data");
    await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment",
      metadata: { name: "attached" }, spec: { source: { persistentVolumeName: "disk" } } });
    await sync();
    assert.equal((await volume("disk"))?.metadata.deletionTimestamp, undefined);
    await store.delete(attachments, undefined, "attached");
    await sync();
    assert.ok((await volume("disk"))?.metadata.deletionTimestamp);
    await sync();
    assert.deepEqual(deletions, ["handle"]);
    assert.ok((await volume("disk"))?.metadata.finalizers?.includes(protection));
    assert.equal(errors.length, 1);
    await sync();
    assert.equal(deletions.length, 1);
    now += 101;
    fail = false;
    await sync();
    disk = (await volume("disk"))!;
    assert.deepEqual(disk.metadata.finalizers, ["example.test/keep"]);
    assert.deepEqual(deletions, ["handle", "handle"]);

    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "retained", uid: "retained", deletionTimestamp: new Date().toISOString(), finalizers: [protection],
    }, spec: { persistentVolumeReclaimPolicy: "Retain", csi: { driver, volumeHandle: "retained-handle" } }, status: { phase: "Released" } });
    await sync();
    assert.equal(await volume("retained"), undefined);
    assert.equal(deletions.length, 2);
  } finally { await store.close(); }
});

test("CSI removes its persistent-volume finalizer only when no attachment remains", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const finalizer = "external-attacher/example-csi-test";
  const manager = new CsiControllerManager(store, registry) as unknown as {
    clients: Map<string, object>;
    reconcilePersistentVolumeFinalizers(
      volumeResource: ResourceDefinition,
      attachmentResource: ResourceDefinition,
      signal: AbortSignal,
    ): Promise<void>;
  };
  manager.clients.set(driver, {});

  try {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "unattached", uid: "unattached", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
    }, spec: { csi: { driver, volumeHandle: "unattached-handle" } } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "keep-other", uid: "keep-other", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer, "example.test/keep"],
    }, spec: { csi: { driver, volumeHandle: "keep-handle" } } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "attached", uid: "attached", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
    }, spec: { csi: { driver, volumeHandle: "attached-handle" } } });
    await store.create(attachments, { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: { name: "active" },
      spec: { source: { persistentVolumeName: "attached" } } });

    await manager.reconcilePersistentVolumeFinalizers(volumes, attachments, new AbortController().signal);

    assert.equal(await store.get(volumes, undefined, "unattached"), undefined);
    assert.deepEqual((await store.get(volumes, undefined, "keep-other"))?.metadata.finalizers, ["example.test/keep"]);
    assert.deepEqual((await store.get(volumes, undefined, "attached"))?.metadata.finalizers, [finalizer]);
  } finally {
    await store.close();
  }
});

test("CSI deletion passes annotated Secret data and keeps invalid Secret references protected", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const secrets = registry.getByPlural("secrets")!;
  const finalizer = "external-provisioner.volume.kubernetes.io/finalizer";
  const errors: unknown[] = [], requests: Message[] = [];
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    clients: Map<string, object>;
    reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
      attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
  };
  manager.clients.set(driver, {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_VOLUME" } }] })),
    deleteVolume: unary((request) => { requests.push(request); return {}; }),
  });
  try {
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { name: "cleanup", namespace: "ops" },
      data: { token: Buffer.from("cleanup-token").toString("base64") } });
    for (const [name, annotations] of [
      ["complete", { "volume.kubernetes.io/provisioner-deletion-secret-name": "cleanup",
        "volume.kubernetes.io/provisioner-deletion-secret-namespace": "ops" }],
      ["incomplete", { "volume.kubernetes.io/provisioner-deletion-secret-name": "cleanup" }],
    ] as const) {
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
        name, uid: name, deletionTimestamp: new Date().toISOString(), finalizers: [finalizer], annotations,
      }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name: "old", namespace: "ns", uid: "old-claim" },
        csi: { driver, volumeHandle: name + "-handle" } }, status: { phase: "Released" } });
    }
    await manager.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, new AbortController().signal);

    assert.deepEqual(requests, [{ volume_id: "complete-handle", secrets: { token: "cleanup-token" } }]);
    assert.equal(await store.get(volumes, undefined, "complete"), undefined);
    assert.ok(await store.get(volumes, undefined, "incomplete"));
    assert.match(String(errors[0]), /incomplete CSI deletion Secret reference/);
  } finally {
    await store.close();
  }
});

test("CSI deletion stops on abort and skips snapshots without names", async () => {
  const registry = new ResourceRegistry();
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const unnamed = { apiVersion: "v1", kind: "PersistentVolume", metadata: {} } as KubernetesObject;
  const manager = Object.assign(Object.create(CsiControllerManager.prototype) as object, {
    store: {
      async list(resource: ResourceDefinition) {
        return { revision: "1", items: resource.plural === "persistentvolumes" ? [unnamed] : [] };
      },
    },
    clients: new Map<string, object>(), operations: new Map<string, Promise<void>>(),
  }) as unknown as {
    reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
      attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
  };

  await manager.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, new AbortController().signal);
  const aborted = new AbortController();
  aborted.abort();
  await manager.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, aborted.signal);
});

test("CSI deletion rechecks volume policy and phase before changing finalizers", async () => {
  const registry = new ResourceRegistry(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!;
  const volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const finalizer = "external-provisioner.volume.kubernetes.io/finalizer";
  const snapshot = (name: string, options: { policy: string; phase: string; finalizers?: string[] }): KubernetesObject => ({
    apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name, uid: name, ...(options.finalizers === undefined ? {} : { finalizers: options.finalizers }),
    },
    spec: { persistentVolumeReclaimPolicy: options.policy, csi: { driver, volumeHandle: name + "-handle" } },
    status: { phase: options.phase },
  });
  const deletingSnapshot = (name: string, policy: string, phase: string): KubernetesObject => {
    const object = snapshot(name, { policy, phase, finalizers: [finalizer] });
    return { ...object, metadata: { ...object.metadata, deletionTimestamp: new Date().toISOString() } };
  };
  const snapshots = [
    snapshot("policy-race", { policy: "Delete", phase: "Bound" }),
    snapshot("phase-race", { policy: "Delete", phase: "Released", finalizers: [finalizer] }),
    deletingSnapshot("retry-phase-race", "Delete", "Released"),
    { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "no-current-spec", uid: "no-current-spec",
      deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
      annotations: { "pv.kubernetes.io/migrated-to": driver } }, status: { phase: "Released" } } as KubernetesObject,
    deletingSnapshot("recycle-race", "Delete", "Released"),
  ];
  const latest = new Map([
    ["policy-race", snapshot("policy-race", { policy: "Retain", phase: "Bound" })],
    ["phase-race", snapshot("phase-race", { policy: "Delete", phase: "Bound", finalizers: [finalizer] })],
    ["retry-phase-race", deletingSnapshot("retry-phase-race", "Delete", "Bound")],
    ["no-current-spec", snapshots[3]!],
    ["recycle-race", deletingSnapshot("recycle-race", "Recycle", "Released")],
  ]);
  const reads: string[] = [], updatedNames: string[] = [], deletedNames: string[] = [];
  const manager = Object.assign(Object.create(CsiControllerManager.prototype) as object, {
    store: {
      async list(resource: ResourceDefinition) {
        return { revision: "1", items: resource.plural === "persistentvolumes" ? snapshots : [] };
      },
      async get(_resource: ResourceDefinition, _namespace: string | undefined, name: string) {
        reads.push(name);
        return latest.get(name);
      },
      async update(_resource: ResourceDefinition, object: KubernetesObject) { updatedNames.push(object.metadata.name ?? ""); return object; },
      async delete(_resource: ResourceDefinition, _namespace: string | undefined, name: string) { deletedNames.push(name); },
    },
    clients: new Map([[driver, {}]]),
    retryAfter: new Map<string, number>(), operations: new Map<string, Promise<void>>(),
  }) as unknown as {
    reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
      attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
  };

  await manager.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, new AbortController().signal);

  assert.deepEqual(reads, ["policy-race", "phase-race", "retry-phase-race", "no-current-spec", "recycle-race", "recycle-race"]);
  assert.deepEqual(updatedNames, ["recycle-race"]);
  assert.deepEqual(deletedNames, ["recycle-race"]);
});

test("CSI deletion removes protection from Recycle volumes and retains invalid candidates", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const finalizer = "external-provisioner.volume.kubernetes.io/finalizer";
  const manager = new CsiControllerManager(store, registry) as unknown as {
    clients: Map<string, object>;
    reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
      attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
  };
  manager.clients.set(driver, {});
  const addVolume = (name: string, volume: KubernetesObject) => store.create(volumes, volume);
  try {
    await addVolume("recycled", { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "recycled", uid: "recycled", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
    }, spec: { persistentVolumeReclaimPolicy: "Recycle", csi: { driver, volumeHandle: "recycled-handle" } },
    status: { phase: "Released" } });
    await addVolume("missing-reference", { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "missing-reference", uid: "missing-reference", finalizers: [finalizer],
    }, spec: { persistentVolumeReclaimPolicy: "Delete", csi: { driver, volumeHandle: "orphan-handle" } },
    status: { phase: "Released" } });
    await addVolume("unknown-policy", { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "unknown-policy", uid: "unknown-policy", finalizers: [finalizer],
    }, spec: { persistentVolumeReclaimPolicy: "Unknown", csi: { driver, volumeHandle: "unknown-handle" } },
    status: { phase: "Released" } });
    await addVolume("wrong-provisioner", { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "wrong-provisioner", uid: "wrong-provisioner",
      annotations: { "pv.kubernetes.io/provisioned-by": "another.csi.test" },
    }, spec: { persistentVolumeReclaimPolicy: "Delete", csi: { driver, volumeHandle: "wrong-handle" } },
    status: { phase: "Released" } });
    await addVolume("migrated-without-spec", { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "migrated-without-spec", uid: "migrated-without-spec",
      annotations: { "pv.kubernetes.io/migrated-to": driver },
    } });
    await addVolume("without-driver", { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "without-driver", uid: "without-driver",
    } });

    await manager.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, new AbortController().signal);

    assert.equal(await store.get(volumes, undefined, "recycled"), undefined);
    for (const name of ["missing-reference", "unknown-policy", "wrong-provisioner", "migrated-without-spec", "without-driver"]) {
      assert.ok(await store.get(volumes, undefined, name), name);
    }
  } finally {
    await store.close();
  }
});

test("CSI deletion reports missing capabilities, handles, and translated drivers", async () => {
  const registry = new ResourceRegistry(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const finalizer = "external-provisioner.volume.kubernetes.io/finalizer";
  for (const scenario of [
    { name: "missing-capability", capabilities: [] as string[], handle: "volume-handle", expected: /does not advertise CREATE_DELETE_VOLUME/ },
    { name: "missing-handle", capabilities: ["CREATE_DELETE_VOLUME"], handle: undefined, expected: /has no CSI volumeHandle/ },
  ]) {
    const store = new MemoryObjectStore();
    const errors: unknown[] = [];
    const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
      clients: Map<string, object>;
      reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
        attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
    };
    manager.clients.set(driver, {
      controllerGetCapabilities: unary(() => ({ capabilities: scenario.capabilities.map((type) => ({ rpc: { type } })) })),
      deleteVolume: unary(() => ({})),
    });
    try {
      for (const name of ["retry", "translated-driver"]) {
        const translatedDriver = name === "translated-driver";
        await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
          name, uid: name, deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
          ...(translatedDriver ? { annotations: { "pv.kubernetes.io/migrated-to": driver } } : {}),
        }, spec: {
          persistentVolumeReclaimPolicy: "Delete",
          claimRef: { name: "old", namespace: "ns", uid: "old-claim" },
          ...(translatedDriver ? {} : { csi: { driver, ...(scenario.handle === undefined ? {} : { volumeHandle: scenario.handle }) } }),
        }, status: { phase: "Released" } });
      }
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
        name: "missing-claim-uid", uid: "missing-claim-uid", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
      }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name: "old", namespace: "ns" },
        csi: { driver, volumeHandle: "unused" } }, status: { phase: "Released" } });

      await manager.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, new AbortController().signal);

      assert.equal(errors.length, 2);
      assert.ok(errors.some((error) => scenario.expected.test(String(error))));
      assert.ok(errors.some((error) => /does not match CSI driver/.test(String(error))));
      assert.ok((await store.get(volumes, undefined, "missing-claim-uid"))?.metadata.finalizers?.includes(finalizer));
    } finally {
      await store.close();
    }
  }
});

test("CSI deletion tolerates concurrent finalizer cleanup and aborted RPCs", async () => {
  const registry = new ResourceRegistry(), driver = "example.csi.test";
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const attachments = registry.getByPlural("volumeattachments", "storage.k8s.io", "v1")!;
  const finalizer = "external-provisioner.volume.kubernetes.io/finalizer";

  for (const latestFinalizers of [undefined, ["example.test/keep"]]) {
    const snapshot: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "disk", uid: "disk", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
    }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name: "old", namespace: "ns", uid: "old-claim" },
      csi: { driver, volumeHandle: "disk-handle" } }, status: { phase: "Released" } };
    const latest: KubernetesObject | undefined = latestFinalizers === undefined ? undefined : {
      ...snapshot, metadata: { ...snapshot.metadata, finalizers: latestFinalizers },
    };
    const reads = new Map<string, number>();
    let updates = 0, deletes = 0;
    const fakeStore = {
      async list(resource: ResourceDefinition) {
        return { revision: "1", items: resource.plural === "persistentvolumes" ? [snapshot] : [] };
      },
      async get(resource: ResourceDefinition, _namespace: string | undefined, name: string) {
        if (resource.plural === "persistentvolumeclaims") return undefined;
        const count = (reads.get(name) ?? 0) + 1;
        reads.set(name, count);
        return count === 1 ? snapshot : latest;
      },
      async update() { updates++; throw new Error("finalizers were already changed concurrently"); },
      async delete() { deletes++; },
    };
    const manager = new CsiControllerManager(fakeStore as never, registry) as unknown as {
      clients: Map<string, object>;
      reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
        attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
    };
    manager.clients.set(driver, {
      controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_VOLUME" } }] })),
      deleteVolume: unary(() => ({})),
    });

    await manager.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, new AbortController().signal);

    assert.equal(updates, 0);
    assert.equal(deletes, 0);
  }

  const store = new MemoryObjectStore();
  const errors: unknown[] = [];
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error) }) as unknown as {
    clients: Map<string, object>;
    reconcileProvisionedVolumeDeletion(claims: ResourceDefinition, volumes: ResourceDefinition,
      attachments: ResourceDefinition, signal: AbortSignal): Promise<void>;
  };
  const controller = new AbortController();
  manager.clients.set(driver, {
    controllerGetCapabilities: unary(() => ({ capabilities: [{ rpc: { type: "CREATE_DELETE_VOLUME" } }] })),
    deleteVolume: unary(() => { controller.abort(); throw new Error("connection closed"); }),
  });
  try {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "aborted", uid: "aborted", deletionTimestamp: new Date().toISOString(), finalizers: [finalizer],
    }, spec: { persistentVolumeReclaimPolicy: "Delete", claimRef: { name: "old", namespace: "ns", uid: "old-claim" },
      csi: { driver, volumeHandle: "aborted-handle" } }, status: { phase: "Released" } });

    await manager.reconcileProvisionedVolumeDeletion(claims, volumes, attachments, controller.signal);

    assert.deepEqual(errors, []);
    assert.ok(await store.get(volumes, undefined, "aborted"));
  } finally {
    await store.close();
  }
});
