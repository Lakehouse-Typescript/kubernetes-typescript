import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { access, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PersistentVolumeController } from "../../../src/cluster/persistent-volume-controller.js";
import { reclaimHostPath } from "../../../src/storage/host-path-reclaim.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function waitFor(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail("volume reclamation did not finish");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

test("unbound claims receive the Pending phase", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore(), stop = new AbortController();
  const claims = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
  await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "waiting", namespace: "ns" },
    spec: { storageClassName: "", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
  const running = new PersistentVolumeController(store, registry).run(stop.signal);
  try {
    await waitFor(async () => (await store.get(claims, "ns", "waiting"))?.status?.phase === "Pending");
  } finally {
    stop.abort();
    await running;
  }
});

test("an empty claim volume name remains eligible for binding", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
  const claims = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
  const stop = new AbortController();
  await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk", uid: "disk-uid" },
    spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], storageClassName: "",
      persistentVolumeReclaimPolicy: "Retain", hostPath: { path: "/tmp/unused" } }, status: { phase: "Available" } });
  await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "reserved", uid: "reserved-uid" },
    spec: { claimRef: { name: "future", namespace: "ns" }, persistentVolumeReclaimPolicy: "Delete" },
    status: { phase: "Released", message: "old" } });
  await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
    name: "claim", namespace: "ns", uid: "claim-uid",
  }, spec: { volumeName: "", storageClassName: "", accessModes: ["ReadWriteOnce"],
    resources: { requests: { storage: "1Gi" } } }, status: { phase: "Pending" } });
  const task = new PersistentVolumeController(store, registry).run(stop.signal);
  try {
    await waitFor(async () => (await store.get(claims, "ns", "claim"))?.status?.phase === "Bound");
    await waitFor(async () => (await store.get(volumes, undefined, "reserved"))?.status?.phase === "Available");
    assert.equal((await store.get(claims, "ns", "claim"))?.spec?.volumeName, "disk");
    assert.equal((await store.get(volumes, undefined, "disk"))?.status?.phase, "Bound");
    assert.equal((await store.get(volumes, undefined, "reserved"))?.status?.message, undefined);
  } finally {
    stop.abort();
    await task;
  }
});

test("hostPath reclamation stays within the local test directory", async () => {
  const directory = await mkdtemp("/tmp/kubernetes-typescript-reclaim-");
  try {
    const data = join(directory, "data"), link = join(directory, "link");
    await mkdir(data);
    await writeFile(join(data, "marker"), "kept");
    await symlink(data, link);
    await assert.rejects(reclaimHostPath(link), /regular path/);
    const parentLink = join(directory, "parent-link");
    await symlink(process.cwd(), parentLink);
    await assert.rejects(reclaimHostPath(join(parentLink, "package.json")), /beneath \/tmp/);
    await assert.rejects(reclaimHostPath("relative-path"), /beneath \/tmp/);
    assert.equal(await readFile(join(data, "marker"), "utf8"), "kept");
    await reclaimHostPath(data);
    await assert.rejects(access(data));
    await reclaimHostPath(data);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("hostPath reclamation rejects paths outside /tmp and ignores missing paths", async () => {
  await assert.rejects(reclaimHostPath("relative-path"), /beneath \/tmp/);
  await assert.rejects(reclaimHostPath("/etc/passwd"), /beneath \/tmp/);
  await reclaimHostPath(join("/tmp", `kubernetes-typescript-missing-${randomUUID()}`));
});

test("volume migration annotations and deletion finalizers follow the provisioner", { timeout: 10_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
  const external = "external-provisioner.volume.kubernetes.io/finalizer", internal = "kubernetes.io/pv-controller";
  const stop = new AbortController(), errors: unknown[] = [];
  for (const [name, provisioner] of [["migrated", "kubernetes.io/aws-ebs"], ["in-tree", "kubernetes.io/host-path"]]) {
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name, uid: name + "-uid", finalizers: [external, internal, "example.test/keep"],
      annotations: { "pv.kubernetes.io/provisioned-by": provisioner!, "pv.kubernetes.io/migrated-to": "old-driver" },
    }, spec: { persistentVolumeReclaimPolicy: "Retain" }, status: { phase: "Available" } });
  }
  const task = new PersistentVolumeController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  try {
    await waitFor(async () => (await store.get(volumes, undefined, "migrated"))?.metadata.annotations?.["pv.kubernetes.io/migrated-to"] === "ebs.csi.aws.com" &&
      (await store.get(volumes, undefined, "in-tree"))?.metadata.annotations?.["pv.kubernetes.io/migrated-to"] === undefined);
    assert.deepEqual((await store.get(volumes, undefined, "migrated"))?.metadata.finalizers, [external, "example.test/keep"]);
    assert.deepEqual((await store.get(volumes, undefined, "in-tree"))?.metadata.finalizers, ["example.test/keep"]);
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await task;
  }
});

test("reclaiming released volumes respects policy and external provisioners", { timeout: 10_000 }, async () => {
  const directory = await mkdtemp("/tmp/kubernetes-typescript-reclaim-");
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
  const claims = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
  const stop = new AbortController(), errors: unknown[] = [];
  let task: Promise<void> | undefined;
  const volume = (name: string, source: Record<string, unknown>, policy = "Delete", annotations?: Record<string, string>): KubernetesObject => ({
    apiVersion: "v1", kind: "PersistentVolume", metadata: { name, uid: name + "-uid", ...(annotations ? { annotations } : {}) },
    spec: { persistentVolumeReclaimPolicy: policy, claimRef: { name: "claim", namespace: "ns", uid: "old-uid" }, ...source },
    status: { phase: "Bound" },
  });
  try {
    const data = join(directory, "data"), retained = join(directory, "retained");
    await mkdir(data);
    await mkdir(retained);
    await writeFile(join(data, "marker"), "delete");
    await writeFile(join(retained, "marker"), "keep");
    await store.create(volumes, volume("local", { hostPath: { path: data } }));
    await store.create(volumes, volume("retained", { hostPath: { path: retained } }, "Retain"));
    await store.create(volumes, volume("csi", { csi: { driver: "example.test", volumeHandle: "handle" } }));
    await store.create(volumes, volume("external", { hostPath: { path: retained } }, "Delete", {
      "pv.kubernetes.io/provisioned-by": "example.test",
    }));
    await store.create(volumes, volume("migrated", { hostPath: { path: retained } }, "Delete", {
      "pv.kubernetes.io/migrated-to": "example.test",
    }));
    await store.create(volumes, volume("unsupported", { nfs: { server: "example.test", path: "/export" } }));
    await store.create(volumes, volume("unknown-plugin", { hostPath: { path: retained } }, "Delete", {
      "pv.kubernetes.io/provisioned-by": "kubernetes.io/unknown",
    }));
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim", namespace: "ns", uid: "new-uid" },
      spec: { volumeName: "another-volume" }, status: { phase: "Bound" } });
    task = new PersistentVolumeController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    await waitFor(async () => (await store.get(volumes, undefined, "local")) === undefined &&
      (await store.get(volumes, undefined, "unsupported"))?.status?.phase === "Failed" &&
      (await store.get(volumes, undefined, "unknown-plugin"))?.status?.phase === "Failed");
    await assert.rejects(access(data));
    assert.equal(await readFile(join(retained, "marker"), "utf8"), "keep");
    for (const name of ["retained", "csi", "external", "migrated"]) {
      const remaining = await store.get(volumes, undefined, name);
      assert.equal(remaining?.status?.phase, "Released", name);
      assert.equal(remaining?.metadata.deletionTimestamp, undefined, name);
    }
    assert.ok(errors.some((error) => String(error).includes("No volume deleter")));
  } finally {
    stop.abort();
    await task;
    await rm(directory, { recursive: true, force: true });
  }
});

test("displaced static volumes are unbound while dynamically provisioned volumes are reclaimed", { timeout: 10_000 }, async () => {
  const directory = await mkdtemp("/tmp/kubernetes-typescript-reclaim-");
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
  const claims = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
  const stop = new AbortController(), errors: unknown[] = [];
  let task: Promise<void> | undefined;
  try {
    const data = join(directory, "dynamic");
    await mkdir(data);
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "claim", namespace: "ns", uid: "claim-uid",
    }, spec: { volumeName: "chosen" }, status: { phase: "Bound" } });
    for (const [name, annotations] of [
      ["controller-bound", { "pv.kubernetes.io/bound-by-controller": "yes" }],
      ["user-bound", {}],
      ["dynamic", { "pv.kubernetes.io/provisioned-by": "kubernetes.io/host-path" }],
    ] as const) {
      await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
        name, uid: name + "-uid", annotations,
      }, spec: { persistentVolumeReclaimPolicy: "Delete", hostPath: { path: data },
        claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" } }, status: { phase: "Bound" } });
    }
    task = new PersistentVolumeController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    await waitFor(async () => (await store.get(volumes, undefined, "dynamic")) === undefined &&
      (await store.get(volumes, undefined, "controller-bound"))?.status?.phase === "Available" &&
      (await store.get(volumes, undefined, "user-bound"))?.status?.phase === "Available");
    const controllerBound = (await store.get(volumes, undefined, "controller-bound"))!;
    const userBound = (await store.get(volumes, undefined, "user-bound"))!;
    assert.equal(controllerBound.spec?.claimRef, undefined);
    assert.equal(controllerBound.metadata.annotations, undefined);
    assert.deepEqual(userBound.spec?.claimRef, { name: "claim", namespace: "ns" });
    await assert.rejects(access(data));
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await task;
    await rm(directory, { recursive: true, force: true });
  }
});

test("dynamic volume deletion protection follows reclaim policy and survives manual deletion", { timeout: 10_000 }, async () => {
  const directory = await mkdtemp("/tmp/kubernetes-typescript-reclaim-");
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const volumes = registry.getByPlural("persistentvolumes", "", "v1")!;
  const claims = registry.getByPlural("persistentvolumeclaims", "", "v1")!;
  const stop = new AbortController(), errors: unknown[] = [];
  const protection = "kubernetes.io/pv-controller";
  let task: Promise<void> | undefined;
  try {
    const path = join(directory, "data");
    await mkdir(path);
    await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
      name: "claim", namespace: "ns", uid: "claim-uid",
    }, spec: { volumeName: "disk" }, status: { phase: "Bound" } });
    await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: {
      name: "disk", uid: "disk-uid", finalizers: ["kubernetes.io/pv-protection", "example.test/keep"],
      annotations: { "pv.kubernetes.io/provisioned-by": "kubernetes.io/host-path" },
    }, spec: { persistentVolumeReclaimPolicy: "Delete", hostPath: { path },
      claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" } }, status: { phase: "Bound" } });
    task = new PersistentVolumeController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    const hasProtection = async () => (await store.get(volumes, undefined, "disk"))?.metadata.finalizers?.includes(protection) === true;
    await waitFor(hasProtection);
    let disk = (await store.get(volumes, undefined, "disk"))!;
    await store.update(volumes, { ...disk, spec: { ...disk.spec, persistentVolumeReclaimPolicy: "Retain" } }, disk.metadata.resourceVersion);
    await waitFor(async () => !(await hasProtection()));
    disk = (await store.get(volumes, undefined, "disk"))!;
    await store.update(volumes, { ...disk, spec: { ...disk.spec, persistentVolumeReclaimPolicy: "Delete" } }, disk.metadata.resourceVersion);
    await waitFor(hasProtection);
    disk = (await store.get(volumes, undefined, "disk"))!;
    await store.update(volumes, { ...disk, metadata: { ...disk.metadata, deletionTimestamp: new Date().toISOString() } }, disk.metadata.resourceVersion);
    const claim = (await store.get(claims, "ns", "claim"))!;
    await store.delete(claims, "ns", "claim", claim.metadata.resourceVersion);
    await waitFor(async () => !(await hasProtection()) &&
      (await store.get(volumes, undefined, "disk"))?.status?.phase === "Released");
    await assert.rejects(access(path));
    assert.deepEqual((await store.get(volumes, undefined, "disk"))?.metadata.finalizers,
      ["kubernetes.io/pv-protection", "example.test/keep"]);
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await task;
    await rm(directory, { recursive: true, force: true });
  }
});
