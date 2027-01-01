import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import type { IscsiVolumeMounter } from "../../src/node/iscsi-volume.js";
import type { FlexVolumeMounter } from "../../src/node/flex-volume.js";
import type { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import type { LocalVolumeMounter } from "../../src/node/local-volume.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";

test("iSCSI volumes pass claim modes, mount options and secret data to the node mounter", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-iscsi-"));
  const calls: Array<Record<string, unknown>> = [];
  const source = { targetPortal: "storage.example:3260", iqn: "iqn.2020-01.example:disk", lun: 1,
    secretRef: { name: "chap", namespace: "storage" } };
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv", volumeMode: "Block" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" }, spec: {
    claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" }, iscsi: source, mountOptions: ["noatime"],
  } };
  const secret: KubernetesObject = { apiVersion: "v1", kind: "Secret", metadata: { name: "chap", namespace: "storage" },
    data: { username: Buffer.from("sample").toString("base64") } };
  const api = { async get(path: string) {
    if (path === "/api/v1/namespaces/ns/persistentvolumeclaims/claim") return claim;
    if (path === "/api/v1/persistentvolumes/pv") return volume;
    if (path === "/api/v1/namespaces/storage/secrets/chap") return secret;
    throw new Error("Unexpected request " + path);
  } };
  const mounter = { async prepare(input: Record<string, unknown>) {
    calls.push(input);
    return { path: input.targetPath, readOnly: input.readOnly, block: input.block };
  } };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, directory, {} as CsiNodePluginManager,
    "node", false, undefined, undefined, undefined, mounter as unknown as IscsiVolumeMounter);
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns", uid: "uid" },
    spec: { securityContext: { fsGroup: 1000 }, volumes: [
      { name: "inline", iscsi: { ...source, readOnly: true } },
      { name: "disk", persistentVolumeClaim: { claimName: "claim", readOnly: true } },
    ] } };
  try {
    const prepared = await manager.prepare(pod);
    assert.equal(calls.length, 2);
    assert.deepEqual(calls.map((call) => call.block), [false, true]);
    assert.deepEqual(calls.map((call) => call.readOnly), [true, true]);
    assert.deepEqual(calls.map((call) => call.secret), [{ username: "sample" }, { username: "sample" }]);
    assert.deepEqual(calls.map((call) => call.mountOptions), [[], ["noatime"]]);
    assert.equal(typeof calls[0]?.setOwnership, "function");
    assert.equal(prepared.volumes.get("inline")?.selinuxRelabel, true);
    assert.equal(prepared.volumes.get("disk")?.block, true);
    assert.equal(prepared.volumes.get("disk")?.selinuxRelabel, false);
    claim.spec!.volumeMode = "Unsupported";
    await assert.rejects(manager.prepare(pod), /unsupported volumeMode Unsupported/);
    claim.spec!.volumeMode = "Block";
    secret.data = { username: 1 };
    await assert.rejects(manager.prepare(pod), /non-string data entry/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("bound network, Fibre Channel, and FlexVolume sources reject incompatible modes and options", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-volume-source-limits-"));
  let claimMode = "Filesystem";
  let volumeSpec: Record<string, unknown> = {};
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" }, spec: {
    claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" },
  } };
  const api = { async get(path: string) {
    if (path.endsWith("/persistentvolumeclaims/claim")) return { ...claim, spec: { ...claim.spec, volumeMode: claimMode } };
    if (path.endsWith("/persistentvolumes/pv")) return { ...volume, spec: { ...volume.spec, ...volumeSpec } };
    throw new Error("Unexpected request " + path);
  } };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, directory, {} as CsiNodePluginManager, "node");
  const prepare = (uid: string) => manager.prepare({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "app", namespace: "ns", uid },
    spec: { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } });
  try {
    claimMode = "Block";
    volumeSpec = { nfs: { server: "storage.example", path: "/data" } };
    await assert.rejects(prepare("nfs-block"), /cannot use NFS in block mode/);

    claimMode = "Unsupported";
    volumeSpec = { fc: { wwids: ["3600123456789abcd"] } };
    await assert.rejects(prepare("fc-invalid-mode"), /unsupported volumeMode Unsupported/);

    claimMode = "Block";
    volumeSpec = { flexVolume: { driver: "vendor.example/flex" } };
    await assert.rejects(prepare("flex-block"), /FlexVolume does not support raw block volumes/);

    claimMode = "Filesystem";
    volumeSpec = { flexVolume: { driver: "vendor.example/flex" }, mountOptions: ["noatime"] };
    await assert.rejects(prepare("flex-options"), /Mount options are not supported for FlexVolume/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("bound volume setup checks source modes and applies local ownership only when needed", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-bound-volume-edges-"));
  let claimMode = "Filesystem";
  let volumeSpec: Record<string, unknown> = {};
  let csiDriverSpec: Record<string, unknown> = {};
  let localMount: Record<string, unknown> | undefined;
  const ownershipCalls: Array<[string, number]> = [];
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" }, spec: {
    claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" },
  } };
  const api = { async get(path: string) {
    if (path.endsWith("/persistentvolumeclaims/claim")) return { ...claim, spec: { ...claim.spec, volumeMode: claimMode } };
    if (path.endsWith("/persistentvolumes/pv")) return { ...volume, spec: { ...volume.spec, ...volumeSpec } };
    if (path.includes("/csidrivers/")) return { spec: csiDriverSpec };
    throw new Error("Unexpected request " + path);
  } };
  const localMounter = { async mount(input: Record<string, unknown>) { localMount = input; return String(input.target); } };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, directory,
    { getDriver: () => ({}) } as unknown as CsiNodePluginManager, "node", false, undefined, undefined,
    localMounter as unknown as LocalVolumeMounter);
  Object.assign(manager, { async applyFsGroup(path: string, gid: number) { ownershipCalls.push([path, gid]); } });
  const prepare = (uid: string, fsGroup?: number) => manager.prepare({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "app", namespace: "ns", uid },
    spec: { ...(fsGroup === undefined ? {} : { securityContext: { fsGroup, fsGroupChangePolicy: "OnRootMismatch" } }),
      volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } });
  try {
    claimMode = "Block";
    volumeSpec = { nfs: { server: "storage.example", path: "/data" } };
    await assert.rejects(prepare("nfs-block"), /cannot use NFS in block mode/);

    claimMode = "Unsupported";
    volumeSpec = { fc: { wwids: ["3600123456789abcd"] } };
    await assert.rejects(prepare("fc-invalid-mode"), /unsupported volumeMode Unsupported/);

    claimMode = "Block";
    volumeSpec = { flexVolume: { driver: "vendor.example/flex" } };
    await assert.rejects(prepare("flex-block"), /FlexVolume does not support raw block volumes/);
    claimMode = "Filesystem";
    volumeSpec = { flexVolume: { driver: "vendor.example/flex" }, mountOptions: ["noatime"] };
    await assert.rejects(prepare("flex-options"), /Mount options are not supported for FlexVolume/);

    volumeSpec = { hostPath: { path: directory }, volumeMode: "Block" };
    await assert.rejects(prepare("hostpath-block"), /path does not match its volume mode/);

    volumeSpec = { csi: { driver: "storage.example", volumeHandle: "handle" } };
    csiDriverSpec = { volumeLifecycleModes: ["Ephemeral"] };
    await assert.rejects(prepare("persistent-csi"), /does not support persistent volumes/);

    const ownershipTarget = join(directory, "ownership-target");
    await mkdir(ownershipTarget);
    await chmod(ownershipTarget, 0o2770);
    const gid = (await stat(ownershipTarget)).gid;
    volumeSpec = { local: { path: directory } };
    await prepare("local-owner", gid);
    const applyOwnership = localMount?.setOwnership;
    assert.equal(typeof applyOwnership, "function");
    await (applyOwnership as (path: string) => Promise<void>)(ownershipTarget);
    assert.deepEqual(ownershipCalls, []);
    await chmod(ownershipTarget, 0o700);
    await (applyOwnership as (path: string) => Promise<void>)(ownershipTarget);
    assert.deepEqual(ownershipCalls, [[ownershipTarget, gid]]);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CSI-backed volumes reject incomplete migrated and persistent volume sources", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-csi-resolution-"));
  const manager = new PodVolumeManager({} as KubernetesApiClient, directory, {} as CsiNodePluginManager, "node");
  const internal = manager as unknown as {
    resolveCsiVolume(
      context: unknown,
      name: string,
      sourceKind: string,
      source: Record<string, unknown>,
      bound?: unknown,
    ): Promise<unknown>;
  };
  const context = { pod: { metadata: { name: "app", namespace: "ns", uid: "pod-uid" } } };
  const bound = {
    claim: { metadata: { name: "claim", namespace: "ns" }, spec: {} as Record<string, unknown> },
    claimName: "claim",
    volume: { metadata: { name: "pv" }, spec: { csi: {} as unknown } as Record<string, unknown> },
    volumeName: "pv",
  };
  try {
    await assert.rejects(internal.resolveCsiVolume(context, "data", "migrated", {}), /incomplete CSI source/);
    bound.volume.spec.csi = undefined;
    await assert.rejects(internal.resolveCsiVolume(context, "data", "persistentVolumeClaim", {}, bound), /does not use a CSI driver/);
    bound.volume.spec.csi = { driver: "example.csi" };
    await assert.rejects(internal.resolveCsiVolume(context, "data", "persistentVolumeClaim", {}, bound), /incomplete CSI source/);
    bound.volume.spec.csi = { driver: "example.csi", volumeHandle: "volume" };
    bound.claim.spec.volumeMode = "Unsupported";
    await assert.rejects(internal.resolveCsiVolume(context, "data", "persistentVolumeClaim", {}, bound), /unsupported volumeMode Unsupported/);
    bound.claim.spec.volumeMode = "Block";
    bound.volume.spec.accessModes = ["ReadOnlyMany", "ReadWriteOnce"];
    bound.claim.spec.accessModes = ["ReadWriteOnce"];
    const result = await internal.resolveCsiVolume(context, "data", "persistentVolumeClaim", {}, bound) as Record<string, unknown>;
    assert.equal(result.driver, "example.csi");
    assert.equal(result.volumeId, "volume");
    assert.equal(result.block, true);
    assert.equal(result.readOnly, false);
    assert.deepEqual(result.accessModes, ["ReadWriteOnce"]);
    bound.claim.spec.accessModes = ["ReadOnlyMany"];
    const reader = await internal.resolveCsiVolume(context, "data", "persistentVolumeClaim", {}, bound) as Record<string, unknown>;
    assert.equal(reader.readOnly, true);
    assert.deepEqual(reader.accessModes, ["ReadOnlyMany"]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("Pod FlexVolumes read attached devices and validate their Pod and secret references", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-flex-device-"));
  const calls: string[] = [];
  const api = { async get(path: string) {
    calls.push(path);
    if (path.endsWith("/secrets/credentials")) return { data: { token: Buffer.from("value").toString("base64") } };
    if (path.endsWith("/nodes/node")) return { status: { volumesAttached: [
      { name: "present", devicePath: "/dev/example" }, { name: "empty", devicePath: 1 },
    ] } };
    throw new Error("Unexpected request " + path);
  } };
  const attached: Array<string | undefined> = [];
  const flexMounter = { async prepare(input: { attachedDevice(name: string): Promise<string | undefined> }) {
    attached.push(await input.attachedDevice("present"));
    attached.push(await input.attachedDevice("empty"));
    attached.push(await input.attachedDevice("missing"));
    return { path: "/pod-volume", readOnly: false, selinuxRelabel: false };
  }, async volumesInUse() { return []; } } as unknown as FlexVolumeMounter;
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, directory,
    {} as CsiNodePluginManager, "node", false, undefined, undefined, undefined, undefined, undefined, flexMounter);
  const pod = (name: string | undefined, secretRef: object) => ({ apiVersion: "v1", kind: "Pod",
    metadata: { ...(name === undefined ? {} : { name }), namespace: "ns", uid: "pod-uid" },
    spec: { volumes: [{ name: "data", flexVolume: { driver: "vendor.example/storage", secretRef } }] } }) as KubernetesObject;
  try {
    await assert.rejects(manager.prepare(pod(undefined, {})), /FlexVolume requires a driver and Pod identity/);
    await assert.rejects(manager.prepare(pod("app", {})), /FlexVolume secret reference requires a name/);
    const prepared = await manager.prepare(pod("app", { name: "credentials" }));
    assert.equal(prepared.volumes.get("data")?.path, "/pod-volume");
    assert.deepEqual(attached, ["/dev/example", "", undefined]);
    assert.ok(calls.includes("/api/v1/nodes/node"));
    assert.ok(calls.includes("/api/v1/namespaces/ns/secrets/credentials"));
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI mount-group support follows both filesystem ownership policies", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-csi-mount-group-"));
  const calls: Array<Record<string, unknown>> = [];
  let fsGroupPolicy = "File";
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
    spec: { accessModes: ["ReadWriteOnce"], claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" },
      csi: { driver: "example.csi.test", volumeHandle: "handle", fsType: "ext4" } } };
  const api = { async get(path: string) {
    if (path.endsWith("/persistentvolumeclaims/claim")) return claim;
    if (path.endsWith("/persistentvolumes/pv")) return volume;
    if (path.includes("/csidrivers/")) return { spec: { attachRequired: false, volumeLifecycleModes: ["Persistent"], fsGroupPolicy } };
    throw new Error("Unexpected request " + path);
  } };
  const driver = {
    supports(capability: string) { return capability === "VOLUME_MOUNT_GROUP"; },
    async call(_method: string, request: Record<string, unknown>) { calls.push(request); return {}; },
  };
  const manager = new PodVolumeManager(api as unknown as KubernetesApiClient, directory,
    { getDriver: () => driver } as unknown as CsiNodePluginManager, "node");
  const prepare = (uid: string) => manager.prepare({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "app", namespace: "ns", uid }, spec: { securityContext: { fsGroup: 1234 },
      volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } });
  try {
    await prepare("policy-file");
    fsGroupPolicy = "ReadWriteOnceWithFSType";
    await prepare("policy-default");
    assert.equal(calls.length, 2);
    for (const request of calls) {
      assert.equal(((request.volume_capability as Record<string, unknown>).mount as Record<string, unknown>).volume_mount_group, "1234");
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
