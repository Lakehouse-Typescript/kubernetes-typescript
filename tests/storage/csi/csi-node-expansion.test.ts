import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, rmdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

test("CSI access modes and driver lookup preserve explicit failure cases", async () => {
  let lookupError: unknown = new KubernetesApiError(404, "NotFound", "missing");
  const manager = new PodVolumeManager({ get: async () => { throw lookupError; } } as unknown as KubernetesApiClient,
    "/tmp/csi-access-mode-test", {} as CsiNodePluginManager, "node");
  const internal = manager as unknown as {
    csiAccessMode(value: string | undefined): string;
    readCsiDriver(name: string): Promise<KubernetesObject | undefined>;
  };
  assert.equal(internal.csiAccessMode(undefined), "SINGLE_NODE_WRITER");
  assert.equal(internal.csiAccessMode("ReadOnlyMany"), "MULTI_NODE_READER_ONLY");
  assert.equal(internal.csiAccessMode("ReadWriteMany"), "MULTI_NODE_MULTI_WRITER");
  assert.equal(internal.csiAccessMode("ReadWriteOncePod"), "SINGLE_NODE_SINGLE_WRITER");
  assert.throws(() => internal.csiAccessMode("Unknown"), /unsupported CSI access mode Unknown/);
  assert.equal(await internal.readCsiDriver("missing"), undefined);
  lookupError = new Error("driver lookup failed");
  await assert.rejects(internal.readCsiDriver("driver.example"), /driver lookup failed/);
});

test("CSI node expansion completes or reports retryable and permanent failures", async () => {
  for (const failure of [undefined, 14, 3]) {
    const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-expand-"));
    const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "team", uid: "claim-uid", resourceVersion: "1" },
      spec: { volumeName: "disk" }, status: { capacity: { storage: "1Gi" }, allocatedResourceStatuses: { storage: "NodeResizePending" },
        conditions: [{ type: "FileSystemResizePending", status: "True" }] } };
    const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
      spec: { capacity: { storage: "2Gi" }, accessModes: ["ReadWriteOnce"], mountOptions: ["noatime"],
        claimRef: { name: "data", namespace: "team", uid: "claim-uid" },
        csi: { driver: "storage.example", volumeHandle: "handle", fsType: "ext4", nodeExpandSecretRef: { name: "expand" } } } };
    const patches: Array<Record<string, unknown>> = [];
    const calls: Array<[string, Record<string, unknown>]> = [];
    const api = {
      async get(path: string) {
        if (path.includes("/csidrivers/")) return { spec: { attachRequired: false, podInfoOnMount: true } };
        if (path.includes("/persistentvolumeclaims/")) return structuredClone(claim);
        if (path.includes("/persistentvolumes/")) return volume;
        if (path.includes("/secrets/")) return { data: { token: Buffer.from("expand-value").toString("base64") } };
        throw new Error("Unexpected path " + path);
      },
      async patchStatus(_path: string, _version: string, patch: Record<string, unknown>) {
        patches.push(patch);
        claim.status = { ...claim.status, ...patch };
        return structuredClone(claim);
      },
    } as unknown as KubernetesApiClient;
    const driver = {
      supports: (capability: string) => capability === "STAGE_UNSTAGE_VOLUME" || capability === "EXPAND_VOLUME",
      async call(method: string, request: Record<string, unknown>) {
        calls.push([method, request]);
        if (method === "NodePublishVolume") await mkdir(String(request.target_path), { recursive: true });
        if (method === "NodeExpandVolume" && failure !== undefined) throw Object.assign(new Error("expansion failed"), { code: failure });
        if (method === "NodeUnpublishVolume") await rmdir(String(request.target_path));
        if (method === "NodeUnstageVolume") await rmdir(String(request.staging_target_path));
        return {};
      },
    };
    const plugins = { getDriver: () => driver } as unknown as CsiNodePluginManager;
    const manager = new PodVolumeManager(api, join(directory, "pods"), plugins, "node");
    const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "team", uid: "pod-uid" },
      spec: { containers: [{ name: "app" }], volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] } };
    try {
      if (failure === undefined) await manager.prepare(pod);
      else await assert.rejects(manager.prepare(pod), /expansion failed/);
      assert.deepEqual(calls.slice(0, 3).map(([method]) => method), ["NodeStageVolume", "NodePublishVolume", "NodeExpandVolume"]);
      assert.deepEqual(calls[2]?.[1].capacity_range, { required_bytes: "2147483648" });
      assert.deepEqual(calls[2]?.[1].secrets, { token: "expand-value" });
      assert.equal((calls[1]?.[1].volume_context as Record<string, string>)["csi.storage.k8s.io/pod.name"], "web");
      assert.deepEqual(patches[0]?.allocatedResourceStatuses, { storage: "NodeResizeInProgress" });
      if (failure === undefined) {
        assert.deepEqual(patches[1]?.capacity, { storage: "2147483648" });
        assert.deepEqual(patches[1]?.conditions, []);
      } else if (failure === 3) {
        assert.deepEqual(patches[1]?.allocatedResourceStatuses, { storage: "NodeResizeInfeasible" });
      } else {
        assert.equal(patches.length, 1);
      }
      await manager.cleanupPod("pod-uid");
      assert.deepEqual(calls.slice(-2).map(([method]) => method), ["NodeUnpublishVolume", "NodeUnstageVolume"]);
    } finally { await rm(directory, { recursive: true, force: true }); }
  }
});

test("CSI node expansion keeps the completed capacity when status responses omit status", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-expand-cache-"));
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "data", namespace: "team", uid: "claim-uid", resourceVersion: "1" },
    spec: { volumeName: "disk" }, status: { capacity: { storage: "1Gi" }, allocatedResourceStatuses: { storage: "NodeResizePending" } } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
    spec: { capacity: { storage: "2Gi" }, accessModes: ["ReadWriteOnce"],
      claimRef: { name: "data", namespace: "team", uid: "claim-uid" }, csi: { driver: "storage.example", volumeHandle: "handle" } } };
  const expansions: Record<string, unknown>[] = [];
  const patches: Record<string, unknown>[] = [];
  const api = {
    async get(path: string) {
      if (path.includes("/csidrivers/")) return { spec: { attachRequired: false } };
      if (path.includes("/persistentvolumeclaims/")) return structuredClone(claim);
      if (path.includes("/persistentvolumes/")) return volume;
      throw new Error("Unexpected path " + path);
    },
    async patchStatus(_path: string, _version: string, patch: Record<string, unknown>) {
      patches.push(patch);
      return { metadata: { resourceVersion: String(patches.length + 1) } };
    },
  } as unknown as KubernetesApiClient;
  const driver = {
    supports: (capability: string) => capability === "STAGE_UNSTAGE_VOLUME" || capability === "EXPAND_VOLUME",
    async call(method: string, request: Record<string, unknown>) {
      if (method === "NodeExpandVolume") expansions.push(request);
      if (method === "NodePublishVolume") await mkdir(String(request.target_path), { recursive: true });
      if (method === "NodeUnpublishVolume") await rmdir(String(request.target_path));
      if (method === "NodeUnstageVolume") await rmdir(String(request.staging_target_path));
      return {};
    },
  };
  const manager = new PodVolumeManager(api, join(directory, "pods"), { getDriver: () => driver } as unknown as CsiNodePluginManager, "node");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "team", uid: "pod-uid" },
    spec: { containers: [{ name: "app" }], volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] } };
  try {
    await manager.prepare(pod);
    await manager.prepare(pod);
    assert.equal(expansions.length, 1);
    assert.equal(patches.length, 3);
    assert.deepEqual(patches[0]?.allocatedResourceStatuses, { storage: "NodeResizeInProgress" });
    assert.deepEqual(patches[1]?.capacity, { storage: "2147483648" });
    assert.deepEqual(patches[2]?.capacity, { storage: "2147483648" });
    await manager.cleanupPod("pod-uid");
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CSI expands shared volumes after controller capacity updates unless the driver opts out", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-csi-expand-shared-"));
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "data", namespace: "team", uid: "claim-uid", resourceVersion: "1" },
    spec: { volumeName: "disk" }, status: { capacity: { storage: "2Gi" } } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
    spec: { capacity: { storage: "2Gi" }, accessModes: ["ReadWriteMany"],
      claimRef: { name: "data", namespace: "team", uid: "claim-uid" }, csi: { driver: "storage.example", volumeHandle: "shared-handle" } } };
  const calls: string[] = [];
  const api = { async get(path: string) {
    if (path.includes("/csidrivers/")) return { spec: { attachRequired: false } };
    if (path.includes("/persistentvolumeclaims/")) return structuredClone(claim);
    if (path.includes("/persistentvolumes/")) return volume;
    throw new Error("Unexpected path " + path);
  } } as unknown as KubernetesApiClient;
  const driver = { supports: (capability: string) => capability === "EXPAND_VOLUME", async call(method: string) {
    calls.push(method);
    return {};
  } };
  const plugins = { getDriver: () => driver } as unknown as CsiNodePluginManager;
  const pod = (uid: string): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "team", uid },
    spec: { containers: [{ name: "app" }], volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] } });
  try {
    const manager = new PodVolumeManager(api, join(directory, "pods"), plugins, "node");
    await manager.prepare(pod("shared"));
    assert.equal(calls.filter((method) => method === "NodeExpandVolume").length, 1);

    claim.metadata.annotations = { "volume.kubernetes.io/node-expansion-not-required": "" };
    const optedOut = new PodVolumeManager(api, join(directory, "pods"), plugins, "node");
    await optedOut.prepare(pod("shared-opt-out"));
    assert.equal(calls.filter((method) => method === "NodeExpandVolume").length, 1);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
