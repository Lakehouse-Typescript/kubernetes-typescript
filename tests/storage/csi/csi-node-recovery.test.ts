import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, rmdir, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";
import { csiAttachmentName } from "../../../src/storage/csi-identifiers.js";

test("shared CSI stages survive concurrent recovery and cleanup", async () => {
  const directory = await mkdtemp(join(tmpdir(), "csi-node-recovery-"));
  const published = new Set<string>();
  const calls: string[] = [];
  let leaveData = false;
  const driver = {
    supports: (capability: string) => capability === "STAGE_UNSTAGE_VOLUME",
    call: async (method: string, request: Record<string, unknown>) => {
      calls.push(method);
      const target = String(request.target_path);
      if (method === "NodePublishVolume") {
        await mkdir(target, { recursive: true });
        published.add(target);
      } else if (method === "NodeUnpublishVolume") {
        await new Promise((resolve) => setTimeout(resolve, 15));
        published.delete(target);
        if (leaveData) await writeFile(join(target, "data"), "preserve");
        else await rmdir(target).catch(() => {});
      } else if (method === "NodeUnstageVolume") {
        assert.equal(published.size, 0, "a published volume must stay staged");
      }
      return {};
    },
  };
  const plugins = { getDriver: () => driver } as unknown as CsiNodePluginManager;
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
    spec: { claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" }, accessModes: ["ReadWriteOnce"],
      csi: { driver: "example.csi", volumeHandle: "shared" } } };
  const api = { get: async (path: string) => {
    if (path.includes("csidrivers")) return { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver",
      metadata: { name: "example.csi" }, spec: { attachRequired: false } };
    if (path.includes("persistentvolumeclaims")) return claim;
    if (path.includes("persistentvolumes")) return volume;
    throw new Error("unexpected request " + path);
  } } as unknown as KubernetesApiClient;
  const pod = (uid: string): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name: uid, namespace: "ns", uid }, spec: {
      containers: [{ name: "app", image: "app" }],
      volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }],
    } });
  try {
    const podDirectory = join(directory, "pods");
    const initial = new PodVolumeManager(api, podDirectory, plugins, "node");
    const prepared = await Promise.all([initial.prepare(pod("one")), initial.prepare(pod("two"))]);
    const target = prepared[0]!.volumes.get("data")!.path;
    assert.equal(published.size, 2);
    assert.deepEqual(await initial.volumesInUse(), [], "this driver needs no attachment");
    const recovered = new PodVolumeManager(api, podDirectory, plugins, "node");
    leaveData = true;
    await assert.rejects(recovered.cleanupPod("one"));
    assert.equal(await readFile(join(target, "data"), "utf8"), "preserve");
    await rm(join(target, "data"));
    leaveData = false;
    await Promise.all([recovered.cleanupPod("one"), recovered.cleanupPod("two")]);
    assert.equal(published.size, 0);
    assert.equal(calls.filter((call) => call === "NodeUnstageVolume").length, 1);
    assert.equal((await recovered.orphanedCsiPodUids(new Set())).length, 0);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI waits for a matching attachment and forwards its publish context", async () => {
  const directory = await mkdtemp(join(tmpdir(), "csi-attachment-context-"));
  const name = csiAttachmentName("handle", "example.csi", "node");
  let state: "missing" | "error" | "pending" | "failed" | "wrong" | "wrong-volume" | "deleting" | "attached" | "inline" | "other" = "missing";
  const published: Array<Record<string, unknown>> = [];
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "claim", namespace: "ns", uid: "claim-uid" },
    spec: { volumeName: "pv" } };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
    spec: { claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" }, csi: { driver: "example.csi", volumeHandle: "handle" } } };
  const otherVolume: KubernetesObject = { ...volume, metadata: { name: "other" } };
  const wrongVolume: KubernetesObject = { ...volume, metadata: { name: "other" },
    spec: { ...volume.spec, csi: { driver: "example.csi", volumeHandle: "different-handle" } } };
  const api = { async get(path: string) {
    if (path.includes("persistentvolumeclaims")) return claim;
    if (path.includes("persistentvolumes")) return path.endsWith("/other") ? state === "other" ? otherVolume : wrongVolume : volume;
    if (path.includes("csidrivers")) return { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver", metadata: { name: "example.csi" }, spec: {} };
    assert.ok(path.endsWith("/volumeattachments/" + name));
    if (state === "missing") throw new KubernetesApiError(404, "NotFound", "missing");
    if (state === "error") throw new Error("attachment lookup failed");
    return { apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: { name,
      ...(state === "deleting" ? { deletionTimestamp: "2026-01-01T00:00:00Z" } : {}) },
      spec: { attacher: "example.csi", nodeName: state === "wrong" ? "other" : "node", source:
        state === "inline" ? { inlineVolumeSpec: { csi: { driver: "example.csi", volumeHandle: "handle" } } }
          : state === "other" || state === "wrong-volume" ? { persistentVolumeName: "other" }
            : { persistentVolumeName: "pv" } },
      status: { attached: state === "attached" || state === "inline" || state === "other", attachmentMetadata: { device: "/dev/test" },
        ...(state === "failed" ? { attachError: { message: "storage unavailable" } } : {}) } };
  } } as unknown as KubernetesApiClient;
  const plugins = { getDriver: () => ({ supports: () => false, async call(method: string, request: Record<string, unknown>) {
    if (method === "NodePublishVolume") published.push(request);
    return {};
  } }) } as unknown as CsiNodePluginManager;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "pod" },
    spec: { containers: [{ name: "app" }], volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } };
  try {
    const manager = new PodVolumeManager(api, join(directory, "pods"), plugins, "node");
    for (const [mode, expected] of [["missing", /waiting for attachment/], ["error", /attachment lookup failed/],
      ["pending", /waiting for the attach controller/],
      ["failed", /attach failed: storage unavailable/], ["wrong", /does not match/], ["wrong-volume", /does not match/],
      ["deleting", /waiting for detachment/]] as const) {
      state = mode;
      await assert.rejects(manager.prepare(pod), expected);
    }
    assert.equal(published.length, 0);
    assert.deepEqual(await manager.volumesInUse(), []);
    state = "attached";
    assert.ok((await manager.prepare(pod)).volumes.has("data"));
    // The attach controller must not detach what is mounted here, not even after a restart of the agent.
    for (const agent of [manager, new PodVolumeManager(api, join(directory, "pods"), plugins, "node")]) {
      assert.deepEqual(await agent.volumesInUse(), ["kubernetes.io/csi/example.csi^handle"]);
    }
    assert.deepEqual(published[0]?.publish_context, { device: "/dev/test" });
    state = "inline";
    assert.ok((await manager.prepare(pod)).volumes.has("data"));
    state = "other";
    assert.ok((await manager.prepare(pod)).volumes.has("data"));
    assert.equal(published.length, 3);
    await manager.cleanupPod("pod");
    assert.deepEqual(await manager.volumesInUse(), []);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CSI claims must identify a bound volume that points back to the claim", async () => {
  const directory = await mkdtemp(join(tmpdir(), "csi-claim-binding-"));
  const claim: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolumeClaim",
    metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: {} };
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "pv" },
    spec: { csi: { driver: "example.csi", volumeHandle: "volume" }, claimRef: { name: "other", namespace: "ns", uid: "claim-uid" } } };
  const api = { get: async (path: string) => path.includes("persistentvolumeclaims") ? claim : volume } as unknown as KubernetesApiClient;
  const plugins = { getDriver: () => ({ supports: () => false, async call() { return {}; } }) } as unknown as CsiNodePluginManager;
  const manager = new PodVolumeManager(api, join(directory, "pods"), plugins, "node");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "pod" },
    spec: { containers: [{ name: "app" }], volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } };
  try {
    await assert.rejects(manager.prepare(pod), /is waiting for a bound PersistentVolume/);
    claim.spec = { volumeName: "pv" };
    await assert.rejects(manager.prepare(pod), /is not bound to claim ns\/claim/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("orphan recovery finds old local Pod volumes while preserving active and unrelated directories", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-volume-recovery-"));
  const root = join(directory, "pods");
  const old = "11111111-1111-1111-1111-111111111111";
  const active = "22222222222222222222222222222222";
  const recent = "33333333-3333-3333-3333-333333333333";
  const subpathOnly = "44444444444444444444444444444444";
  const noDirectories = "55555555555555555555555555555555";
  try {
    const manager = new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node");
    assert.deepEqual(await manager.orphanedPodVolumeUids(new Set()), []);
    for (const uid of [old, active, recent, "unrelated"]) {
      await mkdir(join(root, uid, "volumes"), { recursive: true });
      if (uid !== recent) await utimes(join(root, uid), new Date(0), new Date(0));
    }
    await mkdir(join(root, subpathOnly, "subpaths"), { recursive: true });
    await utimes(join(root, subpathOnly), new Date(0), new Date(0));
    assert.deepEqual(await manager.orphanedPodVolumeUids(new Set([active])), [old, subpathOnly]);
    await manager.cleanupPod(old);
    assert.deepEqual(await manager.orphanedPodVolumeUids(new Set([active])), [subpathOnly]);
    await mkdir(join(root, noDirectories), { recursive: true });
    await writeFile(join(root, noDirectories, "volumes"), "not a directory");
    await writeFile(join(root, noDirectories, "subpaths"), "not a directory");
    await utimes(join(root, noDirectories), new Date(0), new Date(0));
    assert.deepEqual(await manager.orphanedPodVolumeUids(new Set([active])), [subpathOnly]);
    const cancelled = new AbortController();
    cancelled.abort();
    assert.deepEqual(await manager.orphanedPodVolumeUids(new Set(), cancelled.signal), []);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI orphan recovery ignores invalid, empty and active state while finding published mounts", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "csi-orphan-recovery-"));
  const root = join(directory, "pods");
  const orphan = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
  const active = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
  const corrupt = "cccccccc-cccc-cccc-cccc-cccccccccccc";
  const empty = "dddddddd-dddd-dddd-dddd-dddddddddddd";
  const nonFile = "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee";
  const malformed = "ffffffff-ffff-ffff-ffff-ffffffffffff";
  const invalidRecord = "99999999-9999-9999-9999-999999999999";
  const manager = new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node");
  context.mock.method(console, "error", () => {});
  try {
    assert.deepEqual(await manager.orphanedCsiPodUids(new Set()), []);
    await mkdir(root, { recursive: true });
    await writeFile(join(root, "plain-file"), "");
    await mkdir(join(root, "%ZZ"));
    await mkdir(join(root, "without-state"));
    await mkdir(join(root, active));
    await writeFile(join(root, active, ".csi-volume-state.json"), JSON.stringify({ version: 2, mounts: [] }));
    await mkdir(join(root, corrupt));
    await writeFile(join(root, corrupt, ".csi-volume-state.json"), JSON.stringify({ version: 2, mounts: [] }));
    await mkdir(join(root, empty));
    await writeFile(join(root, empty, ".csi-volume-state.json"), JSON.stringify({ version: 1, mounts: [] }));
    await mkdir(join(root, nonFile, ".csi-volume-state.json"), { recursive: true });
    await mkdir(join(root, malformed));
    await writeFile(join(root, malformed, ".csi-volume-state.json"), "{");
    await mkdir(join(root, invalidRecord));
    await writeFile(join(root, invalidRecord, ".csi-volume-state.json"), JSON.stringify({ version: 1, mounts: [
      { name: "data", driver: "example.csi", volumeId: "volume", targetPath: join(root, "outside") },
    ] }));
    await mkdir(join(root, orphan));
    const targetPath = join(root, orphan, "volumes", "kubernetes.io~csi", "data", "mount");
    await writeFile(join(root, orphan, ".csi-volume-state.json"), JSON.stringify({ version: 1, mounts: [
      { name: "data", driver: "example.csi", volumeId: "volume", targetPath },
    ] }));

    assert.deepEqual(await manager.orphanedCsiPodUids(new Set([active])), [orphan]);
    const cancelled = new AbortController();
    cancelled.abort();
    assert.deepEqual(await manager.orphanedCsiPodUids(new Set(), cancelled.signal), []);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("orphan recovery reports a non-directory Pod data root", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "csi-orphan-root-error-"));
  const root = join(directory, "pods");
  context.mock.method(console, "error", () => {});
  try {
    await writeFile(root, "not a directory");
    const manager = new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node");
    assert.deepEqual(await manager.orphanedCsiPodUids(new Set()), []);
    await assert.rejects(manager.orphanedPodVolumeUids(new Set()), { code: "ENOTDIR" });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("CSI cleanup checks in-memory and persisted references to shared stages", async () => {
  const root = await mkdtemp(join(tmpdir(), "csi-stage-use-"));
  const manager = new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node");
  const internal = manager as unknown as {
    csiStageInUseOutsidePod(uid: string, stagePath: string): Promise<boolean>;
    removeUnmountedCsiPath(path: string): Promise<void>;
    csiMountsByPod: Map<string, Map<string, { stagePath?: string }>>;
  };
  const stagePath = "/plugins/csi/shared/globalmount";
  const current = "current-pod";
  const other = "other-pod";
  try {
    internal.csiMountsByPod.set(other, new Map([["data", { stagePath }]]));
    assert.equal(await internal.csiStageInUseOutsidePod(current, stagePath), true);
    internal.csiMountsByPod.clear();

    await mkdir(join(root, current), { recursive: true });
    await mkdir(join(root, other), { recursive: true });
    await writeFile(join(root, other, ".csi-volume-state.json"), JSON.stringify({
      version: 1,
      mounts: [{ name: "data", driver: "driver.example", volumeId: "volume", targetPath: "/pod/volume", stagePath }],
    }));
    assert.equal(await internal.csiStageInUseOutsidePod(current, stagePath), true);

    await rm(join(root, other, ".csi-volume-state.json"));
    await writeFile(join(root, current, ".csi-volume-state.json"), "not read for the current Pod");
    assert.equal(await internal.csiStageInUseOutsidePod(current, stagePath), false);

    await writeFile(join(root, other, ".csi-volume-state.json"), "{");
    await assert.rejects(internal.csiStageInUseOutsidePod(current, stagePath), SyntaxError);
    const staleFile = join(root, "stale-stage-file");
    await writeFile(staleFile, "stale");
    await internal.removeUnmountedCsiPath(staleFile);
    await assert.rejects(readFile(staleFile), { code: "ENOENT" });
    await rm(root, { recursive: true, force: true });
    assert.equal(await internal.csiStageInUseOutsidePod(current, stagePath), false);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a volume is reported in use before it is mounted, and only then trusts its attachment", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "csi-reported-volume-"));
  context.after(() => rm(directory, { recursive: true, force: true }));
  const steps: string[] = [];
  let device = "/dev/old";
  const attachment = csiAttachmentName("handle", "example.csi", "node");
  const objects: Record<string, unknown> = {
    persistentvolumeclaims: { metadata: { name: "claim", namespace: "ns", uid: "claim-uid" }, spec: { volumeName: "pv" } },
    persistentvolumes: { metadata: { name: "pv" }, spec: { claimRef: { name: "claim", namespace: "ns", uid: "claim-uid" },
      csi: { driver: "example.csi", volumeHandle: "handle" } } },
    csidrivers: { metadata: { name: "example.csi" }, spec: {} },
  };
  const api = { async get(path: string) {
    if (path.endsWith("/volumeattachments/" + attachment)) return { metadata: { name: attachment }, spec: { attacher: "example.csi", nodeName: "node",
      source: { persistentVolumeName: "pv" } }, status: { attached: true, attachmentMetadata: { device } } };
    return objects[path.split("/").at(-2)!];
  } } as unknown as KubernetesApiClient;
  const plugins = { getDriver: () => ({ supports: (capability: string) => capability === "STAGE_UNSTAGE_VOLUME",
    async call(method: string, request: { publish_context?: { device?: string } }) {
      steps.push(method + (request.publish_context?.device === undefined ? "" : " " + request.publish_context.device));
      return {};
    } }) } as unknown as CsiNodePluginManager;
  const manager = new PodVolumeManager(api, join(directory, "pods"), plugins, "node");
  let refuse = true;
  manager.configureVolumesInUse(async () => {
    steps.push("report " + (await manager.volumesInUse()).join());
    if (refuse) throw new Error("the API server is away");
    // The attachment was replaced while the Node did not report the volume yet.
    device = "/dev/new";
  });
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "pod" },
    spec: { containers: [{ name: "app" }], volumes: [{ name: "data", persistentVolumeClaim: { claimName: "claim" } }] } };
  await assert.rejects(manager.prepare(pod), /the API server is away/);
  assert.deepEqual(steps.splice(0), ["report kubernetes.io/csi/example.csi^handle"], "nothing is mounted without a report");
  refuse = false;
  await manager.prepare(pod);
  assert.deepEqual(steps.splice(0), ["report kubernetes.io/csi/example.csi^handle", "NodeStageVolume /dev/new", "NodePublishVolume /dev/new"]);
  await manager.prepare(pod);
  assert.equal(steps.some((step) => step.startsWith("report")), false, "one report per Pod and volume is enough");
});
