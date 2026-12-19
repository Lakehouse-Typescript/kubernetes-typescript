import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, rmdir, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import type { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../src/node/pod-volume-manager.js";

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

test("orphan recovery finds old local Pod volumes while preserving active and unrelated directories", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-volume-recovery-"));
  const root = join(directory, "pods");
  const old = "11111111-1111-1111-1111-111111111111";
  const active = "22222222222222222222222222222222";
  const recent = "33333333-3333-3333-3333-333333333333";
  try {
    for (const uid of [old, active, recent, "unrelated"]) {
      await mkdir(join(root, uid, "volumes"), { recursive: true });
      if (uid !== recent) await utimes(join(root, uid), new Date(0), new Date(0));
    }
    const manager = new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node");
    assert.deepEqual(await manager.orphanedPodVolumeUids(new Set([active])), [old]);
    await manager.cleanupPod(old);
    assert.deepEqual(await manager.orphanedPodVolumeUids(new Set([active])), []);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
