import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import type { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import type { IscsiVolumeMounter } from "../src/node/iscsi-volume.js";
import type { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../src/node/pod-volume-manager.js";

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
