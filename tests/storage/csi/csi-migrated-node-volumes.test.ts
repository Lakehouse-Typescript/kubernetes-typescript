import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, rmdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

type Message = Record<string, unknown>;

test("migrated inline volumes stage and publish with their CSI identities", async () => {
  const directory = await mkdtemp(join(tmpdir(), "csi-migrated-"));
  const cases: Array<{ source: Message; driver: string; handle: string; readOnly: boolean; mode: string }> = [
    { source: { awsElasticBlockStore: { volumeID: "aws://us-east-1a/vol-123", partition: 2, readOnly: true } },
      driver: "ebs.csi.aws.com", handle: "vol-123", readOnly: true, mode: "SINGLE_NODE_WRITER" },
    { source: { gcePersistentDisk: { pdName: "disk", readOnly: true } },
      driver: "pd.csi.storage.gke.io", handle: "projects/UNSPECIFIED/zones/UNSPECIFIED/disks/disk", readOnly: true, mode: "MULTI_NODE_READER_ONLY" },
    { source: { azureDisk: { diskURI: "/subscriptions/disk", kind: "Managed", fsType: "ext4" } },
      driver: "disk.csi.azure.com", handle: "/subscriptions/disk", readOnly: false, mode: "SINGLE_NODE_WRITER" },
    { source: { azureFile: { secretName: "azure-storage-account-acct-secret", shareName: "share" } },
      driver: "file.csi.azure.com", handle: "#acct#share#data#ns", readOnly: false, mode: "MULTI_NODE_MULTI_WRITER" },
    { source: { cinder: { volumeID: "cinder-id" } }, driver: "cinder.csi.openstack.org", handle: "cinder-id",
      readOnly: false, mode: "SINGLE_NODE_WRITER" },
    { source: { portworxVolume: { volumeID: "px-id", readOnly: true } }, driver: "pxd.portworx.com",
      handle: "px-id", readOnly: true, mode: "MULTI_NODE_READER_ONLY" },
    { source: { vsphereVolume: { volumePath: "[ds] disk.vmdk", storagePolicyName: "gold" } },
      driver: "csi.vsphere.vmware.com", handle: "[ds] disk.vmdk", readOnly: false, mode: "SINGLE_NODE_WRITER" },
  ];
  const calls: Array<[string, string, Message]> = [];
  let activeDriver = "";
  const api = { async get(path: string) {
    if (path.includes("/csidrivers/")) return { spec: { attachRequired: false, volumeLifecycleModes: ["Persistent"] } };
    if (path === "/api/v1/namespaces/ns/secrets/azure-storage-account-acct-secret") {
      return { data: { account: Buffer.from("example").toString("base64") } };
    }
    throw new Error("Unexpected request " + path);
  } } as unknown as KubernetesApiClient;
  const plugins = { getDriver(driverName: string) {
    activeDriver = driverName;
    return { supports: (capability: string) => capability === "STAGE_UNSTAGE_VOLUME",
      async call(method: string, request: Message) {
        calls.push([activeDriver, method, request]);
        if (method === "NodePublishVolume") await mkdir(String(request.target_path), { recursive: true });
        if (method === "NodeUnpublishVolume") await rmdir(String(request.target_path));
        if (method === "NodeUnstageVolume") await rmdir(String(request.staging_target_path));
        return {};
      } };
  } } as unknown as CsiNodePluginManager;
  const manager = new PodVolumeManager(api, join(directory, "pods"), plugins, "node");
  try {
    for (const [index, scenario] of cases.entries()) {
      const uid = "pod-" + index;
      const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: uid, namespace: "ns", uid },
        spec: { volumes: [{ name: "data", ...scenario.source }] } };
      const prepared = await manager.prepare(pod);
      assert.equal(prepared.volumes.get("data")?.readOnly, scenario.readOnly);
      const [stage, publish] = calls.slice(-2);
      assert.equal(stage?.[0], scenario.driver);
      assert.equal(stage?.[1], "NodeStageVolume");
      assert.equal(stage?.[2].volume_id, scenario.handle);
      assert.equal((stage?.[2].volume_capability as Message).access_mode instanceof Object, true);
      assert.equal(((stage?.[2].volume_capability as Message).access_mode as Message).mode, scenario.mode);
      assert.equal(publish?.[1], "NodePublishVolume");
      assert.equal(publish?.[2].readonly, scenario.readOnly);
      if (scenario.driver === "file.csi.azure.com") assert.deepEqual(stage?.[2].secrets, { account: "example" });
      await manager.cleanupPod(uid);
      assert.deepEqual(calls.slice(-2).map(([, method]) => method), ["NodeUnpublishVolume", "NodeUnstageVolume"]);
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
