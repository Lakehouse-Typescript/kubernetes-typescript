import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { FibreChannelVolumeMounter } from "../../../src/node/fibre-channel-volume.js";
import { LinuxIpvsServiceProxyBackend } from "../../../src/node/ipvs-service-proxy.js";
import { IscsiVolumeMounter } from "../../../src/node/iscsi-volume.js";
import { LocalVolumeMounter } from "../../../src/node/local-volume.js";
import { LinuxIptablesNetworkPolicyBackend } from "../../../src/node/network-policy-agent.js";
import { LinuxNftablesNetworkPolicyBackend } from "../../../src/node/nftables-network-policy.js";
import { LinuxNftablesServiceProxyBackend } from "../../../src/node/nftables-service-proxy.js";
import { discoverNumaMemory } from "../../../src/node/numa-memory.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";
import { LinuxIptablesServiceProxyBackend } from "../../../src/node/service-proxy.js";
import { FlexVolumeMounter } from "../../../src/node/flex-volume.js";
import { flexPluginDirectory } from "../../../src/storage/flex-volume.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { NfsVolumeMounter } from "../../../src/node/nfs-volume.js";

async function withPlatform<T>(platform: NodeJS.Platform, action: () => Promise<T> | T): Promise<T> {
  const original = Object.getOwnPropertyDescriptor(process, "platform");
  assert.ok(original);
  Object.defineProperty(process, "platform", { ...original, value: platform });
  try {
    return await action();
  } finally {
    Object.defineProperty(process, "platform", original);
  }
}

test("Linux-only volume and networking backends guard their operations on other platforms", async () => {
  await withPlatform("win32", async () => {
    const local = new LocalVolumeMounter("/pods", "/plugins/local");
    assert.deepEqual(await local.mountedTargetsWithin("/pods/app"), []);
    await local.cleanupPod("/pods/app");
    await assert.rejects(local.mount({ source: "/disk", target: "/pods/app/mount", volumeName: "data",
      block: false, readOnly: false, options: [] }), /Local volumes require Linux/);

    const iscsi = new IscsiVolumeMounter("/pods", "/plugins/iscsi", {} as never);
    assert.deepEqual(await iscsi.mountedTargetsWithin("/pods/app"), []);
    assert.deepEqual(await iscsi.cleanupPod("/pods/app"), []);
    await assert.rejects(iscsi.prepare({} as never), /Native iSCSI volumes require Linux/);

    const fibreChannel = new FibreChannelVolumeMounter("/pods", "/plugins/fc", {} as never);
    await fibreChannel.cleanupPod("/pods/app");
    await assert.rejects(fibreChannel.prepare({} as never), /Fibre Channel volumes require Linux/);

    const signal = new AbortController().signal;
    await assert.rejects(new LinuxIpvsServiceProxyBackend().sync([], [], "node", undefined, signal), /requires Linux/);
    await assert.rejects(new LinuxIptablesServiceProxyBackend().syncPlans([], [], [], "node", signal), /requires a Linux node/);
    await assert.rejects(new LinuxIptablesNetworkPolicyBackend().sync([], new Map(), [], [], "node"), /requires Linux/);
    await assert.rejects(new LinuxNftablesNetworkPolicyBackend().sync([], new Map(), [], [], "node"), /requires Linux/);
    await assert.rejects(new LinuxNftablesServiceProxyBackend().sync([], [], "node", undefined, signal), /requires a Linux node/);
    await assert.rejects(discoverNumaMemory([], 0n, 0), /Static Memory Manager requires Linux/);

    const directory = await mkdtemp(join(tmpdir(), "non-linux-volume-coverage-"));
    try {
      const volumeManager = new PodVolumeManager({} as KubernetesApiClient, directory,
        {} as CsiNodePluginManager, "node", false,
        undefined,
        { unmountWithin: async () => undefined } as unknown as NfsVolumeMounter,
        local,
        iscsi,
        fibreChannel,
        { cleanupPod: async () => undefined } as unknown as FlexVolumeMounter,
      );
      await volumeManager.cleanupPod("app");
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
});

test("FlexVolume chooses its Windows plugin root from the host platform", async () => {
  const configured = process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR;
  delete process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR;
  try {
    await withPlatform("win32", () => {
      assert.equal(flexPluginDirectory(), "C:\\usr\\libexec\\kubernetes\\kubelet-plugins\\volume\\exec");
    });
  } finally {
    if (configured === undefined) delete process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR;
    else process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR = configured;
  }
});
