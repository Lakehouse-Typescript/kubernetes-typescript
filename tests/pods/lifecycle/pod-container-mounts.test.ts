import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

test("container settings map filesystem, image and block volumes into runtime mounts", async () => {
  const dir = await mkdtemp(join(tmpdir(), "container-mounts-"));
  const manager = new PodVolumeManager({} as KubernetesApiClient, join(dir, "pods"), {} as CsiNodePluginManager, "worker");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "pod" },
    spec: { enableServiceLinks: false, volumes: [{ name: "scratch", emptyDir: {} },
      { name: "image", image: { reference: "example/image:latest", pullPolicy: 7 } }] } };
  try {
    const prepared = await manager.prepare(pod, undefined, undefined, true);
    const scratch = prepared.volumes.get("scratch");
    assert.ok(scratch);
    assert.deepEqual(prepared.volumes.get("image"), { path: join(dir, "pods", "pod", "volumes", "image"), kind: "image",
      readOnly: true, selinuxRelabel: false, image: { reference: "example/image:latest", pullPolicy: "IfNotPresent" } });
    prepared.volumes.set("disk", { path: "/volumes/disk", kind: "csi", readOnly: true, selinuxRelabel: false, block: true });
    prepared.volumes.set("image", { path: "/unused", kind: "image", readOnly: true, selinuxRelabel: false });
    prepared.imageSpecs.set("image", { image: "example/image@sha256:123" });
    const result = await manager.containerSettings({ name: "app", env: [{ name: "PART", value: "data" }],
      command: ["echo", "$(PART)"], args: ["value=$(PART)"],
      volumeMounts: [
        { name: "scratch", mountPath: "/scratch", readOnly: true, recursiveReadOnly: "Enabled", bindMountOptions: ["noexec"] },
        { name: "scratch", mountPath: "/host", mountPropagation: "HostToContainer" },
        { name: "scratch", mountPath: "/shared", mountPropagation: "Bidirectional" },
        { name: "image", mountPath: "/image", subPath: "assets", readOnly: true },
      ], volumeDevices: [{ name: "disk", devicePath: "/dev/data" }] }, prepared);
    assert.deepEqual(result.command, ["echo", "data"]);
    assert.deepEqual(result.args, ["value=data"]);
    assert.deepEqual(result.mounts[0], { container_path: "/scratch", host_path: scratch.path, readonly: true,
      selinux_relabel: scratch.selinuxRelabel, propagation: "PROPAGATION_PRIVATE", recursive_read_only: true, mount_options: ["noexec"] });
    assert.equal(result.mounts[1]?.propagation, "PROPAGATION_HOST_TO_CONTAINER");
    assert.equal(result.mounts[2]?.propagation, "PROPAGATION_BIDIRECTIONAL");
    assert.deepEqual(result.mounts[3], { container_path: "/image", readonly: true, selinux_relabel: false,
      propagation: "PROPAGATION_PRIVATE", image: { image: "example/image@sha256:123" }, image_sub_path: "assets" });
    assert.deepEqual(result.devices, [{ container_path: "/dev/data", host_path: "/volumes/disk", permissions: "r" }]);

    const calls: unknown[][] = [];
    Object.assign(manager, { async resolveSubPath(...args: unknown[]) { calls.push(args); return "/staged/subpath"; } });
    const subpath = await manager.containerSettings({ name: "app", env: [{ name: "PART", value: "data" }],
      volumeMounts: [{ name: "scratch", mountPath: "/sub", subPathExpr: "$(PART)/child" }] }, prepared);
    assert.equal(subpath.mounts[0]?.host_path, "/staged/subpath");
    assert.deepEqual(calls, [[scratch.path, "data/child", "pod", "app", "/sub"]]);

    const invalid: Array<[Record<string, unknown>, RegExp]> = [
      [{ volumeMounts: [{ name: "scratch", mountPath: "relative" }] }, /absolute mountPath/],
      [{ volumeMounts: [{ name: "missing", mountPath: "/missing" }] }, /does not reference/],
      [{ volumeMounts: [{ name: "disk", mountPath: "/disk" }] }, /volumeDevices/],
      [{ volumeMounts: [{ name: "scratch", mountPath: "/sub", subPathExpr: "$(MISSING)" }] }, /missing value/],
      [{ volumeMounts: [{ name: "image", mountPath: "/image", bindMountOptions: ["nodev"] }] }, /cannot use bindMountOptions/],
      [{ volumeMounts: [{ name: "image", mountPath: "/image", subPath: "../parent" }] }, /invalid subPath/],
      [{ volumeDevices: [{ name: "disk", devicePath: "relative" }] }, /absolute devicePath/],
      [{ volumeDevices: [{ name: "missing", devicePath: "/dev/missing" }] }, /does not reference/],
      [{ volumeDevices: [{ name: "scratch", devicePath: "/dev/scratch" }] }, /volumeMounts/],
    ];
    for (const [container, error] of invalid) await assert.rejects(manager.containerSettings(container, prepared), error);
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test("Pod volume setup rejects malformed sources and unsupported drivers", async () => {
  const dir = await mkdtemp(join(tmpdir(), "container-volume-errors-"));
  const manager = new PodVolumeManager({} as KubernetesApiClient, join(dir, "pods"), {} as CsiNodePluginManager, "worker");
  const pod = (uid: string, volumes: unknown[]) => ({ apiVersion: "v1", kind: "Pod",
    metadata: { name: "web", namespace: "default", uid }, spec: { volumes } }) as unknown as KubernetesObject;
  try {
    await assert.rejects(manager.prepare({ apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" } }),
      /Pod UID is required/);
    await assert.rejects(manager.prepare(pod("bad-name", [{ name: "", emptyDir: {} }])), /volume name is required/);
    await assert.rejects(manager.prepare(pod("no-source", [{ name: "data" }])), /exactly one volume source/);
    await assert.rejects(manager.prepare(pod("many-sources", [{ name: "data", emptyDir: {}, secret: { secretName: "s" } }])),
      /exactly one volume source/);
    await assert.rejects(manager.prepare(pod("invalid-source", [{ name: "data", emptyDir: null }])), /source emptyDir must be an object/);
    await assert.rejects(manager.prepare(pod("bad-image", [{ name: "image", image: { reference: "" } }])), /requires a reference/);
    await assert.rejects(manager.prepare(pod("git-repo", [{ name: "repo", gitRepo: { repository: "https://example.test/repo" } }])),
      /git-repo volume plugin is disabled/);
    await assert.rejects(manager.prepare(pod("unknown-source", [{ name: "data", mystery: {} }])), /unsupported source mystery/);

    const addresses = await manager.prepare(pod("addresses", []), undefined, {
      hostIP: "192.0.2.10", podIP: "192.0.2.20",
    });
    assert.deepEqual(addresses.pod.status, { hostIP: "192.0.2.10", hostIPs: [{ ip: "192.0.2.10" }],
      podIP: "192.0.2.20", podIPs: [{ ip: "192.0.2.20" }] });
    const noPodAddress = await manager.prepare({ ...pod("no-pod-address", []), status: { phase: "Pending" } }, undefined, {
      hostIP: "192.0.2.10", hostIPs: ["192.0.2.10", "2001:db8::10"], podIPs: [],
    });
    assert.deepEqual(noPodAddress.pod.status, { phase: "Pending", hostIP: "192.0.2.10",
      hostIPs: [{ ip: "192.0.2.10" }, { ip: "2001:db8::10" }] });
  } finally { await rm(dir, { recursive: true, force: true }); }
});
