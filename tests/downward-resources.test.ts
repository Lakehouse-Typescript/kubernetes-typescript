import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import type { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../src/node/pod-volume-manager.js";
import { withoutMemoryMounts } from "./helpers/volume-mounts.js";

test("Downward API defaults missing limits from Pod and node allocatable resources", async () => {
  const root = await mkdtemp(join(tmpdir(), "downward-resources-"));
  const requests: string[] = [];
  const api = { get: async (path: string) => {
    requests.push(path);
    return { status: { allocatable: { cpu: "4", memory: "8Gi", "ephemeral-storage": "20Gi" } } };
  } } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, root, {} as CsiNodePluginManager, "worker"));
  const container = { name: "app", image: "app", resources: { limits: { cpu: "0", memory: "2Gi" } }, env: [
    { name: "CPU", valueFrom: { resourceFieldRef: { resource: "limits.cpu", divisor: "1m" } } },
    { name: "MEMORY", valueFrom: { resourceFieldRef: { resource: "limits.memory", divisor: "1Gi" } } },
    { name: "REQUEST", valueFrom: { resourceFieldRef: { resource: "requests.cpu", divisor: "0" } } },
  ] };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns", uid: "uid" },
    spec: { containers: [container], resources: { limits: { cpu: "1500m" } }, volumes: [{ name: "info", downwardAPI: { items: [
      { path: "cpu", resourceFieldRef: { containerName: "app", resource: "limits.cpu", divisor: "0" } },
      { path: "memory", resourceFieldRef: { containerName: "app", resource: "limits.memory", divisor: "1Mi" } },
      { path: "storage", resourceFieldRef: { containerName: "app", resource: "limits.ephemeral-storage", divisor: "1Gi" } },
    ] } }] } };
  try {
    const prepared = await manager.prepare(pod);
    const settings = await manager.containerSettings(container, prepared);
    assert.deepEqual(settings.envs.map(({ key, value }) => [key, value.toString()]), [
      ["CPU", "1500"], ["MEMORY", "2"], ["REQUEST", "0"],
    ]);
    const directory = join(root, "uid", "volumes", "info");
    assert.equal(await readFile(join(directory, "cpu"), "utf8"), "2");
    assert.equal(await readFile(join(directory, "memory"), "utf8"), "2048");
    assert.equal(await readFile(join(directory, "storage"), "utf8"), "20");
    assert.deepEqual(requests, ["/api/v1/nodes/worker"]);
    assert.deepEqual(container.resources.limits, { cpu: "0", memory: "2Gi" });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
