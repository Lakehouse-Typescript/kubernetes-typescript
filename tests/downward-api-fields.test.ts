import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import type { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../src/node/pod-volume-manager.js";
import { goQuote } from "../src/util/go-string.js";
import { withoutMemoryMounts } from "./helpers/volume-mounts.js";

test("Downward API formats metadata like Go and resolves missing keys to empty strings", async () => {
  const root = await mkdtemp(join(tmpdir(), "downward-fields-"));
  const value = 'line1\nline2\t\r\v\x07\b\f\x00\x1b\u00a0é😀\\"';
  const quoted = '"line1\\nline2\\t\\r\\v\\a\\b\\f\\x00\\x1b\\u00a0é😀\\\\\\""';
  const container = { name: "app", image: "app", env: [
    { name: "ANNOTATIONS", valueFrom: { fieldRef: { fieldPath: "metadata.annotations" } } },
    { name: "MISSING", valueFrom: { fieldRef: { fieldPath: "metadata.labels['missing']" } } },
    { name: "HOST", valueFrom: { fieldRef: { fieldPath: "spec.host" } } },
  ] };
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod",
    metadata: { name: "pod", namespace: "ns", uid: "uid", annotations: { z: value, a: "value" } },
    spec: { nodeName: "node", containers: [container], volumes: [{ name: "data", downwardAPI: { items: [
      { path: "annotations", fieldRef: { fieldPath: "metadata.annotations" } },
      { path: "missing", fieldRef: { fieldPath: "metadata.labels['missing']" } },
    ] } }] },
  };
  const manager = withoutMemoryMounts(new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node"));
  try {
    assert.equal(goQuote(value), quoted);
    assert.equal(goQuote("\u200b\u{e0001}"), '"\\u200b\\U000e0001"');
    const prepared = await manager.prepare(pod);
    const expected = 'a="value"\nz=' + quoted;
    const directory = join(root, "uid", "volumes", "data");
    assert.equal(await readFile(join(directory, "annotations"), "utf8"), expected);
    assert.equal(await readFile(join(directory, "missing"), "utf8"), "");
    const settings = await manager.containerSettings(container, prepared);
    const env = new Map(settings.envs.map(({ key, value: entry }) => [key, entry.toString()]));
    assert.equal(env.get("ANNOTATIONS"), expected);
    assert.equal(env.get("MISSING"), "");
    assert.equal(env.get("HOST"), "node");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
