import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";
import { goQuote } from "../../../src/util/go-string.js";
import { withoutMemoryMounts } from "../../helpers/volume-mounts.js";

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
    const env = new Map(settings.envs.map(({ key, value: entry }) => [key, entry!.toString()]));
    assert.equal(env.get("ANNOTATIONS"), expected);
    assert.equal(env.get("MISSING"), "");
    assert.equal(env.get("HOST"), "node");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("Downward API volume fields include Pod identity and address details", async () => {
  const root = await mkdtemp(join(tmpdir(), "downward-identity-"));
  const manager = withoutMemoryMounts(new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node"));
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod",
    metadata: {
      name: "web", namespace: "team", uid: "pod-uid", creationTimestamp: "2026-12-21T10:00:00Z",
      labels: { app: "web", malformed: 4 as unknown as string }, annotations: { owner: "team" },
    },
    spec: { nodeName: "worker", serviceAccountName: "builder", volumes: [{ name: "identity", downwardAPI: { items: [
      { path: "name", fieldRef: { fieldPath: "metadata.name" } },
      { path: "namespace", fieldRef: { fieldPath: "metadata.namespace" } },
      { path: "uid", fieldRef: { fieldPath: "metadata.uid" } },
      { path: "created", fieldRef: { fieldPath: "metadata.creationTimestamp" } },
      { path: "labels", fieldRef: { fieldPath: "metadata.labels" } },
      { path: "label", fieldRef: { fieldPath: "metadata.labels['app']" } },
      { path: "annotation", fieldRef: { fieldPath: "metadata.annotations['owner']" } },
      { path: "missing", fieldRef: { fieldPath: "metadata.annotations['missing']" } },
      { path: "node", fieldRef: { fieldPath: "spec.nodeName" } },
      { path: "service-account", fieldRef: { fieldPath: "spec.serviceAccountName" } },
      { path: "host-ip", fieldRef: { fieldPath: "status.hostIP" } },
      { path: "pod-ip", fieldRef: { fieldPath: "status.podIP" } },
      { path: "host-ips", fieldRef: { fieldPath: "status.hostIPs" } },
      { path: "pod-ips", fieldRef: { fieldPath: "status.podIPs" } },
    ] } }] },
    status: {
      hostIP: "192.0.2.1", podIP: "10.0.0.2",
      hostIPs: [{ ip: "192.0.2.1" }, { ip: "2001:db8::1" }],
      podIPs: [{ ip: "10.0.0.2" }, { ip: "2001:db8::2" }],
    },
  };
  try {
    await manager.prepare(pod);
    const directory = join(root, "pod-uid", "volumes", "identity");
    const expected: Record<string, string> = {
      uid: "pod-uid",
      name: "web",
      namespace: "team",
      created: "2026-12-21T10:00:00Z",
      labels: 'app="web"\nmalformed=""',
      label: "web",
      annotation: "team",
      missing: "",
      node: "worker",
      "service-account": "builder",
      "host-ip": "192.0.2.1",
      "pod-ip": "10.0.0.2",
      "host-ips": "192.0.2.1,2001:db8::1",
      "pod-ips": "10.0.0.2,2001:db8::2",
    };
    for (const [name, value] of Object.entries(expected)) assert.equal(await readFile(join(directory, name), "utf8"), value);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("Downward API environment fields provide defaults when Pod details are absent", async () => {
  const root = await mkdtemp(join(tmpdir(), "downward-default-fields-"));
  const manager = withoutMemoryMounts(new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node"));
  try {
    const prepared = await manager.prepare({ apiVersion: "v1", kind: "Pod", metadata: {
      name: "minimal", namespace: "ns", uid: "minimal-uid",
    } });
    const settings = await manager.containerSettings({ env: [
      { name: "SERVICE_ACCOUNT", valueFrom: { fieldRef: { fieldPath: "spec.serviceAccountName" } } },
      { name: "HOST_IPS", valueFrom: { fieldRef: { fieldPath: "status.hostIPs" } } },
      { name: "POD_IPS", valueFrom: { fieldRef: { fieldPath: "status.podIPs" } } },
      { name: "MISSING_LABEL", valueFrom: { fieldRef: { fieldPath: "metadata.labels['app']" } } },
    ] }, prepared);
    assert.deepEqual(settings.envs.map(({ key, value }) => [key, value!.toString()]), [
      ["SERVICE_ACCOUNT", "default"], ["HOST_IPS", ""], ["POD_IPS", ""], ["MISSING_LABEL", ""],
    ]);
    await assert.rejects(manager.containerSettings({ env: [
      { name: "HOST_IP", valueFrom: { fieldRef: { fieldPath: "status.hostIP" } } },
    ] }, prepared), /not supported/);
    await assert.rejects(manager.containerSettings({ env: [
      { name: "POD_IP", valueFrom: { fieldRef: { fieldPath: "status.podIP" } } },
    ] }, prepared), /not supported/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("Downward API volumes reject missing and unsupported field paths", async () => {
  const root = await mkdtemp(join(tmpdir(), "downward-invalid-field-"));
  const manager = withoutMemoryMounts(new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node"));
  const prepare = (fieldRef: Record<string, unknown>) => manager.prepare({
    apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "team", uid: "pod-uid" },
    spec: { volumes: [{ name: "identity", downwardAPI: { items: [{ path: "field", fieldRef }] } }] },
  });
  try {
    await assert.rejects(prepare({}), /fieldPath is required/);
    await assert.rejects(prepare({ fieldPath: "status.phase" }), /unsupported or unavailable Pod field/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
