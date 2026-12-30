import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { dropDisabledEnvFiles, validateEnvFiles } from "../../../src/api/env-files.js";
import type { KubernetesObject, StatusCause } from "../../../src/api/types.js";
import { readEnvFile } from "../../../src/node/env-file.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";

const linux = { skip: process.platform !== "linux" };

function pod(): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns", uid: "uid" },
    spec: {
      volumes: [{ name: "data", emptyDir: {} }],
      containers: [{ name: "app", image: "app", env: [
        { name: "VALUE", valueFrom: { fileKeyRef: { volumeName: "data", path: "vars", key: "VALUE" } } },
        { name: "OPTIONAL", valueFrom: { fileKeyRef: { volumeName: "data", path: "vars", key: "MISSING", optional: true } } },
      ] }],
    },
  };
}

test("environment files read quoted and multiline values across line endings", linux, async () => {
  const root = await mkdtemp(join(tmpdir(), "environment-file-"));
  try {
    await writeFile(join(root, "vars"), "# comment\r\n  NAME='value' # note\r\nMULTI='first\r\nsecond'\r\nEMPTY=''\r\nLAST='tail'");
    assert.equal(await readEnvFile(root, "vars", "NAME"), "value");
    assert.equal(await readEnvFile(root, "vars", "MULTI"), "first\nsecond");
    assert.equal(await readEnvFile(root, "vars", "EMPTY"), "");
    assert.equal(await readEnvFile(root, "vars", "LAST"), "tail");
    assert.equal(await readEnvFile(root, "vars", "MISSING"), "");
    await writeFile(join(root, "vars"), "OTHER= 'ignored'\nMATCH='value'\n");
    assert.equal(await readEnvFile(root, "vars", "OTHER"), "");
    assert.equal(await readEnvFile(root, "vars", "MATCH"), "value");
    await mkdir(join(root, "directory"));
    await assert.rejects(readEnvFile(root, "directory", "NAME"), /regular file/);
    await writeFile(join(root, "bad"), "NAME='value' trailing\n");
    await assert.rejects(readEnvFile(root, "bad", "NAME"), /unexpected content/);
    await writeFile(join(root, "bad"), "NAME=unquoted\n");
    await assert.rejects(readEnvFile(root, "bad", "NAME"), /single quotes/);
    await writeFile(join(root, "bad"), "NAME='unclosed\n");
    await assert.rejects(readEnvFile(root, "bad", "NAME"), /unclosed/);
    await writeFile(join(root, "bad"), "NAME='" + "x".repeat(65_536));
    await assert.rejects(readEnvFile(root, "bad", "NAME"), /too long/);
    await writeFile(join(root, "bad"), "invalid assignment\n");
    await assert.rejects(readEnvFile(root, "bad", "NAME"), /invalid environment file assignment/);
    await writeFile(join(root, "bad"), "NAME ='value'\n");
    await assert.rejects(readEnvFile(root, "bad", "NAME"), /whitespace before environment assignment/);
    await writeFile(join(root, "bad"), "\nNAME='" + "x".repeat(65_536) + "\n");
    await assert.rejects(readEnvFile(root, "bad", "NAME"), /too long/);
    const stop = new AbortController();
    stop.abort();
    await assert.rejects(readEnvFile(root, "vars", "NAME", stop.signal), { name: "AbortError" });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("environment files resolve from emptyDir and follow the feature gate", linux, async () => {
  const root = await mkdtemp(join(tmpdir(), "environment-volume-"));
  const manager = new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node");
  const value = pod();
  try {
    const prepared = await manager.prepare(value);
    await writeFile(join(root, "uid", "volumes", "data", "vars"), "VALUE='hello'\n");
    const container = (value.spec!.containers as Record<string, unknown>[])[0]!;
    const settings = await manager.containerSettings(container, prepared);
    assert.deepEqual(settings.envs.map(({ key, value: bytes }) => [key, bytes?.toString()]), [["VALUE", "hello"]]);
    manager.configureEnvFiles(false);
    const disabled = await manager.containerSettings(container, prepared);
    assert.deepEqual(disabled.envs.map(({ key, value: bytes }) => [key, bytes?.toString()]), [["VALUE", ""], ["OPTIONAL", ""]]);
    manager.configureEnvFiles(true);
    await writeFile(join(root, "uid", "volumes", "data", "vars"), "VALUE=broken\n");
    await assert.rejects(manager.containerSettings(container, prepared), /couldn't parse env file/);
    const missing = { name: "MISSING", valueFrom: { fileKeyRef: { volumeName: "missing", path: "vars", key: "VALUE" } } };
    await assert.rejects(manager.containerSettings({ env: [missing] }, prepared), /emptyDir/);
    await assert.rejects(manager.containerSettings({ env: [{ name: "BAD", valueFrom: { fileKeyRef: { volumeName: "data" } } }] }, prepared),
      /requires volumeName, path, and key/);
    await writeFile(join(root, "uid", "volumes", "data", "vars"), "VALUE='hello'\n");
    await assert.rejects(manager.containerSettings({ env: [{ name: "REQUIRED", valueFrom: {
      fileKeyRef: { volumeName: "data", path: "vars", key: "MISSING" },
    } }] }, prepared), /environment variable key .* not found in file/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("environment file selectors validate volumes and preserve existing gated fields", () => {
  const value = pod();
  const causes: StatusCause[] = [];
  validateEnvFiles(value.spec!, "spec", causes);
  assert.deepEqual<StatusCause[]>(causes, []);
  const invalid = structuredClone(value);
  invalid.spec!.containers = [{ name: "app", env: [{ name: "BAD", valueFrom: {
    fileKeyRef: { volumeName: "missing", path: "../vars", key: "bad=key" },
  } }] }];
  validateEnvFiles(invalid.spec!, "spec", causes);
  assert.deepEqual(causes.map((cause) => cause.field), [
    "spec.containers[0].env[0].valueFrom.fileKeyRef.key",
    "spec.containers[0].env[0].valueFrom.fileKeyRef.volumeName",
    "spec.containers[0].env[0].valueFrom.fileKeyRef.path",
  ]);
  const retained = structuredClone(value);
  dropDisabledEnvFiles(retained, value);
  assert.deepEqual(retained.spec, value.spec);
  dropDisabledEnvFiles(value);
  assert.deepEqual((value.spec!.containers as Record<string, unknown>[])[0]!.env, [
    { name: "VALUE", valueFrom: {} }, { name: "OPTIONAL", valueFrom: {} },
  ]);
});

test("environment file references reject malformed records and volume sources", () => {
  const causes: StatusCause[] = [];
  validateEnvFiles({
    volumes: [{ name: "config", configMap: { name: "config" } }, { name: "data", emptyDir: {} }],
    containers: [{ env: [
      { valueFrom: { fileKeyRef: "invalid" } },
      { valueFrom: { fileKeyRef: { key: "", volumeName: "", path: "" } } },
      { valueFrom: { fileKeyRef: { key: "bad=key", volumeName: "BadName", path: "../vars" } } },
      { valueFrom: { fileKeyRef: { key: "KEY", volumeName: "config", path: "vars" } } },
    ] }],
  }, "spec", causes);
  const fields = causes.map((cause) => cause.field ?? "");
  for (const suffix of [
    ".key", ".volumeName", ".path", ".volumeName",
  ]) assert.ok(fields.some((field) => field.endsWith("fileKeyRef" + suffix)), suffix);
  assert.equal(fields.filter((field) => field.endsWith("fileKeyRef.volumeName")).length, 3);
  assert.equal(fields.filter((field) => field.endsWith("fileKeyRef.path")).length, 2);
});
