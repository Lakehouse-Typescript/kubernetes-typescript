import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, readlink, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { parseFeatureGates, resolveFeatureGates } from "../../../src/config/feature-gates.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";
import { withoutMemoryMounts } from "../../helpers/volume-mounts.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

function pod(sources: Record<string, unknown>[], options: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns", uid: "pod-uid" },
    spec: { containers: [{ name: "app", image: "app" }], volumes: [{ name: "data", projected: { sources, ...options } }] } };
}

test("standalone Secret volumes use secretName and project decoded data", async () => {
  const directory = await mkdtemp(join(tmpdir(), "secret-volume-"));
  const requests: string[] = [];
  const api = { get: async (path: string) => {
    requests.push(path);
    return { data: { key: Buffer.from("secret value").toString("base64") } };
  } } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  const value = pod([]);
  value.spec!.volumes = [{ name: "data", secret: { secretName: "credentials" } }];
  try {
    await manager.prepare(value);
    assert.deepEqual(requests, ["/api/v1/namespaces/ns/secrets/credentials"]);
    assert.equal(await readFile(join(directory, "pod-uid", "volumes", "data", "key"), "utf8"), "secret value");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("projected volumes use top-level links, source order and atomic rollback", async () => {
  const directory = await mkdtemp(join(tmpdir(), "projected-volume-"));
  let value = "first";
  const api = {
    get: async (path: string) => path.includes("/configmaps/")
      ? { data: { same: "config", other: value } }
      : { data: { same: Buffer.from("secret").toString("base64") } },
    create: async () => ({ status: { token: "token" } }),
  } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  const root = join(directory, "pod-uid", "volumes", "data");
  const valuePod = pod([
    { configMap: { name: "config" } }, { secret: { name: "secret" } },
    { configMap: { name: "config", items: [{ key: "other", path: "nested/file" }] } },
  ]);
  try {
    await manager.prepare(valuePod);
    assert.equal(await readFile(join(root, "same"), "utf8"), "secret");
    assert.equal(await readlink(join(root, "nested")), "..data/nested");
    assert.equal(await readFile(join(root, "nested/file"), "utf8"), "first");
    const firstGeneration = await readlink(join(root, "..data"));
    value = "second";
    await manager.prepare(valuePod);
    assert.notEqual(await readlink(join(root, "..data")), firstGeneration);
    assert.equal(await readFile(join(root, "nested/file"), "utf8"), "second");

    await rm(join(root, "nested"));
    await manager.prepare(valuePod);
    assert.equal(await readlink(join(root, "nested")), "..data/nested");
    await rm(join(root, "nested"));
    await mkdir(join(root, "nested"));
    await symlink(relative(dirname(join(root, "nested/file")), join(root, "..data/nested/file")), join(root, "nested/file"));
    const staleDirectory = join(root, "stale");
    await mkdir(staleDirectory);
    const staleLink = join(staleDirectory, "legacy-link");
    await symlink(relative(dirname(staleLink), join(root, "..data/stale/legacy-link")), staleLink);
    const restarted = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
    await restarted.prepare(valuePod);
    assert.equal(await readlink(join(root, "nested")), "..data/nested");
    await assert.rejects(stat(staleDirectory), { code: "ENOENT" });

    const stableGeneration = await readlink(join(root, "..data"));
    await writeFile(join(root, "occupied"), "keep");
    const broken = pod([{ configMap: { name: "config", items: [{ key: "other", path: "occupied" }] } }]);
    await assert.rejects(restarted.prepare(broken), /non-managed file/);
    await assert.rejects(restarted.prepare(pod([{ configMap: { name: "config", items: [{ key: "absent", path: "missing" }] } }])),
      /does not contain key absent/);
    assert.equal(await readlink(join(root, "..data")), stableGeneration);
    assert.equal(await readFile(join(root, "nested/file"), "utf8"), "second");
    assert.equal(await readFile(join(root, "occupied"), "utf8"), "keep");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("projected volumes reject a data link with an unexpected target", async () => {
  const directory = await mkdtemp(join(tmpdir(), "projected-invalid-link-"));
  const root = join(directory, "pod-uid", "volumes", "data");
  const api = { get: async () => ({ data: { key: "value" } }) } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  try {
    await mkdir(root, { recursive: true });
    await symlink("not-a-projection-generation", join(root, "..data"));
    await assert.rejects(manager.prepare(pod([{ configMap: { name: "config" } }])), /unexpected target/);
    assert.equal(await readlink(join(root, "..data")), "not-a-projection-generation");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("projected ConfigMaps handle optional objects and keys and preserve binary data", async () => {
  const directory = await mkdtemp(join(tmpdir(), "projected-optional-"));
  const api = { get: async (path: string) => {
    if (path.endsWith("/missing")) throw new KubernetesApiError(404, "NotFound", "missing");
    return { data: { value: "text", invalid: 7 }, binaryData: { bytes: "AAE=", invalid: 7 } };
  } } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  const value = pod([
    { configMap: { name: "missing", optional: true } },
    { configMap: { name: "config", optional: true, items: [{ key: "absent", path: "ignored" }] } },
    { configMap: { name: "config", items: [{ key: "value", path: "text" }, { key: "bytes", path: "binary" }] } },
  ]);
  try {
    await manager.prepare(value);
    const root = join(directory, "pod-uid", "volumes", "data");
    assert.equal(await readFile(join(root, "text"), "utf8"), "text");
    assert.deepEqual(await readFile(join(root, "binary")), Buffer.from([0, 1]));
    await assert.rejects(manager.prepare(pod([{ configMap: { name: "missing" } }])), /missing/);
    await assert.rejects(manager.prepare(pod([{ unsupported: {} }])), /not supported yet/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("projected volumes skip empty entries and reject ambiguous or malformed sources", async () => {
  const directory = await mkdtemp(join(tmpdir(), "projected-shapes-"));
  const api = { get: async () => ({ data: { key: "value" } }) } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  try {
    await manager.prepare(pod([{}, { configMap: null }]));
    await assert.rejects(manager.prepare(pod([{ configMap: {}, secret: {} }])), /only one projection/);
    await assert.rejects(manager.prepare(pod([{ configMap: "malformed" }])), /must be an object/);
    await assert.rejects(manager.prepare(pod([{ serviceAccountToken: {} }])), /serviceAccountToken.path is required/);
    await assert.rejects(manager.prepare(pod([{ serviceAccountToken: { path: "token", expirationSeconds: 300 } }])),
      /expirationSeconds must be at least 600/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("projected service account tokens reject empty tokens and expired timestamps", async () => {
  let response: Record<string, unknown> = {};
  const directory = await mkdtemp(join(tmpdir(), "projected-token-errors-"));
  const api = { create: async () => response } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  const value = pod([{ serviceAccountToken: { path: "token" } }]);
  try {
    await assert.rejects(manager.prepare(value), /TokenRequest returned an empty service account token/);
    response = { status: { token: "token", expirationTimestamp: "2000-01-01T00:00:00Z" } };
    await assert.rejects(manager.prepare(value), /TokenRequest returned an invalid expirationTimestamp/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("projected token permissions honor fsGroup and gated file owners", async () => {
  const directory = await mkdtemp(join(tmpdir(), "projected-permissions-"));
  const api = {
    get: async () => ({ data: { key: "value" } }),
    create: async () => ({ status: { token: "token" } }),
  } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node", true));
  const uid = process.getuid!(), gid = process.getgid!();
  const value = pod([{ configMap: { name: "config", items: [{ key: "key", path: "item", user: uid }] } },
    { serviceAccountToken: { path: "token", user: uid } }], { defaultUser: uid, defaultMode: 0o644 });
  value.spec!.securityContext = { fsGroup: gid };
  const root = join(directory, "pod-uid", "volumes", "data");
  try {
    await manager.prepare(value);
    const token = await stat(join(root, "token"));
    assert.equal(token.uid, uid);
    assert.equal(token.gid, gid);
    assert.equal(token.mode & 0o777, 0o640);
    assert.equal((await stat(join(root, "item"))).mode & 0o777, 0o644);
    const standalone = structuredClone(value);
    delete standalone.spec!.securityContext;
    await manager.prepare(standalone);
    assert.equal((await stat(join(root, "token"))).mode & 0o777, 0o600);
    await assert.rejects(manager.prepare(pod([{ configMap: { name: "config", items: [
      { key: "key", path: "invalid-user", user: -1 },
    ] } }])), /valid Unix user ID/);
    assert.equal(resolveFeatureGates().AtomicWriteVolumeUserFields, false);
    assert.equal(resolveFeatureGates(parseFeatureGates("AtomicWriteVolumeUserFields=true")).AtomicWriteVolumeUserFields, true);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("API drops disabled volume user fields and validates enabled fields", { timeout: 15_000 }, async () => {
  for (const enabled of [false, true]) {
    const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test", atomicWriteVolumeUserFields: enabled });
    await server.listen();
    const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
    const base = "http://127.0.0.1:" + port;
    const headers = { authorization: "Bearer test", "content-type": "application/json" };
    try {
      await fetch(base + "/api/v1/namespaces", { method: "POST", headers,
        body: JSON.stringify({ apiVersion: "v1", kind: "Namespace", metadata: { name: "ns" } }) });
      const value = pod([{ configMap: { name: "config", items: [{ key: "key", path: "item", user: 123 }] } },
        { serviceAccountToken: { path: "token", user: 456 } }], { defaultUser: 789 });
      const response = await fetch(base + "/api/v1/namespaces/ns/pods", { method: "POST", headers, body: JSON.stringify(value) });
      const result = await response.json() as KubernetesObject;
      assert.equal(response.status, 201, JSON.stringify(result));
      const projected = ((result.spec!.volumes as { projected: Record<string, unknown> }[])[0]!).projected;
      assert.equal(projected.defaultUser, enabled ? 789 : undefined);
      const bad = pod([{ serviceAccountToken: { path: "token", user: -1 } }]);
      bad.metadata.name = "invalid";
      const invalid = await fetch(base + "/api/v1/namespaces/ns/pods", { method: "POST", headers, body: JSON.stringify(bad) });
      assert.equal(invalid.status, enabled ? 422 : 201);
      const duplicate = pod([{ configMap: { name: "config", items: [{ key: "key", path: "same" }] } },
        { secret: { name: "secret", items: [{ key: "key", path: "same" }] } }]);
      duplicate.metadata.name = "duplicate";
      const rejected = await fetch(base + "/api/v1/namespaces/ns/pods", { method: "POST", headers, body: JSON.stringify(duplicate) });
      assert.equal(rejected.status, 422);
    } finally {
      await server.close();
    }
  }
});
