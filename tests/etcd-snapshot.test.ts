import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { EtcdV3ObjectStore } from "../src/storage/etcd-v3-object-store.js";
import { restoreEtcdSnapshot, saveEtcdSnapshot, verifyEtcdSnapshot } from "../src/storage/etcd-snapshot.js";

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

async function stop(child: ChildProcess): Promise<void> {
  if (child.pid === undefined || child.exitCode !== null || child.signalCode !== null) return;
  await new Promise<void>((resolve) => { child.once("exit", () => resolve()); child.kill("SIGTERM"); });
}

async function startEtcd(binary: string, data: string, endpoint: string, peer: string, token: string): Promise<ChildProcess> {
  const child = spawn(binary, ["--name", "member", "--data-dir", data,
    "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
    "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
    "--initial-cluster", `member=${peer}`, "--initial-cluster-token", token, "--log-level", "error"],
  { stdio: ["ignore", "ignore", "pipe"] });
  let errors = "";
  child.stderr!.on("data", (chunk: Buffer) => { errors = (errors + chunk.toString()).slice(-4096); });
  child.on("error", (error) => { errors += error.message; });
  try {
    for (let attempt = 0; attempt < 150; attempt++) {
      if (child.exitCode !== null || child.signalCode !== null) throw new Error(`etcd exited: ${errors}`);
      try {
        const response = await fetch(endpoint + "/health", { signal: AbortSignal.timeout(500) });
        if (response.ok) return child;
      } catch { /* Wait for the local member to start. */ }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    throw new Error(`etcd did not start: ${errors}`);
  } catch (error) { await stop(child); throw error; }
}

test("snapshot verification detects missing and damaged checksums", async () => {
  const dir = await mkdtemp(join(tmpdir(), "k8s-snapshot-"));
  try {
    const path = join(dir, "snapshot.db");
    const data = Buffer.alloc(1024, 42);
    const hash = createHash("sha256").update(data).digest();
    await writeFile(path, Buffer.concat([data, hash]));
    assert.deepEqual(await verifyEtcdSnapshot(path), { bytes: 1056, sha256: hash.toString("hex") });
    const damaged = await readFile(path);
    damaged[100] = 0;
    await writeFile(path, damaged);
    await assert.rejects(verifyEtcdSnapshot(path), /checksum does not match/);
    await writeFile(path, data);
    await assert.rejects(verifyEtcdSnapshot(path), /checksum is missing/);
    await assert.rejects(restoreEtcdSnapshot({ path, dataDirectory: join(dir, "new"), name: "member",
      peerUrl: "http://127.0.0.1:2380", revisionBump: "100" }), /checksum is missing/);
    assert.deepEqual(await readdir(dir), ["snapshot.db"]);
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test("snapshot failure removes temporary files", async () => {
  const dir = await mkdtemp(join(tmpdir(), "k8s-snapshot-"));
  try {
    const port = await freePort();
    await assert.rejects(saveEtcdSnapshot({ endpoint: `http://127.0.0.1:${port}`,
      path: join(dir, "snapshot.db"), timeoutMs: 500 }));
    assert.deepEqual(await readdir(dir), []);
    await assert.rejects(saveEtcdSnapshot({ endpoint: "http://user:password@localhost:2379", path: join(dir, "snapshot.db") }), /invalid/);
  } finally { await rm(dir, { recursive: true, force: true }); }
});

const binary = process.env.KUBERNETES_TEST_ETCD_BINARY;
const etcdutl = process.env.KUBERNETES_TEST_ETCDUTL_BINARY;
test("etcd snapshot restores Kubernetes objects into a fresh member", { skip: !binary || !etcdutl, timeout: 60_000 }, async () => {
  const dir = await mkdtemp(join(tmpdir(), "k8s-snapshot-"));
  const endpoint = `http://127.0.0.1:${await freePort()}`;
  const peer = `http://127.0.0.1:${await freePort()}`;
  const path = join(dir, "snapshot.db"), dataDirectory = join(dir, "restored");
  const resource = new ResourceRegistry().getByPlural("configmaps")!;
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint], prefix: "/snapshot-test" });
  let child: ChildProcess | undefined;
  try {
    child = await startEtcd(binary!, join(dir, "original"), endpoint, peer, "original");
    const object = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "saved", namespace: "default" }, data: { value: "before" } };
    await store.create(resource, object);
    const snapshot = await saveEtcdSnapshot({ endpoint, path });
    assert.deepEqual(await verifyEtcdSnapshot(path), { bytes: snapshot.bytes, sha256: snapshot.sha256 });
    if (process.platform !== "win32") assert.equal((await stat(path)).mode & 0o777, 0o600);
    await assert.rejects(saveEtcdSnapshot({ endpoint, path }), { code: "EEXIST" });
    await store.create(resource, { ...object, metadata: { name: "later", namespace: "default" } });
    const oldRevision = await store.currentRevision();
    await stop(child);
    child = undefined;
    await restoreEtcdSnapshot({ path, dataDirectory, name: "member", peerUrl: peer, revisionBump: "10000", clusterToken: "restored", etcdutl });
    await assert.rejects(restoreEtcdSnapshot({ path, dataDirectory, name: "member", peerUrl: peer, revisionBump: "10000", etcdutl }), { code: "EEXIST" });
    child = await startEtcd(binary!, dataDirectory, endpoint, peer, "restored");
    assert.equal((await store.get(resource, "default", "saved"))?.data?.value, "before");
    assert.equal(await store.get(resource, "default", "later"), undefined);
    assert.ok(BigInt(await store.currentRevision()) > BigInt(oldRevision));
    const key = Buffer.from("/snapshot-test/configmaps/default/saved").toString("base64");
    const response = await fetch(endpoint + "/v3/kv/range", { method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ key, revision: oldRevision }) });
    assert.match(await response.text(), /compacted/i);
  } finally {
    if (child) await stop(child);
    await store.close();
    await rm(dir, { recursive: true, force: true });
  }
});
