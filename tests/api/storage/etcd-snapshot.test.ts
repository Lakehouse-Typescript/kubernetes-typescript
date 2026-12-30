import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import protobuf from "protobufjs";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { restoreEtcdSnapshot, saveEtcdSnapshot, verifyEtcdSnapshot } from "../../../src/storage/etcd-snapshot.js";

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
    await assert.rejects(saveEtcdSnapshot({ endpoint: "http://127.0.0.1", path: join(dir, "snapshot.db"), timeoutMs: 200 }));
    await assert.rejects(saveEtcdSnapshot({ endpoint: "https://127.0.0.1:1", path: join(dir, "snapshot.db"),
      ca: Buffer.from("test CA"), timeoutMs: 200 }));
    assert.deepEqual(await readdir(dir), []);
    await assert.rejects(saveEtcdSnapshot({ endpoint: "http://user:password@localhost:2379", path: join(dir, "snapshot.db") }), /invalid/);
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test("snapshot streaming writes and verifies response chunks before publication", async () => {
  const dir = await mkdtemp(join(tmpdir(), "k8s-snapshot-"));
  const server = new grpc.Server();
  const path = join(dir, "snapshot.db");
  const data = Buffer.alloc(512, 42), hash = createHash("sha256").update(data).digest();
  const snapshotType = protobuf.parse(`syntax = "proto3";
    message ResponseHeader { int64 revision = 3; }
    message SnapshotResponse { ResponseHeader header = 1; uint64 remaining_bytes = 2; bytes blob = 3; string version = 4; }
  `).root.lookupType("SnapshotResponse");
  const firstResponse = Buffer.from(snapshotType.encode(snapshotType.create({ header: { revision: 123 }, blob: Buffer.concat([data, hash]),
    version: "" })).finish());
  const secondResponse = Buffer.from(snapshotType.encode(snapshotType.create({ version: "3.5.0" })).finish());
  let token: string | undefined;
  const service = { Snapshot: {
    path: "/etcdserverpb.Maintenance/Snapshot", requestStream: false, responseStream: true,
    requestSerialize: (value: Buffer) => value, requestDeserialize: (value: Buffer) => value,
    responseSerialize: (value: Buffer) => value, responseDeserialize: (value: Buffer) => value,
  } } as grpc.ServiceDefinition;
  server.addService(service, { Snapshot: (call: grpc.ServerWritableStream<Buffer, Buffer>) => {
    token = call.metadata.get("token")[0] as string | undefined;
    call.write(firstResponse);
    call.write(secondResponse);
    call.end();
  } });
  try {
    const port = await new Promise<number>((resolve, reject) => server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(),
      (error, boundPort) => error ? reject(error) : resolve(boundPort)));
    const controller = new AbortController();
    const result = await saveEtcdSnapshot({ endpoint: `http://127.0.0.1:${port}`, path, token: "snapshot-token", signal: controller.signal });
    assert.deepEqual(result, { bytes: data.length + hash.length, sha256: hash.toString("hex"), revision: "123", version: "3.5.0" });
    assert.equal(token, "snapshot-token");
    assert.deepEqual(await readFile(path), Buffer.concat([data, hash]));
    assert.equal((await stat(path)).mode & 0o777, 0o600);
    assert.deepEqual((await readdir(dir)).sort(), ["snapshot.db"]);
  } finally {
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    await rm(dir, { recursive: true, force: true });
  }
});

test("snapshot preflight validates TLS, timeout, member and revision settings", async () => {
  const dir = await mkdtemp(join(tmpdir(), "k8s-snapshot-"));
  const path = join(dir, "snapshot.db");
  const restore = { path, dataDirectory: join(dir, "restored"), name: "member", peerUrl: "http://127.0.0.1:2380",
    revisionBump: "100" };
  try {
    await assert.rejects(saveEtcdSnapshot({ endpoint: "http://127.0.0.1:2379", path, certificate: Buffer.from("cert") }),
      /certificate and private key must be supplied together/);
    await assert.rejects(saveEtcdSnapshot({ endpoint: "http://127.0.0.1:2379", path,
      certificate: Buffer.from("cert"), privateKey: Buffer.from("key") }), /TLS options require an HTTPS/);
    await assert.rejects(saveEtcdSnapshot({ endpoint: "http://127.0.0.1:2379", path, timeoutMs: 0 }),
      /timeout must be a positive integer/);
    await assert.rejects(saveEtcdSnapshot({ endpoint: "http://127.0.0.1:2379", path, signal: AbortSignal.abort() }),
      { name: "AbortError" });

    await assert.rejects(restoreEtcdSnapshot({ ...restore, name: "bad/member" }), /invalid etcd member name/);
    await assert.rejects(restoreEtcdSnapshot({ ...restore, peerUrl: "http://user@127.0.0.1:2380" }), /invalid etcd peer URL/);
    for (const revisionBump of ["0", "01", "9223372036854775808"]) {
      await assert.rejects(restoreEtcdSnapshot({ ...restore, revisionBump }), /revision bump must be a positive int64/);
    }
    await assert.rejects(restoreEtcdSnapshot({ ...restore, path: "" }), /snapshot and new data directory are required/);
    await assert.rejects(restoreEtcdSnapshot({ ...restore, signal: AbortSignal.abort() }), { name: "AbortError" });
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test("snapshot restore verifies the database and passes default cluster settings to etcdutl", async () => {
  const dir = await mkdtemp(join(tmpdir(), "k8s-snapshot-"));
  const path = join(dir, "snapshot.db"), dataDirectory = join(dir, "restored");
  const etcdutl = join(dir, "etcdutl"), argumentsPath = join(dir, "restore-arguments");
  const peerUrl = "http://127.0.0.1:2380";
  try {
    const data = Buffer.alloc(512, 42);
    const hash = createHash("sha256").update(data).digest();
    await writeFile(path, Buffer.concat([data, hash]));
    await writeFile(etcdutl, `#!/bin/sh\nif [ "$2" = "status" ]; then\n  printf '%s\\n' '{"revision":10}'\nelse\n  printf '%s\\n' "$@" > '${argumentsPath}'\nfi\n`, { mode: 0o700 });
    const controller = new AbortController();
    const result = await restoreEtcdSnapshot({ path, dataDirectory, name: "member", peerUrl, revisionBump: "20", etcdutl,
      signal: controller.signal });
    assert.deepEqual(result, { bytes: data.length + hash.length, sha256: hash.toString("hex") });
    const args = (await readFile(argumentsPath, "utf8")).trim().split("\n");
    assert.deepEqual(args.slice(0, 7), ["snapshot", "restore", path, `--data-dir=${dataDirectory}`, "--name=member",
      `--initial-advertise-peer-urls=${peerUrl}`, `--initial-cluster=member=${peerUrl}`]);
    assert.match(args[7] ?? "", /^--initial-cluster-token=[0-9a-f-]{36}$/);
    assert.deepEqual(args.slice(8), ["--bump-revision=20", "--mark-compacted"]);
    assert.equal((await stat(dataDirectory)).isDirectory(), true);
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test("snapshot restore reports invalid status output and etcdutl restore failures", async () => {
  const dir = await mkdtemp(join(tmpdir(), "k8s-snapshot-"));
  const path = join(dir, "snapshot.db"), dataDirectory = join(dir, "restored"), etcdutl = join(dir, "etcdutl");
  const options = { path, dataDirectory, name: "member", peerUrl: "http://127.0.0.1:2380", revisionBump: "1", etcdutl };
  const writeTool = (revision: string, failRestore: boolean) => writeFile(etcdutl,
    `#!/bin/sh\nif [ "$2" = "status" ]; then\n  printf '%s\\n' '${revision}'\nelse\n  printf '%s\\n' 'restore failed' >&2\n  ${failRestore ? "exit 2" : "exit 0"}\nfi\n`, { mode: 0o700 });
  try {
    const data = Buffer.alloc(512, 42);
    await writeFile(path, Buffer.concat([data, createHash("sha256").update(data).digest()]));
    await writeTool("{\"version\":\"3.0\"}", false);
    await assert.rejects(restoreEtcdSnapshot(options), /snapshot revision and bump exceed/);
    await assert.rejects(stat(dataDirectory), { code: "ENOENT" });
    await writeTool("{\"revision\":10}", true);
    await assert.rejects(restoreEtcdSnapshot(options), /etcdutl restore failed \(2\): restore failed/);
    assert.equal((await stat(dataDirectory)).isDirectory(), true);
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
