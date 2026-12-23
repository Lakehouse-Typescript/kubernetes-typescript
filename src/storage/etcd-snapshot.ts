import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { createReadStream } from "node:fs";
import { link, mkdir, open, unlink } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { execFile, spawn } from "node:child_process";
import { promisify } from "node:util";
import * as grpc from "@grpc/grpc-js";
import protobuf from "protobufjs";

const executeFile = promisify(execFile);

// The snapshot RPC is a server stream. Only the fields used here are needed.
const snapshotResponse = protobuf.parse(`
  syntax = "proto3";
  message ResponseHeader { int64 revision = 3; }
  message SnapshotResponse {
    ResponseHeader header = 1;
    uint64 remaining_bytes = 2;
    bytes blob = 3;
    string version = 4;
  }
`).root.lookupType("SnapshotResponse");

interface SnapshotChunk {
  header?: { revision?: { toString(): string } | number };
  blob?: Buffer;
  version?: string;
}

export interface SnapshotInfo {
  bytes: number;
  sha256: string;
}

export interface EtcdSnapshotOptions {
  endpoint: string;
  path: string;
  ca?: Buffer;
  certificate?: Buffer;
  privateKey?: Buffer;
  token?: string;
  timeoutMs?: number;
  signal?: AbortSignal;
}

class SnapshotDigest {
  private readonly hash = createHash("sha256");
  private tail = Buffer.alloc(0);
  private bytes = 0;

  update(chunk: Buffer): void {
    this.bytes += chunk.length;
    const combined = Buffer.concat([this.tail, chunk]);
    const split = Math.max(0, combined.length - 32);
    this.hash.update(combined.subarray(0, split));
    this.tail = Buffer.from(combined.subarray(split));
  }

  finish(): SnapshotInfo {
    // etcd appends the SHA-256 digest to a page-aligned backend database.
    if (this.bytes <= 32 || this.bytes % 512 !== 32 || this.tail.length !== 32) {
      throw new Error("etcd snapshot checksum is missing");
    }
    const digest = this.hash.digest();
    if (!timingSafeEqual(digest, this.tail)) throw new Error("etcd snapshot checksum does not match");
    return { bytes: this.bytes, sha256: digest.toString("hex") };
  }
}

export async function verifyEtcdSnapshot(path: string): Promise<SnapshotInfo> {
  const digest = new SnapshotDigest();
  for await (const chunk of createReadStream(path)) digest.update(chunk as Buffer);
  return digest.finish();
}

export async function saveEtcdSnapshot(options: EtcdSnapshotOptions): Promise<SnapshotInfo & { revision?: string; version?: string }> {
  const url = new URL(options.endpoint);
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password ||
      url.pathname !== "/" || url.search || url.hash) throw new Error("invalid etcd snapshot endpoint");
  if ((options.certificate === undefined) !== (options.privateKey === undefined)) {
    throw new Error("etcd client certificate and private key must be supplied together");
  }
  if (url.protocol === "http:" && (options.ca || options.certificate || options.privateKey)) {
    throw new Error("TLS options require an HTTPS etcd endpoint");
  }
  const timeout = options.timeoutMs ?? 300_000;
  if (!Number.isSafeInteger(timeout) || timeout <= 0) throw new Error("snapshot timeout must be a positive integer");
  options.signal?.throwIfAborted();
  const credentials = url.protocol === "https:"
    ? grpc.credentials.createSsl(options.ca, options.privateKey, options.certificate)
    : grpc.credentials.createInsecure();
  const client = new grpc.Client(`${url.hostname}:${url.port || (url.protocol === "https:" ? "443" : "80")}`, credentials);
  const metadata = new grpc.Metadata();
  if (options.token) metadata.set("token", options.token);
  const part = join(dirname(options.path), `.etcd-snapshot-${randomUUID()}.part`);
  let file: Awaited<ReturnType<typeof open>> | undefined;
  let created = false;
  let stream: grpc.ClientReadableStream<SnapshotChunk> | undefined;
  const cancel = () => stream?.cancel();
  try {
    file = await open(part, "wx", 0o600);
    created = true;
    stream = client.makeServerStreamRequest(
      "/etcdserverpb.Maintenance/Snapshot", () => Buffer.alloc(0),
      (bytes: Buffer) => {
        const response = snapshotResponse.decode(bytes) as unknown as SnapshotChunk;
        return response.blob === undefined ? response : { ...response, blob: Buffer.from(response.blob) };
      },
      {}, metadata, { deadline: Date.now() + timeout },
    );
    options.signal?.addEventListener("abort", cancel, { once: true });
    if (options.signal?.aborted) cancel();
    const digest = new SnapshotDigest();
    let revision: string | undefined;
    let version: string | undefined;
    for await (const response of stream) {
      revision ??= response.header?.revision?.toString();
      version ??= response.version || undefined;
      const blob = response.blob ?? Buffer.alloc(0);
      digest.update(blob);
      await file.writeFile(blob);
    }
    options.signal?.throwIfAborted();
    const info = digest.finish();
    await file.sync();
    await file.close();
    file = undefined;
    // Publish atomically without replacing an existing backup.
    await link(part, options.path);
    const directory = await open(dirname(options.path), "r");
    try { await directory.sync(); } finally { await directory.close(); }
    return { ...info, revision, version };
  } finally {
    options.signal?.removeEventListener("abort", cancel);
    stream?.cancel();
    client.close();
    await file?.close().catch(() => undefined);
    if (created) await unlink(part).catch(() => undefined);
  }
}

export interface EtcdRestoreOptions {
  path: string;
  dataDirectory: string;
  name: string;
  peerUrl: string;
  revisionBump: string;
  initialCluster?: string;
  clusterToken?: string;
  etcdutl?: string;
  signal?: AbortSignal;
}

export async function restoreEtcdSnapshot(options: EtcdRestoreOptions): Promise<SnapshotInfo> {
  if (!/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/.test(options.name)) throw new Error("invalid etcd member name");
  const peer = new URL(options.peerUrl);
  if (!["http:", "https:"].includes(peer.protocol) || peer.username || peer.password ||
      peer.pathname !== "/" || peer.search || peer.hash || !peer.port) throw new Error("invalid etcd peer URL");
  const maxRevision = 9_223_372_036_854_775_807n;
  if (!/^[1-9][0-9]*$/.test(options.revisionBump) || BigInt(options.revisionBump) > maxRevision) {
    throw new Error("revision bump must be a positive int64");
  }
  if (!options.dataDirectory || !options.path) throw new Error("snapshot and new data directory are required");
  options.signal?.throwIfAborted();
  const path = resolve(options.path);
  const dataDirectory = resolve(options.dataDirectory);
  const etcdutl = options.etcdutl ?? "etcdutl";
  const info = await verifyEtcdSnapshot(path);
  options.signal?.throwIfAborted();
  // etcdutl also checks the database structure and reports its latest revision.
  const { stdout } = await executeFile(etcdutl, ["snapshot", "status", path, "--write-out=json"], {
    signal: options.signal, maxBuffer: 65_536,
  });
  const revision = /"revision"\s*:\s*(\d+)/.exec(stdout)?.[1];
  if (revision === undefined || BigInt(revision) + BigInt(options.revisionBump) > maxRevision) {
    throw new Error("snapshot revision and bump exceed the supported revision range");
  }
  options.signal?.throwIfAborted();
  // Reserve a new directory. Existing data directories are never reused.
  await mkdir(dataDirectory, { mode: 0o700 });
  const peerUrl = options.peerUrl.replace(/\/$/, "");
  const args = ["snapshot", "restore", path,
    `--data-dir=${dataDirectory}`, `--name=${options.name}`,
    `--initial-advertise-peer-urls=${peerUrl}`,
    `--initial-cluster=${options.initialCluster ?? `${options.name}=${peerUrl}`}`,
    `--initial-cluster-token=${options.clusterToken ?? randomUUID()}`,
    `--bump-revision=${options.revisionBump}`, "--mark-compacted"];
  await new Promise<void>((resolve, reject) => {
    const child = spawn(etcdutl, args, {
      stdio: ["ignore", "ignore", "pipe"], signal: options.signal, shell: false,
    });
    let stderr = "";
    child.stderr.on("data", (chunk: Buffer) => { stderr = (stderr + chunk.toString()).slice(-8192); });
    child.once("error", reject);
    child.once("close", (code, signal) => {
      if (code === 0) resolve();
      else reject(new Error(`etcdutl restore failed (${signal ?? code ?? "unknown"}): ${stderr.trim()}`));
    });
  });
  return info;
}
