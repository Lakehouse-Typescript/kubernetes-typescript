import assert from "node:assert/strict";
import { execFile, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { copyFile, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:https";
import { createServer as createTcpServer } from "node:net";
import type { ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { TLSSocket } from "node:tls";
import test from "node:test";
import { promisify } from "node:util";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";
import { EtcdHttpTransport } from "../../../src/storage/etcd-http-transport.js";
import { saveEtcdSnapshot, verifyEtcdSnapshot } from "../../../src/storage/etcd-snapshot.js";

const execute = promisify(execFile);
const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

async function issue(directory: string, name: string, ca: boolean): Promise<{ cert: string; key: string }> {
  const cert = join(directory, name + ".crt"), key = join(directory, name + ".key"), csr = join(directory, name + ".csr");
  const keyArgs = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", key];
  if (ca) {
    await execute("openssl", ["req", "-x509", "-new", ...keyArgs, "-out", cert, "-days", "1", "-subj", "/CN=test-ca"]);
  } else {
    await execute("openssl", ["req", "-new", ...keyArgs, "-out", csr, "-subj", `/CN=${name}`]);
    const ext = join(directory, name + ".ext");
    await writeFile(ext, "subjectAltName=IP:127.0.0.1\n");
    await execute("openssl", ["x509", "-req", "-in", csr, "-CA", join(directory, "ca.crt"), "-CAkey", join(directory, "ca.key"),
      "-CAcreateserial", "-out", cert, "-days", "1", "-extfile", ext]);
  }
  return { cert, key };
}

async function until(check: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail("timed out waiting for TLS rotation");
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
}

async function freePort(): Promise<number> {
  const server = createTcpServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test("etcd HTTP transport rotates client credentials and reconnects watches", { skip: !opensslAvailable, timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-tls-"));
  let server: Server | undefined;
  let store: EtcdV3ObjectStore | undefined;
  let transport: EtcdHttpTransport | undefined;
  let watch: Awaited<ReturnType<EtcdV3ObjectStore["watch"]>> | undefined;
  try {
    const ca = await issue(directory, "ca", true);
    const serving = await issue(directory, "server", false);
    const first = await issue(directory, "client-a", false);
    const second = await issue(directory, "client-b", false);
    const certFile = join(directory, "active.crt"), keyFile = join(directory, "active.key");
    await Promise.all([copyFile(first.cert, certFile), copyFile(first.key, keyFile)]);
    const requests: Array<{ path?: string; name?: string | string[] }> = [];
    let heldResponse: ServerResponse | undefined;
    server = createServer({ key: await readFile(serving.key), cert: await readFile(serving.cert), ca: await readFile(ca.cert),
      requestCert: true, rejectUnauthorized: true }, (request, response) => {
      const socket = request.socket as TLSSocket;
      requests.push({ path: request.url, name: socket.getPeerCertificate().subject.CN });
      if (request.url === "/held") {
        heldResponse = response;
        response.writeHead(200).write("start");
      } else if (request.url === "/v3/watch") {
        response.writeHead(200, { "content-type": "application/json" });
        response.write('{"result":{"created":true}}\n');
      } else {
        response.writeHead(200, { "content-type": "application/json" });
        response.end('{"header":{"revision":"1"}}');
      }
    });
    await new Promise<void>((resolve) => server!.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const endpoint = `https://127.0.0.1:${address.port}`;
    assert.throws(() => new EtcdV3ObjectStore({ endpoints: ["http://localhost:2379"], tls: { caFile: ca.cert } }), /HTTPS/);
    assert.throws(() => new EtcdV3ObjectStore({ endpoints: [endpoint], tls: { certificateFile: certFile } }), /both/);
    store = new EtcdV3ObjectStore({ endpoints: [endpoint], tls: { caFile: ca.cert, certificateFile: certFile,
      keyFile, reloadIntervalMs: 100 } });
    transport = new EtcdHttpTransport([endpoint], { caFile: ca.cert, certificateFile: certFile,
      keyFile, reloadIntervalMs: 100 });
    assert.equal(await store.currentRevision(), "1");
    const held = await transport.fetch(endpoint + "/held", {});
    const heldBody = held.text();
    void heldBody.catch(() => undefined);
    const resource = new ResourceRegistry().getByPlural("configmaps")!;
    watch = await store.watch({ resource, resourceVersion: "1", includeInitialState: false });
    await until(() => requests.some((request) => request.path === "/v3/watch" && request.name === "client-a"));
    await writeFile(keyFile, "invalid key");
    await new Promise((resolve) => setTimeout(resolve, 250));
    assert.equal(await store.currentRevision(), "1");
    assert.equal(requests.at(-1)?.name, "client-a");
    await Promise.all([copyFile(second.cert, certFile), copyFile(second.key, keyFile)]);
    await until(async () => {
      await store!.currentRevision();
      return requests.some((request) => request.path === "/v3/watch" && request.name === "client-b");
    });
    await until(async () => {
      await (await transport!.fetch(endpoint + "/probe", {})).text();
      return requests.some((request) => request.path === "/probe" && request.name === "client-b");
    });
    assert.ok(heldResponse);
    heldResponse.end("finish");
    assert.equal(await heldBody, "startfinish");
  } finally {
    watch?.close();
    await store?.close();
    await transport?.close();
    if (server) await new Promise<void>((resolve) => { server!.close(() => resolve()); server!.closeAllConnections(); });
    await rm(directory, { recursive: true, force: true });
  }
});

const binary = process.env.KUBERNETES_TEST_ETCD_BINARY;
test("etcd storage and snapshots work with mutual TLS", { skip: !opensslAvailable || !binary, timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-mtls-"));
  let child: ChildProcess | undefined;
  let store: EtcdV3ObjectStore | undefined;
  try {
    const ca = await issue(directory, "ca", true);
    const serving = await issue(directory, "server", false);
    const client = await issue(directory, "client", false);
    const endpoint = `https://127.0.0.1:${await freePort()}`;
    const peer = `http://127.0.0.1:${await freePort()}`;
    child = spawn(binary!, ["--name", "member", "--data-dir", join(directory, "data"),
      "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint, "--listen-peer-urls", peer,
      "--initial-advertise-peer-urls", peer, "--initial-cluster", `member=${peer}`,
      "--cert-file", serving.cert, "--key-file", serving.key, "--trusted-ca-file", ca.cert, "--client-cert-auth",
      "--log-level", "error"], { stdio: "ignore" });
    child.on("error", () => undefined);
    store = new EtcdV3ObjectStore({ endpoints: [endpoint], prefix: "/mtls-test", requestTimeoutMs: 5000,
      tls: { caFile: ca.cert, certificateFile: client.cert, keyFile: client.key } });
    await until(async () => {
      try { await store!.currentRevision(); return true; } catch { return false; }
    });
    const resource = new ResourceRegistry().getByPlural("configmaps")!;
    await store.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "saved", namespace: "default" } });
    assert.equal((await store.get(resource, "default", "saved"))?.metadata.name, "saved");
    const path = join(directory, "snapshot.db");
    const snapshot = await saveEtcdSnapshot({ endpoint, path, ca: await readFile(ca.cert),
      certificate: await readFile(client.cert), privateKey: await readFile(client.key) });
    assert.equal((await verifyEtcdSnapshot(path)).sha256, snapshot.sha256);
    await assert.rejects(saveEtcdSnapshot({ endpoint, path: join(directory, "unauthorized.db"),
      ca: await readFile(ca.cert), timeoutMs: 1000 }));
  } finally {
    await store?.close();
    if (child?.pid && child.exitCode === null && child.signalCode === null) {
      await new Promise<void>((resolve) => { child!.once("exit", () => resolve()); child!.kill("SIGTERM"); });
    }
    await rm(directory, { recursive: true, force: true });
  }
});
