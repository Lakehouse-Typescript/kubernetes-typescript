import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { X509Certificate } from "node:crypto";
import { copyFile, mkdtemp, readFile, rm } from "node:fs/promises";
import { Agent, createServer as createSecureServer, request, type Server as SecureServer } from "node:https";
import { tmpdir } from "node:os";
import { createServer as createTcpServer } from "node:net";
import { join } from "node:path";
import type { TLSSocket } from "node:tls";
import test from "node:test";
import { promisify } from "node:util";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { TlsFileReloader } from "../../src/server/tls-file-reloader.js";
import { RequestAuthenticator } from "../../src/auth/authentication.js";
import type { ApiServiceProxy } from "../../src/server/api-service-proxy.js";
import { NodeStatsServer } from "../../src/node/node-stats-server.js";

const execute = promisify(execFile);
const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

async function selfSigned(directory: string, name: string, server = false): Promise<{ cert: string; key: string }> {
  const cert = join(directory, name + ".crt");
  const key = join(directory, name + ".key");
  await execute("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=" + name,
    "-addext", server ? "subjectAltName=DNS:localhost,IP:127.0.0.1" : "basicConstraints=critical,CA:TRUE"]);
  return { cert, key };
}

async function clientCertificate(directory: string, name: string, subject: string, ca: { cert: string; key: string }):
Promise<{ cert: string; key: string }> {
  const cert = join(directory, name + ".crt"), key = join(directory, name + ".key"), csr = join(directory, name + ".csr");
  await execute("openssl", ["req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", key, "-out", csr, "-subj", subject]);
  await execute("openssl", ["x509", "-req", "-in", csr, "-CA", ca.cert, "-CAkey", ca.key,
    "-set_serial", "1", "-days", "1", "-out", cert]);
  return { cert, key };
}

interface Credential { cert: Buffer; key: Buffer }

async function freePort(): Promise<number> {
  const server = createTcpServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function fetchStatus(port: number, authorities: Buffer[], credential?: Credential, header = false, connection?: Agent):
Promise<{ status: number; fingerprint: string; reused: boolean }> {
  return new Promise((resolve, reject) => {
    const outgoing = request({
      host: "127.0.0.1", port, path: "/api/v1/namespaces", ca: authorities,
      ...(credential ?? {}), agent: connection ?? false,
      ...(header ? { headers: {
        "x-remote-user": "test-user",
        "x-remote-group": "system:masters",
        "x-remote-extra-scope%2Fname": "team-a",
        "x-remote-extra-invalid%2": "raw-key",
      } } : {}),
    }, (response) => {
      const fingerprint = (response.socket as TLSSocket).getPeerCertificate().fingerprint256;
      response.resume();
      response.once("end", () => resolve({ status: response.statusCode ?? 0, fingerprint, reused: outgoing.reusedSocket }));
    });
    outgoing.once("error", reject);
    outgoing.end();
  });
}

test("API TLS rotation updates serving certificates and both client trust bundles", {
  skip: !opensslAvailable, timeout: 30_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "api-tls-rotation-"));
  let server: KubeApiServer | undefined;
  let connection: Agent | undefined;
  let backend: SecureServer | undefined;
  let nodeStats: NodeStatsServer | undefined;
  try {
    const [servingA, servingB, clientCaA, clientCaB, headerCaA, headerCaB] = await Promise.all([
      selfSigned(directory, "serving-a", true), selfSigned(directory, "serving-b", true),
      selfSigned(directory, "client-ca-a"), selfSigned(directory, "client-ca-b"),
      selfSigned(directory, "header-ca-a"), selfSigned(directory, "header-ca-b"),
    ]);
    const [clientA, clientB, headerA, headerB] = await Promise.all([
      clientCertificate(directory, "client-a", "/CN=client/O=system:masters", clientCaA),
      clientCertificate(directory, "client-b", "/CN=client/O=system:masters", clientCaB),
      clientCertificate(directory, "header-a", "/CN=front-proxy", headerCaA),
      clientCertificate(directory, "header-b", "/CN=front-proxy", headerCaB),
    ]);
    const credential = async (files: { cert: string; key: string }): Promise<Credential> =>
      ({ cert: await readFile(files.cert), key: await readFile(files.key) });
    const [oldClient, newClient, oldHeader, newHeader] = await Promise.all([
      credential(clientA), credential(clientB), credential(headerA), credential(headerB),
    ]);
    const authorities = await Promise.all([readFile(servingA.cert), readFile(servingB.cert)]);
    const expected = new X509Certificate(authorities[1]!).fingerprint256;
    const certPath = join(directory, "active.crt"), keyPath = join(directory, "active.key");
    const clientPath = join(directory, "client-ca.crt"), headerPath = join(directory, "header-ca.crt");
    const proxyCertPath = join(directory, "proxy.crt"), proxyKeyPath = join(directory, "proxy.key");
    await Promise.all([
      copyFile(servingA.cert, certPath), copyFile(servingA.key, keyPath),
      copyFile(clientCaA.cert, clientPath), copyFile(headerCaA.cert, headerPath),
      copyFile(headerA.cert, proxyCertPath), copyFile(headerA.key, proxyKeyPath),
    ]);
    backend = createSecureServer({
      cert: authorities[0], key: await readFile(servingA.key),
      ca: await Promise.all([readFile(headerCaA.cert), readFile(headerCaB.cert)]),
      requestCert: true, rejectUnauthorized: true,
    }, (incoming, response) => {
      response.end(JSON.stringify({ fingerprint: (incoming.socket as TLSSocket).getPeerCertificate().fingerprint256,
        user: incoming.headers["x-remote-user"] }));
    });
    await new Promise<void>((resolve) => backend!.listen(0, "127.0.0.1", resolve));
    const backendAddress = backend.address();
    assert.ok(backendAddress !== null && typeof backendAddress !== "string");
    const target = { hostname: "127.0.0.1", port: backendAddress.port, servername: "localhost", host: "backend",
      ca: authorities[0], rejectUnauthorized: true };
    server = new KubeApiServer({
      host: "127.0.0.1", port: 0, tlsCertificateFile: certPath, tlsKeyFile: keyPath,
      clientCaFile: clientPath, requestHeaderClientCaFile: headerPath,
      requestHeaderAllowedNames: ["front-proxy"], tlsReloadIntervalMs: 100,
      aggregationProxyClientCertFile: proxyCertPath, aggregationProxyClientKeyFile: proxyKeyPath,
    });
    await server.listen();
    const statsPort = await freePort();
    nodeStats = new NodeStatsServer({
      host: "127.0.0.1", port: statsPort, tlsCertificateFile: certPath, tlsKeyFile: keyPath, tlsReloadIntervalMs: 100,
    }, () => ({}), () => []);
    await nodeStats.listen();
    assert.equal((await fetchStatus(statsPort, authorities)).fingerprint, new X509Certificate(authorities[0]!).fingerprint256);
    const native = server as unknown as { server: { address(): { port: number } | string | null } };
    const address = native.server.address();
    assert.ok(address !== null && typeof address !== "string");
    const port = address.port;
    const proxy = (server as unknown as { apiServiceProxy: ApiServiceProxy }).apiServiceProxy;
    const proxyResponse = async () => JSON.parse((await proxy.requestBody(target, "/")).body.toString()) as { fingerprint: string; user: string };
    assert.equal((await proxyResponse()).fingerprint, new X509Certificate(oldHeader.cert).fingerprint256);
    connection = new Agent({ ...oldClient, ca: authorities, keepAlive: true, maxSockets: 1 });
    assert.equal((await fetchStatus(port, authorities, oldClient, false, connection)).status, 200);
    assert.equal((await fetchStatus(port, authorities, oldHeader, true)).status, 200);
    await Promise.all([
      copyFile(servingB.cert, certPath), copyFile(servingB.key, keyPath),
      copyFile(clientCaB.cert, clientPath), copyFile(headerCaB.cert, headerPath),
      copyFile(headerB.cert, proxyCertPath), copyFile(headerB.key, proxyKeyPath),
    ]);
    let rotated = false;
    for (let attempt = 0; attempt < 50; attempt += 1) {
      if ((await fetchStatus(port, authorities)).fingerprint === expected) { rotated = true; break; }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.ok(rotated, "the serving certificate should reload");
    let nodeRotated = false;
    for (let attempt = 0; attempt < 50; attempt += 1) {
      if ((await fetchStatus(statsPort, authorities)).fingerprint === expected) { nodeRotated = true; break; }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.ok(nodeRotated, "the node serving certificate should reload");
    let proxyRotated = false;
    for (let attempt = 0; attempt < 50; attempt += 1) {
      const result = await proxyResponse();
      if (result.fingerprint === new X509Certificate(newHeader.cert).fingerprint256) {
        assert.equal(result.user, "system:kube-aggregator");
        proxyRotated = true;
        break;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.ok(proxyRotated, "the aggregation client certificate should reload");
    assert.equal((await fetchStatus(port, authorities, newClient)).status, 200);
    assert.equal((await fetchStatus(port, authorities, newHeader, true)).status, 200);
    assert.equal((await fetchStatus(port, authorities, oldClient)).status, 401);
    assert.equal((await fetchStatus(port, authorities, oldHeader, true)).status, 401);
    const reused = await fetchStatus(port, authorities, oldClient, false, connection);
    assert.equal(reused.reused, true);
    assert.notEqual(reused.status, 200);

    const reloader = new TlsFileReloader({ certificate: certPath, key: keyPath, clientCa: clientPath, requestHeaderCa: headerPath });
    const before = reloader.current.fingerprint;
    assert.equal(reloader.reload(() => assert.fail("unchanged TLS must not be published")), false);
    for (const interval of [0, -1, 1.5, 2_147_483_648]) {
      assert.throws(() => new TlsFileReloader({ certificate: certPath, key: keyPath }, interval), /positive timer interval/);
    }
    const authentication = new RequestAuthenticator({ clientCaFile: clientPath, requestHeader: { clientCaFile: headerPath } });
    assert.throws(() => authentication.validateCertificateAuthorities(reloader.current.clientCa, reloader.current.clientCa), /overlap/);
    await copyFile(servingA.key, keyPath);
    assert.throws(() => reloader.reload(() => assert.fail("invalid TLS must not be published")));
    assert.equal(reloader.current.fingerprint, before);
    await copyFile(servingB.key, keyPath);

    const timerCertificatePath = join(directory, "timer.crt"), timerKeyPath = join(directory, "timer.key");
    await Promise.all([copyFile(servingB.cert, timerCertificatePath), copyFile(servingB.key, timerKeyPath)]);
    const timerReloader = new TlsFileReloader({ certificate: timerCertificatePath, key: timerKeyPath }, 10);
    await copyFile(servingA.key, timerKeyPath);
    const originalConsoleError = console.error;
    const reloadErrors: unknown[][] = [];
    let appliedFingerprint = "";
    console.error = (...args: unknown[]) => { reloadErrors.push(args); };
    try {
      timerReloader.start((configuration) => { appliedFingerprint = configuration.fingerprint; });
      assert.throws(() => timerReloader.start(() => {}), /already running/);
      await new Promise((resolve) => setTimeout(resolve, 40));
      assert.equal(reloadErrors.length, 1, "identical reload errors should be logged once");
      timerReloader.stop();
      await Promise.all([copyFile(servingA.cert, timerCertificatePath), copyFile(servingA.key, timerKeyPath)]);
      timerReloader.start((configuration) => { appliedFingerprint = configuration.fingerprint; });
      for (let attempt = 0; appliedFingerprint === "" && attempt < 20; attempt += 1) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      assert.notEqual(appliedFingerprint, "");
      assert.equal(timerReloader.current.fingerprint, appliedFingerprint);
      timerReloader.stop();
      timerReloader.stop();
    } finally {
      timerReloader.stop();
      console.error = originalConsoleError;
    }
  } finally {
    connection?.destroy();
    nodeStats?.close();
    await server?.close();
    if (backend !== undefined) await new Promise<void>((resolve) => backend!.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
