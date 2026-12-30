import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer, type Server, type Socket } from "node:net";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { fileURLToPath } from "node:url";
import { OidcEgressSelector } from "../../../src/auth/egress-selector.js";

async function listen(server: Server): Promise<number> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  return address.port;
}

async function exchange(stream: NodeJS.ReadWriteStream & { destroy(): void }): Promise<void> {
  const reply = once(stream, "data");
  stream.write("hello");
  const [data] = await reply;
  assert.equal((data as Buffer).toString(), "hello");
  const closed = once(stream, "close");
  stream.destroy();
  await closed;
}

test("OIDC egress selects direct and HTTP CONNECT transports for local endpoints", { timeout: 15_000 }, async () => {
  const dir = await mkdtemp(join(tmpdir(), "oidc-egress-"));
  const config = join(dir, "egress.json");
  const sockets = new Set<Socket>();
  const echo = createServer((socket) => { sockets.add(socket); socket.once("close", () => sockets.delete(socket)); socket.pipe(socket); });
  const requests: string[] = [];
  const proxy = createServer((socket) => {
    sockets.add(socket); socket.once("close", () => sockets.delete(socket));
    let header = "";
    const readHeader = (chunk: Buffer) => {
      header += chunk.toString("latin1");
      if (!header.includes("\r\n\r\n")) return;
      requests.push(header);
      socket.removeListener("data", readHeader);
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      socket.pipe(socket);
    };
    socket.on("data", readHeader);
  });
  let selector: OidcEgressSelector | undefined;
  try {
    const directPort = await listen(echo), proxyPort = await listen(proxy);
    const configuration = { apiVersion: "apiserver.k8s.io/v1beta1", kind: "EgressSelectorConfiguration", egressSelections: [
      { name: "controlplane", connection: { proxyProtocol: "Direct" } },
      { name: "cluster", connection: { proxyProtocol: "HTTPConnect", transport: { tcp: { url: `http://127.0.0.1:${proxyPort}` } } } },
    ] };
    await writeFile(config, JSON.stringify(configuration));
    selector = new OidcEgressSelector(config);
    assert.equal(selector.has("controlplane"), true);
    await exchange(await selector.dial("controlplane", "127.0.0.1", directPort));
    const stream = await selector.dial("cluster", "127.0.0.1", directPort);
    stream.resume();
    await exchange(stream);
    assert.match(requests[0] ?? "", new RegExp(`^CONNECT 127\\.0\\.0\\.1:${directPort} HTTP/1\\.1`));
    await assert.rejects(selector.dial("etcd", "127.0.0.1", directPort), /not configured/);
    selector.close();
    await assert.rejects(selector.dial("controlplane", "127.0.0.1", directPort), /closed/);
    await writeFile(config, JSON.stringify({ ...configuration, egressSelections: [configuration.egressSelections[0], configuration.egressSelections[0]] }));
    assert.throws(() => new OidcEgressSelector(config), /duplicate/);
  } finally {
    selector?.close();
    for (const socket of sockets) socket.destroy();
    await Promise.all([echo, proxy].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
    await rm(dir, { recursive: true, force: true });
  }
});

test("OIDC egress carries data through a local Konnectivity stream", { skip: process.platform === "win32", timeout: 15_000 }, async () => {
  const dir = await mkdtemp(join(tmpdir(), "oidc-grpc-"));
  const socketPath = join(dir, "proxy.sock"), config = join(dir, "egress.json");
  const proto = fileURLToPath(new URL("../../../upstream/v1.37/konnectivity-client/proto/client/client.proto", import.meta.url));
  const definition = grpc.loadPackageDefinition(protoLoader.loadSync(proto, { keepCase: true, longs: String, enums: String }));
  const service = (definition as unknown as { ProxyService: { service: grpc.ServiceDefinition } }).ProxyService.service;
  const server = new grpc.Server();
  const addresses: string[] = [];
  server.addService(service, { proxy(call: grpc.ServerDuplexStream<Record<string, unknown>, Record<string, unknown>>) {
    call.on("data", (packet: Record<string, unknown>) => {
      if (packet.type === "DIAL_REQ") {
        const request = packet.dialRequest as { address: string; random: string };
        addresses.push(request.address);
        call.write({ type: "DIAL_RSP", dialResponse: { random: request.random, connectID: "1" } });
      } else if (packet.type === "DATA") call.write(packet);
      else if (packet.type === "CLOSE_REQ") {
        call.write({ type: "CLOSE_RSP", closeResponse: { connectID: "1" } });
        call.end();
      }
    });
  } });
  let selector: OidcEgressSelector | undefined;
  try {
    await new Promise<void>((resolve, reject) => server.bindAsync("unix://" + socketPath, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    await writeFile(config, JSON.stringify({ apiVersion: "apiserver.k8s.io/v1beta1", kind: "EgressSelectorConfiguration",
      egressSelections: [{ name: "cluster", connection: { proxyProtocol: "GRPC", transport: { uds: { udsName: socketPath } } } }] }));
    selector = new OidcEgressSelector(config);
    const stream = await selector.dial("cluster", "::1", 443);
    await exchange(stream);
    assert.deepEqual(addresses, ["[::1]:443"]);
  } finally {
    selector?.close();
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    await rm(dir, { recursive: true, force: true });
  }
});
