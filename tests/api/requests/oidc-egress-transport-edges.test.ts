import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer, type Socket } from "node:net";
import { PassThrough } from "node:stream";
import { createServer as createTlsServer, type TLSSocket } from "node:tls";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { fileURLToPath } from "node:url";
import { OidcEgressHttpsAgent, OidcEgressSelector } from "../../../src/auth/egress-selector.js";

test("OIDC egress connects through a Unix socket and accepts empty HTTP TLS options", { timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "oidc-egress-uds-"));
  const socketPath = join(directory, "proxy.sock");
  const configPath = join(directory, "egress.json");
  const sockets = new Set<Socket>();
  const proxy = createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    let header = "";
    const onData = (chunk: Buffer) => {
      header += chunk.toString("latin1");
      if (!header.includes("\r\n\r\n")) return;
      socket.removeListener("data", onData);
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      socket.on("data", (data) => socket.write(data));
    };
    socket.on("data", onData);
  });
  proxy.listen(socketPath);
  let selector: OidcEgressSelector | undefined;
  try {
    await once(proxy, "listening");
    await writeFile(configPath, JSON.stringify({ apiVersion: "apiserver.k8s.io/v1beta1", kind: "EgressSelectorConfiguration",
      egressSelections: [
        { name: "cluster", connection: { proxyProtocol: "HTTPConnect", transport: { uds: { udsName: socketPath } } } },
        { name: "etcd", connection: { proxyProtocol: "HTTPConnect", transport: { tcp: {
          url: "http://127.0.0.1:80", tlsConfig: { caBundle: null, clientCert: "", clientKey: null, tlsServerName: "" },
        } } } },
      ] }));
    selector = new OidcEgressSelector(configPath);
    assert.equal(selector.has("cluster"), true);
    assert.equal(selector.has("etcd"), true);
    const stream = await selector.dial("cluster", "service.example", 443);
    const reply = once(stream, "data");
    stream.resume();
    stream.write("hello");
    const [data] = await reply;
    assert.equal((data as Buffer).toString(), "hello");
    const closed = once(stream, "close");
    stream.destroy();
    await closed;

    await writeFile(configPath, JSON.stringify({ apiVersion: "apiserver.k8s.io/v1beta1", kind: "EgressSelectorConfiguration",
      egressSelections: [{ name: "cluster", connection: { proxyProtocol: "HTTPConnect", transport: { tcp: {
        url: "https://127.0.0.1:443", tlsConfig: { caBundle: join(directory, "missing-ca.pem"), clientCert: "cert", clientKey: "key" },
      } } } }] }));
    assert.throws(() => new OidcEgressSelector(configPath), /tlsConfig\.caBundle could not read/);
  } finally {
    selector?.close();
    for (const socket of sockets) socket.destroy();
    await new Promise<void>((resolve) => proxy.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("OIDC egress rejects malformed configuration shapes and unsupported transport combinations", async () => {
  const directory = await mkdtemp(join(tmpdir(), "oidc-egress-config-"));
  const configPath = join(directory, "egress.yaml");
  const invalidPemPath = join(directory, "invalid.pem");
  const missingPemPath = join(directory, "missing.pem");
  const configuration = (selection: unknown): unknown => ({
    apiVersion: "apiserver.k8s.io/v1beta1",
    kind: "EgressSelectorConfiguration",
    egressSelections: [selection],
  });
  const direct = (name: unknown = "cluster", connection: unknown = { proxyProtocol: "Direct" }): unknown => ({ name, connection });
  const http = (tcp: unknown, transport: unknown = { tcp }): unknown => ({
    name: "cluster",
    connection: { proxyProtocol: "HTTPConnect", transport },
  });
  const invalidConfigurations: Array<{ label: string; contents: string | Buffer; expected: RegExp }> = [
    { label: "oversized file", contents: Buffer.alloc(4 * 1024 * 1024 + 1), expected: /4 MiB configuration limit/ },
    { label: "malformed YAML", contents: "apiVersion: [", expected: /is not valid YAML/ },
    { label: "non-object root", contents: "null", expected: /must be an object/ },
    { label: "unknown root field", contents: JSON.stringify({ ...configuration(undefined) as object, typo: true }), expected: /contains unknown field typo/ },
    { label: "unsupported API version", contents: JSON.stringify({ ...(configuration(direct()) as object), apiVersion: "v1" }), expected: /apiVersion must be/ },
    { label: "wrong kind", contents: JSON.stringify({ ...(configuration(direct()) as object), kind: "Other" }), expected: /kind must be/ },
    { label: "non-array selections", contents: JSON.stringify({ ...(configuration(direct()) as object), egressSelections: null }), expected: /egressSelections must be an array/ },
    { label: "non-object selection", contents: JSON.stringify(configuration(null)), expected: /egressSelections\[0\] must be an object/ },
    { label: "unknown selection field", contents: JSON.stringify(configuration({ ...direct() as object, typo: true })), expected: /contains unknown field typo/ },
    { label: "empty selection name", contents: JSON.stringify(configuration(direct("  "))), expected: /name must be a non-empty string/ },
    { label: "unsupported selection name", contents: JSON.stringify(configuration(direct("worker"))), expected: /name must be controlplane/ },
    { label: "missing connection", contents: JSON.stringify(configuration({ name: "cluster" })), expected: /connection must be an object/ },
    { label: "unknown connection field", contents: JSON.stringify(configuration(direct("cluster", { proxyProtocol: "Direct", typo: true }))), expected: /contains unknown field typo/ },
    { label: "missing protocol", contents: JSON.stringify(configuration(direct("cluster", {}))), expected: /proxyProtocol must be a non-empty string/ },
    { label: "unsupported protocol", contents: JSON.stringify(configuration(direct("cluster", { proxyProtocol: "SOCKS" }))), expected: /proxyProtocol must be Direct/ },
    { label: "missing transport", contents: JSON.stringify(configuration({ name: "cluster", connection: { proxyProtocol: "HTTPConnect" } })), expected: /transport must be an object/ },
    { label: "unknown transport field", contents: JSON.stringify(configuration(http(undefined, { typo: true }))), expected: /contains unknown field typo/ },
    { label: "HTTP CONNECT without a transport", contents: JSON.stringify(configuration(http(undefined, {}))), expected: /must configure tcp or uds/ },
    { label: "gRPC without a Unix socket", contents: JSON.stringify(configuration({ name: "cluster", connection: { proxyProtocol: "GRPC", transport: { tcp: {} } } })), expected: /uds is required for GRPC/ },
    { label: "non-object TCP transport", contents: JSON.stringify(configuration(http(false))), expected: /transport\.tcp must be an object/ },
    { label: "missing proxy URL", contents: JSON.stringify(configuration(http({}))), expected: /tcp\.url must be a non-empty string/ },
    { label: "unparseable proxy URL", contents: JSON.stringify(configuration(http({ url: "://invalid" }))), expected: /tcp\.url must be a valid proxy URL/ },
    { label: "unsupported proxy URL scheme", contents: JSON.stringify(configuration(http({ url: "ftp://proxy.example" }))), expected: /must be an http or https URL/ },
    { label: "proxy URL credentials", contents: JSON.stringify(configuration(http({ url: "http://user:password@proxy.example" }))), expected: /must be an http or https URL/ },
    { label: "proxy URL path", contents: JSON.stringify(configuration(http({ url: "http://proxy.example/path" }))), expected: /must be an http or https URL/ },
    { label: "proxy URL query", contents: JSON.stringify(configuration(http({ url: "http://proxy.example/?key=value" }))), expected: /must be an http or https URL/ },
    { label: "proxy URL fragment", contents: JSON.stringify(configuration(http({ url: "http://proxy.example/#section" }))), expected: /must be an http or https URL/ },
    { label: "HTTPS without TLS config", contents: JSON.stringify(configuration(http({ url: "https://proxy.example" }))), expected: /tlsConfig must include clientCert and clientKey/ },
    { label: "non-object TLS config", contents: JSON.stringify(configuration(http({ url: "http://proxy.example", tlsConfig: false }))), expected: /tlsConfig must be an object/ },
    { label: "unknown TLS field", contents: JSON.stringify(configuration(http({ url: "http://proxy.example", tlsConfig: { typo: true } }))), expected: /contains unknown field typo/ },
    { label: "non-string CA path", contents: JSON.stringify(configuration(http({ url: "http://proxy.example", tlsConfig: { caBundle: 7 } }))), expected: /caBundle must be a string/ },
    { label: "client certificate without key", contents: JSON.stringify(configuration(http({ url: "https://proxy.example", tlsConfig: { clientCert: "cert.pem" } }))), expected: /must configure both clientCert and clientKey/ },
    { label: "HTTPS with empty TLS config", contents: JSON.stringify(configuration(http({ url: "https://proxy.example", tlsConfig: {} }))), expected: /tlsConfig must include clientCert and clientKey/ },
    { label: "HTTP with TLS options", contents: JSON.stringify(configuration(http({ url: "http://proxy.example", tlsConfig: { tlsServerName: "proxy.example" } }))), expected: /tlsConfig must be empty for an http proxy URL/ },
    { label: "missing TLS file", contents: JSON.stringify(configuration(http({ url: "https://proxy.example", tlsConfig: { clientCert: missingPemPath, clientKey: missingPemPath } }))), expected: /clientCert could not read/ },
    { label: "invalid PEM material", contents: JSON.stringify(configuration(http({ url: "https://proxy.example", tlsConfig: { clientCert: invalidPemPath, clientKey: invalidPemPath } }))), expected: /tlsConfig is invalid/ },
    { label: "empty Unix socket name", contents: JSON.stringify(configuration({ name: "cluster", connection: { proxyProtocol: "GRPC", transport: { uds: { udsName: " " } } } })), expected: /udsName must be a non-empty string/ },
  ];

  try {
    await writeFile(invalidPemPath, "not a PEM certificate");
    for (const invalid of invalidConfigurations) {
      await writeFile(configPath, invalid.contents);
      assert.throws(() => new OidcEgressSelector(configPath), invalid.expected, invalid.label);
    }
    await writeFile(configPath, JSON.stringify(configuration(direct("master"))));
    const masterSelector = new OidcEgressSelector(configPath);
    assert.equal(masterSelector.has("controlplane"), true);
    masterSelector.close();

    await writeFile(configPath, JSON.stringify({
      apiVersion: "apiserver.k8s.io/v1alpha1",
      kind: "EgressSelectorConfiguration",
      egressSelections: [direct("controlplane"), direct("master")],
    }));
    assert.throws(() => new OidcEgressSelector(configPath), /cannot configure both controlplane and master/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("OIDC HTTPS agents reject invalid destinations through their callback", () => {
  const agent = new OidcEgressHttpsAgent(new OidcEgressSelector(), "cluster");
  try {
    for (const options of [
      { hostname: "", port: 443 },
      { hostname: 17 as unknown as string, port: 443 },
      { hostname: "service.example", port: 0 },
      { hostname: "service.example", port: 65_536 },
      { hostname: "service.example", port: 443.5 },
    ]) {
      let error: Error | null | undefined;
      const result = agent.createConnection(options, (connectionError) => { error = connectionError; });
      assert.equal(result, undefined);
      assert.match(error?.message ?? "", /invalid destination/);
    }
  } finally {
    agent.destroy();
  }
});

test("OIDC HTTPS agents handle callback options and selector failures", async () => {
  const failures: unknown[] = [new Error("selector failed"), "non-error selector failure"];
  const calls: Array<[string, string, number]> = [];
  let nextFailure: unknown = failures[0];
  const selector = {
    async dial(name: string, hostname: string, port: number): Promise<never> {
      calls.push([name, hostname, port]);
      throw nextFailure;
    },
  } as unknown as OidcEgressSelector;
  const agent = new OidcEgressHttpsAgent(selector, "cluster");
  try {
    assert.equal(agent.createConnection({ hostname: "ignored.example" }), undefined);
    for (nextFailure of failures) {
      const callbackError = await new Promise<Error>((resolve) => {
        const returned = agent.createConnection({ host: "service.example" }, (error) => resolve(error ?? new Error("expected selector error")));
        assert.equal(returned, undefined);
      });
      assert.equal(callbackError.message, nextFailure instanceof Error ? "selector failed" : "OIDC egress connection failed");
    }
    assert.deepEqual(calls, [
      ["cluster", "service.example", 443],
      ["cluster", "service.example", 443],
    ]);
  } finally {
    agent.destroy();
  }

  const tunnel = new PassThrough();
  const tunnelSelector = { dial: async () => tunnel } as unknown as OidcEgressSelector;
  const tlsAgent = new OidcEgressHttpsAgent(tunnelSelector, "cluster");
  try {
    const callbackError = await new Promise<Error>((resolve) => {
      tlsAgent.createConnection({ hostname: "service.example", ca: 42 as unknown as string }, (error) => resolve(error ?? new Error("expected TLS setup error")));
    });
    assert.notEqual(callbackError.message, "expected TLS setup error");
    assert.equal(tunnel.destroyed, true);
  } finally {
    tlsAgent.destroy();
  }
});

test("OIDC HTTP CONNECT validates proxy responses and accepts fragmented headers", { timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "oidc-egress-http-"));
  const configPath = join(directory, "egress.json");
  let responseMode = "split";
  const sockets = new Set<Socket>();
  const proxy = createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    if (responseMode === "reset") {
      setImmediate(() => socket.destroy());
      return;
    }
    let request = "";
    const onRequest = (chunk: Buffer) => {
      request += chunk.toString("latin1");
      if (!request.includes("\r\n\r\n")) return;
      socket.removeListener("data", onRequest);
      if (responseMode === "close") {
        socket.end();
      } else if (responseMode === "large") {
        socket.write("HTTP/1.1 200 Connection Established\r\nX-Test: " + "x".repeat(16 * 1024) + "\r\n\r\n");
      } else if (responseMode === "trailing") {
        socket.write("HTTP/1.1 200 Connection Established\r\n\r\nunexpected");
      } else if (responseMode === "status") {
        socket.write("HTTP/1.1 403 Forbidden\r\n\r\n");
      } else if (responseMode === "empty") {
        socket.write("\r\n\r\n");
      } else {
        socket.write("HTTP/1.1 200 Connection Established\r\n");
        setTimeout(() => socket.write("\r\n"), 1);
        socket.on("data", (data) => socket.write(data));
      }
    };
    socket.on("data", onRequest);
  });
  let selector: OidcEgressSelector | undefined;
  try {
    await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
    const address = proxy.address();
    assert.ok(address !== null && typeof address !== "string");
    await writeFile(configPath, JSON.stringify({
      apiVersion: "apiserver.k8s.io/v1beta1",
      kind: "EgressSelectorConfiguration",
      egressSelections: [{ name: "cluster", connection: { proxyProtocol: "HTTPConnect", transport: { tcp: { url: `http://127.0.0.1:${address.port}` } } } }],
    }));
    selector = new OidcEgressSelector(configPath);

    responseMode = "split";
    const tunnel = await selector.dial("cluster", "[::1]", 443);
    const echoed = once(tunnel, "data");
    tunnel.resume();
    tunnel.write("fragmented");
    const [echo] = await echoed;
    assert.equal((echo as Buffer).toString(), "fragmented");
    const tunnelClosed = once(tunnel, "close");
    tunnel.destroy();
    await tunnelClosed;

    for (const [mode, expected] of [
      ["status", /rejected CONNECT/],
      ["empty", /rejected CONNECT.*: $/],
      ["trailing", /unexpected bytes/],
      ["large", /headers exceed 16 KiB/],
      ["close", /closed before completing HTTP CONNECT/],
    ] as const) {
      responseMode = mode;
      await assert.rejects(selector.dial("cluster", "service.example", 443), expected, mode);
    }
    responseMode = "reset";
    await assert.rejects(selector.dial("cluster", "service.example", 443));
  } finally {
    selector?.close();
    for (const socket of sockets) socket.destroy();
    await new Promise<void>((resolve) => proxy.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("OIDC egress verifies TLS proxy and destination certificates", { skip: spawnSync("openssl", ["version"], { stdio: "ignore" }).status !== 0,
  timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "oidc-egress-tls-"));
  const certificatePath = join(directory, "proxy.crt"), keyPath = join(directory, "proxy.key"), configPath = join(directory, "egress.json");
  execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", keyPath, "-out", certificatePath, "-days", "1", "-subj", "/CN=localhost",
    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"]);
  const certificate = await readFile(certificatePath, "utf8");
  const key = await readFile(keyPath);
  const proxySockets = new Set<TLSSocket>();
  const targetSockets = new Set<TLSSocket>();
  const proxy = createTlsServer({ cert: certificate, key }, (socket) => {
    proxySockets.add(socket);
    socket.once("close", () => proxySockets.delete(socket));
    let header = "";
    const onData = (chunk: Buffer) => {
      header += chunk.toString("latin1");
      if (!header.includes("\r\n\r\n")) return;
      socket.removeListener("data", onData);
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      socket.on("data", (data) => socket.write(data));
    };
    socket.on("data", onData);
  });
  const target = createTlsServer({ cert: certificate, key }, (socket) => {
    targetSockets.add(socket);
    socket.once("close", () => targetSockets.delete(socket));
    socket.on("data", (data) => socket.write(data));
  });
  let selector: OidcEgressSelector | undefined;
  let agent: OidcEgressHttpsAgent | undefined;
  let destination: TLSSocket | undefined;
  let ipDestination: TLSSocket | undefined;
  try {
    await Promise.all([proxy, target].map((server) => new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve))));
    const proxyAddress = proxy.address(), targetAddress = target.address();
    assert.ok(proxyAddress !== null && typeof proxyAddress !== "string");
    assert.ok(targetAddress !== null && typeof targetAddress !== "string");
    await writeFile(configPath, JSON.stringify({ apiVersion: "apiserver.k8s.io/v1beta1", kind: "EgressSelectorConfiguration",
      egressSelections: [
        { name: "cluster", connection: { proxyProtocol: "HTTPConnect", transport: { tcp: {
          url: `https://127.0.0.1:${proxyAddress.port}`,
          tlsConfig: { caBundle: certificatePath, clientCert: certificatePath, clientKey: keyPath, tlsServerName: "localhost" },
        } } } },
        { name: "etcd", connection: { proxyProtocol: "HTTPConnect", transport: { tcp: {
          url: `https://127.0.0.1:${proxyAddress.port}`,
          tlsConfig: { caBundle: certificatePath, clientCert: certificatePath, clientKey: keyPath },
        } } } },
        { name: "controlplane", connection: { proxyProtocol: "Direct" } },
      ] }));
    selector = new OidcEgressSelector(configPath);
    const tunnel = await selector.dial("cluster", "service.example", 443);
    const tunnelReply = once(tunnel, "data");
    tunnel.resume();
    tunnel.write("through-proxy");
    const [tunnelData] = await tunnelReply;
    assert.equal((tunnelData as Buffer).toString(), "through-proxy");
    const tunnelClosed = once(tunnel, "close");
    tunnel.destroy();
    await tunnelClosed;

    const defaultIdentityTunnel = await selector.dial("etcd", "service.example", 443);
    const defaultIdentityReply = once(defaultIdentityTunnel, "data");
    defaultIdentityTunnel.resume();
    defaultIdentityTunnel.write("default-identity");
    const [defaultIdentityData] = await defaultIdentityReply;
    assert.equal((defaultIdentityData as Buffer).toString(), "default-identity");
    const defaultIdentityClosed = once(defaultIdentityTunnel, "close");
    defaultIdentityTunnel.destroy();
    await defaultIdentityClosed;

    agent = new OidcEgressHttpsAgent(selector, "controlplane");
    destination = await new Promise<TLSSocket>((resolve, reject) => {
      const returned = agent!.createConnection({ hostname: "127.0.0.1", port: targetAddress.port, servername: "localhost", ca: certificate },
        (error, stream) => error ? reject(error) : resolve(stream as TLSSocket));
      assert.equal(returned, undefined);
    });
    if ((destination as TLSSocket & { secureConnecting?: boolean }).secureConnecting) await once(destination, "secureConnect");
    const destinationReply = once(destination, "data");
    destination.write("to-destination");
    const [destinationData] = await destinationReply;
    assert.equal((destinationData as Buffer).toString(), "to-destination");

    ipDestination = await new Promise<TLSSocket>((resolve, reject) => {
      agent!.createConnection({ host: "127.0.0.1", port: targetAddress.port, servername: "127.0.0.1", rejectUnauthorized: false },
        (error, stream) => error ? reject(error) : resolve(stream as TLSSocket));
    });
    if ((ipDestination as TLSSocket & { secureConnecting?: boolean }).secureConnecting) await once(ipDestination, "secureConnect");
    const ipReply = once(ipDestination, "data");
    ipDestination.write("ip-identity");
    const [ipData] = await ipReply;
    assert.equal((ipData as Buffer).toString(), "ip-identity");
    ipDestination.destroy();
  } finally {
    destination?.destroy();
    ipDestination?.destroy();
    agent?.destroy();
    selector?.close();
    for (const socket of proxySockets) socket.destroy();
    for (const socket of targetSockets) socket.destroy();
    await Promise.all([proxy, target].map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
    await rm(directory, { recursive: true, force: true });
  }
});

test("Konnectivity sockets close cleanly when the caller ends the stream", { skip: process.platform === "win32", timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "oidc-grpc-final-"));
  const socketPath = join(directory, "proxy.sock");
  const configPath = join(directory, "egress.json");
  const proto = fileURLToPath(new URL("../../../upstream/v1.37/konnectivity-client/proto/client/client.proto", import.meta.url));
  const definition = grpc.loadPackageDefinition(protoLoader.loadSync(proto, { keepCase: true, longs: String, enums: String }));
  const service = (definition as unknown as { ProxyService: { service: grpc.ServiceDefinition } }).ProxyService.service;
  const server = new grpc.Server();
  server.addService(service, { proxy(call: grpc.ServerDuplexStream<Record<string, unknown>, Record<string, unknown>>) {
    call.on("data", (packet: Record<string, unknown>) => {
      if (packet.type === "DIAL_REQ") {
        const request = packet.dialRequest as { random: string };
        call.write({ type: "DIAL_RSP", dialResponse: { random: request.random, connectID: "1" } });
      } else if (packet.type === "CLOSE_REQ") {
        call.write({ type: "CLOSE_RSP", closeResponse: { connectID: "1" } });
        call.end();
      }
    });
  } });
  let selector: OidcEgressSelector | undefined;
  try {
    await new Promise<void>((resolve, reject) => server.bindAsync("unix://" + socketPath, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    await writeFile(configPath, JSON.stringify({ apiVersion: "apiserver.k8s.io/v1beta1", kind: "EgressSelectorConfiguration",
      egressSelections: [{ name: "cluster", connection: { proxyProtocol: "GRPC", transport: { uds: { udsName: socketPath } } } }] }));
    selector = new OidcEgressSelector(configPath);
    const stream = await selector.dial("cluster", "service.example", 443);
    const finished = once(stream, "finish");
    stream.end();
    await finished;
    const closed = once(stream, "close");
    stream.destroy();
    await closed;
  } finally {
    selector?.close();
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("Konnectivity rejects invalid dial responses and reports proxy-side failures", { skip: process.platform === "win32", timeout: 15_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "oidc-grpc-errors-"));
  const socketPath = join(directory, "proxy.sock");
  const configPath = join(directory, "egress.json");
  const proto = fileURLToPath(new URL("../../../upstream/v1.37/konnectivity-client/proto/client/client.proto", import.meta.url));
  const definition = grpc.loadPackageDefinition(protoLoader.loadSync(proto, { keepCase: true, longs: String, enums: String }));
  const service = (definition as unknown as { ProxyService: { service: grpc.ServiceDefinition } }).ProxyService.service;
  const server = new grpc.Server();
  let mode = "unknown";
  server.addService(service, { proxy(call: grpc.ServerDuplexStream<Record<string, unknown>, Record<string, unknown>>) {
    call.on("data", (packet: Record<string, unknown>) => {
      if (packet.type === "DIAL_REQ") {
        const request = packet.dialRequest as { random: string };
        if (mode === "unknown") {
          call.write({ type: "KEEPALIVE" });
          call.end();
          return;
        }
        if (mode === "missing-response") {
          call.write({ type: "DIAL_RSP" });
          call.end();
          return;
        }
        const response = mode === "wrong-random" ? { random: "other", connectID: "1" }
          : mode === "proxy-error" ? { random: request.random, error: "denied" }
            : mode === "missing-id" ? { random: request.random }
              : mode === "zero-id" ? { random: request.random, connectID: "0" }
                : { random: request.random, connectID: "1", ...(mode === "empty-error" ? { error: "" } : {}) };
        call.write({ type: "DIAL_RSP", dialResponse: response });
        if (mode === "data-error") setTimeout(() => call.write({ type: "DATA", data: { connectID: "1", error: "unavailable" } }), 10);
        if (mode === "remote-close") setTimeout(() => call.write({ type: "DIAL_CLS" }), 10);
        if (mode === "backpressure") {
          setTimeout(() => call.write({ type: "DATA", data: { connectID: "1", data: Buffer.alloc(64 * 1024, 97) } }), 10);
        }
        if (mode === "empty-data-error") {
          setTimeout(() => {
            call.write({ type: "DATA", data: { connectID: "1", error: "", data: Buffer.alloc(0) } });
            call.write({ type: "DATA", data: { connectID: "1", error: "", data: Buffer.from("data") } });
          }, 10);
        }
      } else if (packet.type === "CLOSE_REQ") {
        call.write({ type: "CLOSE_RSP", closeResponse: { ...(mode === "close-error" ? { error: "close denied" } : {}) } });
        call.end();
      }
    });
  } });
  let selector: OidcEgressSelector | undefined;
  try {
    await new Promise<void>((resolve, reject) => server.bindAsync("unix://" + socketPath, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    await writeFile(configPath, JSON.stringify({
      apiVersion: "apiserver.k8s.io/v1beta1",
      kind: "EgressSelectorConfiguration",
      egressSelections: [{ name: "cluster", connection: { proxyProtocol: "GRPC", transport: { uds: { udsName: socketPath } } } }],
    }));
    selector = new OidcEgressSelector(configPath);
    for (const [failureMode, expected] of [
      ["unknown", /closed before completing the dial/],
      ["missing-response", /invalid dial response/],
      ["wrong-random", /did not match the request/],
      ["proxy-error", /dial failed: denied/],
      ["missing-id", /empty connection ID/],
      ["zero-id", /empty connection ID/],
    ] as const) {
      mode = failureMode;
      await assert.rejects(selector.dial("cluster", "service.example", 443), expected, failureMode);
    }

    mode = "empty-error";
    const emptyErrorTunnel = await selector.dial("cluster", "service.example", 443);
    const emptyErrorClosed = once(emptyErrorTunnel, "close");
    emptyErrorTunnel.destroy();
    await emptyErrorClosed;

    mode = "data-error";
    const dataErrorTunnel = await selector.dial("cluster", "service.example", 443);
    const dataError = once(dataErrorTunnel, "error");
    const dataErrorClosed = new Promise<void>((resolve) => dataErrorTunnel.once("close", resolve));
    const [dataErrorValue] = await dataError;
    assert.match((dataErrorValue as Error).message, /data error: unavailable/);
    await dataErrorClosed;

    mode = "remote-close";
    const remoteClosedTunnel = await selector.dial("cluster", "service.example", 443);
    const remoteClosedError = once(remoteClosedTunnel, "error");
    const remoteClosed = new Promise<void>((resolve) => remoteClosedTunnel.once("close", resolve));
    const [remoteError] = await remoteClosedError;
    assert.match((remoteError as Error).message, /closed the tunnel/);
    await remoteClosed;

    mode = "close-error";
    const closeErrorTunnel = await selector.dial("cluster", "service.example", 443);
    const closeError = once(closeErrorTunnel, "error");
    const closeErrorClosed = new Promise<void>((resolve) => closeErrorTunnel.once("close", resolve));
    closeErrorTunnel.destroy();
    const [closeErrorValue] = await closeError;
    assert.match((closeErrorValue as Error).message, /close denied/);
    await closeErrorClosed;

    mode = "empty-data-error";
    const emptyDataErrorTunnel = await selector.dial("cluster", "service.example", 443);
    const emptyData = once(emptyDataErrorTunnel, "data");
    const emptyDataClosed = once(emptyDataErrorTunnel, "close");
    emptyDataErrorTunnel.resume();
    const [emptyDataValue] = await emptyData;
    assert.equal((emptyDataValue as Buffer).toString(), "data");
    emptyDataErrorTunnel.destroy();
    await emptyDataClosed;

    mode = "backpressure";
    const backpressuredTunnel = await selector.dial("cluster", "service.example", 443);
    await new Promise((resolve) => setTimeout(resolve, 20));
    const backpressuredData = once(backpressuredTunnel, "data");
    const [backpressuredChunk] = await backpressuredData;
    assert.equal((backpressuredChunk as Buffer).byteLength, 64 * 1024);
    const backpressuredClosed = once(backpressuredTunnel, "close");
    backpressuredTunnel.destroy();
    await backpressuredClosed;
  } finally {
    selector?.close();
    server.forceShutdown();
    await rm(directory, { recursive: true, force: true });
  }
});
