import { isRecord } from "../api/types.js";
import { parseGoYamlConfiguration } from "../util/go-yaml.js";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { randomInt } from "node:crypto";
import { readFileSync } from "node:fs";
import { Agent as HttpsAgent, type RequestOptions } from "node:https";
import { connect as connectNet, isIP, type Socket } from "node:net";
import { resolve } from "node:path";
import { Duplex } from "node:stream";
import { checkServerIdentity as verifyTlsHostname, connect as connectTls, createSecureContext, type ConnectionOptions } from "node:tls";
import { fileURLToPath } from "node:url";

type JsonRecord = Record<string, unknown>;
type ProxyProtocol = "Direct" | "HTTPConnect" | "GRPC";

interface TcpTransport {
  url: URL;
  ca?: Buffer;
  cert?: Buffer;
  key?: Buffer;
  serverName?: string;
}

type EgressConnection =
  | { protocol: "Direct" }
  | { protocol: "HTTPConnect"; transport: { kind: "tcp"; value: TcpTransport } }
  | { protocol: "HTTPConnect"; transport: { kind: "uds"; value: string } }
  | { protocol: "GRPC"; udsName: string };

const maximumConfigBytes = 4 * 1024 * 1024;
const connectTimeoutMs = 10_000;
const grpcConnectTimeoutMs = 30_000;
const grpcCloseTimeoutMs = 10_000;
const maximumConnectResponseBytes = 16 * 1024;
const egressSelectionNames = new Set(["controlplane", "master", "etcd", "cluster"]);
const protoPath = fileURLToPath(new URL("../../upstream/v1.37/konnectivity-client/proto/client/client.proto", import.meta.url));

function record(value: unknown, field: string): JsonRecord {
  if (!isRecord(value)) throw new Error(field + " must be an object");
  return value;
}

function knownFields(value: JsonRecord, fields: string[], field: string): void {
  const allowed = new Set(fields);
  const unknown = Object.keys(value).find((key) => !allowed.has(key));
  if (unknown !== undefined) throw new Error(field + " contains unknown field " + unknown);
}

function requiredString(value: unknown, field: string): string {
  if (typeof value !== "string" || value.trim() === "") throw new Error(field + " must be a non-empty string");
  return value.trim();
}

function optionalString(value: unknown, field: string): string | undefined {
  if (value === undefined || value === null || value === "") return undefined;
  if (typeof value !== "string") throw new Error(field + " must be a string");
  return value;
}

function readPemFile(file: string, field: string): Buffer {
  try {
    return readFileSync(file);
  } catch (error) {
    const detail = error instanceof Error ? error.message : "unable to read file";
    throw new Error(field + " could not read " + file + ": " + detail, { cause: error });
  }
}

function parseTcpTransport(value: unknown, field: string): TcpTransport {
  const tcp = record(value, field);
  knownFields(tcp, ["url", "tlsConfig"], field);
  let url: URL;
  try {
    url = new URL(requiredString(tcp.url, field + ".url"));
  } catch (error) {
    if (error instanceof Error && error.message.startsWith(field + ".url")) throw error;
    throw new Error(field + ".url must be a valid proxy URL", { cause: error });
  }
  if ((url.protocol !== "http:" && url.protocol !== "https:") || url.hostname === "" ||
    url.username !== "" || url.password !== "" || url.pathname !== "/" || url.search !== "" || url.hash !== "") {
    throw new Error(field + ".url must be an http or https URL containing only a host and optional port");
  }

  const tlsValue = tcp.tlsConfig;
  if (tlsValue === undefined || tlsValue === null) {
    if (url.protocol === "https:") throw new Error(field + ".tlsConfig must include clientCert and clientKey for an https proxy URL");
    return { url };
  }
  const tlsConfig = record(tlsValue, field + ".tlsConfig");
  knownFields(tlsConfig, ["caBundle", "clientCert", "clientKey", "tlsServerName"], field + ".tlsConfig");
  const caPath = optionalString(tlsConfig.caBundle, field + ".tlsConfig.caBundle");
  const certPath = optionalString(tlsConfig.clientCert, field + ".tlsConfig.clientCert");
  const keyPath = optionalString(tlsConfig.clientKey, field + ".tlsConfig.clientKey");
  const serverName = optionalString(tlsConfig.tlsServerName, field + ".tlsConfig.tlsServerName");
  if ((certPath === undefined) !== (keyPath === undefined)) {
    throw new Error(field + ".tlsConfig must configure both clientCert and clientKey");
  }
  if (url.protocol === "https:" && (certPath === undefined || keyPath === undefined)) {
    throw new Error(field + ".tlsConfig must include clientCert and clientKey for an https proxy URL");
  }
  if (url.protocol === "http:" &&
    (caPath !== undefined || certPath !== undefined || keyPath !== undefined || serverName !== undefined)) {
    throw new Error(field + ".tlsConfig must be empty for an http proxy URL");
  }

  const ca = caPath === undefined ? undefined : readPemFile(caPath, field + ".tlsConfig.caBundle");
  const cert = certPath === undefined ? undefined : readPemFile(certPath, field + ".tlsConfig.clientCert");
  const key = keyPath === undefined ? undefined : readPemFile(keyPath, field + ".tlsConfig.clientKey");
  try {
    createSecureContext({ ...(ca === undefined ? {} : { ca }), ...(cert === undefined ? {} : { cert }), ...(key === undefined ? {} : { key }) });
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid TLS configuration";
    throw new Error(field + ".tlsConfig is invalid: " + detail, { cause: error });
  }
  return {
    url,
    ...(ca === undefined ? {} : { ca }),
    ...(cert === undefined ? {} : { cert }),
    ...(key === undefined ? {} : { key }),
    ...(serverName === undefined ? {} : { serverName }),
  };
}

function parseUdsTransport(value: unknown, field: string): string {
  const uds = record(value, field);
  knownFields(uds, ["udsName"], field);
  return resolve(requiredString(uds.udsName, field + ".udsName"));
}

function parseConnection(value: unknown, field: string): EgressConnection {
  const connection = record(value, field);
  knownFields(connection, ["proxyProtocol", "transport"], field);
  const protocol = requiredString(connection.proxyProtocol, field + ".proxyProtocol") as ProxyProtocol;
  if (protocol === "Direct") return { protocol };
  if (protocol !== "HTTPConnect" && protocol !== "GRPC") {
    throw new Error(field + ".proxyProtocol must be Direct, HTTPConnect, or GRPC");
  }
  const transport = record(connection.transport, field + ".transport");
  knownFields(transport, ["tcp", "uds"], field + ".transport");
  const hasTcp = transport.tcp !== undefined && transport.tcp !== null;
  const hasUds = transport.uds !== undefined && transport.uds !== null;
  if (protocol === "GRPC") {
    if (!hasUds) throw new Error(field + ".transport.uds is required for GRPC");
    return { protocol, udsName: parseUdsTransport(transport.uds, field + ".transport.uds") };
  }
  if (hasUds) {
    return { protocol, transport: { kind: "uds", value: parseUdsTransport(transport.uds, field + ".transport.uds") } };
  }
  if (hasTcp) {
    return { protocol, transport: { kind: "tcp", value: parseTcpTransport(transport.tcp, field + ".transport.tcp") } };
  }
  throw new Error(field + ".transport must configure tcp or uds for HTTPConnect");
}

function parseEgressConfig(source: Buffer, configFile: string): Map<string, EgressConnection> {
  if (source.byteLength > maximumConfigBytes) throw new Error(configFile + " exceeds the 4 MiB configuration limit");
  let parsed: unknown;
  try {
    parsed = parseGoYamlConfiguration(source.toString("utf8"));
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid YAML";
    throw new Error(configFile + " is not valid YAML: " + detail, { cause: error });
  }
  const config = record(parsed, configFile);
  knownFields(config, ["apiVersion", "kind", "egressSelections"], configFile);
  if (config.apiVersion !== "apiserver.k8s.io/v1beta1" && config.apiVersion !== "apiserver.k8s.io/v1alpha1") {
    throw new Error(configFile + ".apiVersion must be apiserver.k8s.io/v1beta1 or apiserver.k8s.io/v1alpha1");
  }
  if (config.kind !== "EgressSelectorConfiguration") {
    throw new Error(configFile + ".kind must be EgressSelectorConfiguration");
  }
  if (!Array.isArray(config.egressSelections)) throw new Error(configFile + ".egressSelections must be an array");
  const selections = new Map<string, EgressConnection>();
  let hasControlplaneSelection = false;
  let hasMasterSelection = false;
  for (const [index, item] of config.egressSelections.entries()) {
    const field = configFile + ".egressSelections[" + index + "]";
    const selection = record(item, field);
    knownFields(selection, ["name", "connection"], field);
    const name = requiredString(selection.name, field + ".name").toLowerCase();
    if (!egressSelectionNames.has(name)) throw new Error(field + ".name must be controlplane, master, etcd, or cluster");
    if (selections.has(name)) throw new Error(configFile + ".egressSelections contains duplicate name " + name);
    if (name === "controlplane") hasControlplaneSelection = true;
    if (name === "master") hasMasterSelection = true;
    selections.set(name === "master" ? "controlplane" : name, parseConnection(selection.connection, field + ".connection"));
  }
  if (hasControlplaneSelection && hasMasterSelection) {
    throw new Error(configFile + ".egressSelections cannot configure both controlplane and master");
  }
  return selections;
}

function hostForSocket(hostname: string): string {
  return hostname.startsWith("[") && hostname.endsWith("]") ? hostname.slice(1, -1) : hostname;
}

function targetAuthority(hostname: string, port: number): string {
  const host = hostForSocket(hostname);
  return (isIP(host) === 6 ? "[" + host + "]" : host) + ":" + port;
}

function connectTcp(hostname: string, port: number, timeoutMs = connectTimeoutMs): Promise<Socket> {
  return new Promise<Socket>((resolvePromise, rejectPromise) => {
    const socket = connectNet({ host: hostForSocket(hostname), port });
    let settled = false;
    const finishError = (error: Error): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      socket.destroy();
      rejectPromise(error);
    };
    const timeout = setTimeout(() => finishError(new Error("egress proxy connection timed out")), timeoutMs);
    timeout.unref();
    socket.once("error", finishError);
    socket.once("connect", () => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      socket.removeListener("error", finishError);
      resolvePromise(socket);
    });
  });
}

function connectUds(path: string, timeoutMs = connectTimeoutMs): Promise<Socket> {
  return new Promise<Socket>((resolvePromise, rejectPromise) => {
    const socket = connectNet(path);
    let settled = false;
    const finishError = (error: Error): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      socket.destroy();
      rejectPromise(error);
    };
    const timeout = setTimeout(() => finishError(new Error("egress Unix socket connection timed out")), timeoutMs);
    timeout.unref();
    socket.once("error", finishError);
    socket.once("connect", () => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      socket.removeListener("error", finishError);
      resolvePromise(socket);
    });
  });
}

function secureProxySocket(socket: Socket, transport: TcpTransport): Promise<Socket> {
  const hostname = hostForSocket(transport.url.hostname);
  const identityName = transport.serverName ?? hostname;
  const servername = isIP(identityName) === 0 ? identityName : undefined;
  const tlsSocket = connectTls({
    socket,
    ...(servername === undefined ? {} : { servername }),
    ...(transport.ca === undefined ? {} : { ca: transport.ca }),
    ...(transport.cert === undefined ? {} : { cert: transport.cert }),
    ...(transport.key === undefined ? {} : { key: transport.key }),
    checkServerIdentity: (_servername, certificate) => verifyTlsHostname(identityName, certificate),
    rejectUnauthorized: true,
  });
  return new Promise<Socket>((resolvePromise, rejectPromise) => {
    const timeout = setTimeout(() => tlsSocket.destroy(new Error("egress proxy TLS handshake timed out")), connectTimeoutMs);
    timeout.unref();
    tlsSocket.once("secureConnect", () => {
      clearTimeout(timeout);
      resolvePromise(tlsSocket);
    });
    tlsSocket.once("error", (error) => {
      clearTimeout(timeout);
      rejectPromise(error);
    });
  });
}

function httpConnectTunnel(proxySocket: Socket, proxyLabel: string, hostname: string, port: number): Promise<Socket> {
  const authority = targetAuthority(hostname, port);
  return new Promise<Socket>((resolvePromise, rejectPromise) => {
    let buffer = Buffer.alloc(0);
    let settled = false;
    const cleanup = (): void => {
      clearTimeout(timeout);
      proxySocket.removeListener("data", onData);
      proxySocket.removeListener("error", onError);
      proxySocket.removeListener("close", onClose);
    };
    const fail = (error: Error): void => {
      if (settled) return;
      settled = true;
      cleanup();
      proxySocket.destroy();
      rejectPromise(error);
    };
    const onError = (error: Error): void => fail(error);
    const onClose = (): void => fail(new Error("egress proxy closed before completing HTTP CONNECT"));
    const onData = (chunk: Buffer): void => {
      buffer = Buffer.concat([buffer, chunk]);
      if (buffer.byteLength > maximumConnectResponseBytes) {
        fail(new Error("egress proxy CONNECT response headers exceed 16 KiB"));
        return;
      }
      const end = buffer.indexOf("\r\n\r\n");
      if (end < 0) return;
      const header = buffer.subarray(0, end).toString("latin1");
      const statusLine = header.split("\r\n", 1)[0] ?? "";
      const match = /^HTTP\/1\.[01] ([0-9]{3})(?:\s|$)/.exec(statusLine);
      if (match?.[1] !== "200") {
        fail(new Error("egress proxy " + proxyLabel + " rejected CONNECT to " + authority + ": " + statusLine));
        return;
      }
      if (buffer.byteLength !== end + 4) {
        fail(new Error("egress proxy " + proxyLabel + " sent unexpected bytes with its CONNECT response"));
        return;
      }
      settled = true;
      cleanup();
      proxySocket.pause();
      resolvePromise(proxySocket);
    };
    const timeout = setTimeout(() => fail(new Error("egress proxy CONNECT request timed out")), connectTimeoutMs);
    timeout.unref();
    proxySocket.on("data", onData);
    proxySocket.once("error", onError);
    proxySocket.once("close", onClose);
    proxySocket.write("CONNECT " + authority + " HTTP/1.1\r\nHost: " + authority + "\r\n\r\n", (error) => {
      if (error !== null && error !== undefined) fail(error);
    });
  });
}

type ProxyPacket = Record<string, unknown>;
type ProxyStream = grpc.ClientDuplexStream<ProxyPacket, ProxyPacket>;
type ProxyServiceClient = { Proxy(): ProxyStream; close(): void };
type ProxyServiceConstructor = new (address: string, credentials: grpc.ChannelCredentials) => ProxyServiceClient;

const proxyPackage = grpc.loadPackageDefinition(protoLoader.loadSync(protoPath, {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  arrays: true,
  objects: true,
  oneofs: true,
})) as unknown as { ProxyService: ProxyServiceConstructor };

class KonnectivitySocket extends Duplex {
  private connectId: string | undefined;
  private closeResponse: ((error?: Error) => void) | undefined;
  private destroyedByProxy = false;

  constructor(private readonly stream: ProxyStream, private readonly dialRandom: number) {
    super();
    stream.on("data", (packet) => this.handlePacket(packet));
    stream.once("error", (error) => this.destroy(error));
    stream.once("end", () => {
      this.destroyedByProxy = true;
      this.push(null);
      this.closeResponse?.();
    });
    stream.once("close", () => {
      if (!this.destroyedByProxy && !this.destroyed) this.destroy(new Error("Konnectivity proxy stream closed"));
      this.closeResponse?.();
    });
  }

  connected(connectId: string): void {
    this.connectId = connectId;
  }

  override _read(): void {
    this.stream.resume();
  }

  override _write(chunk: Buffer | string, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    if (this.connectId === undefined) {
      callback(new Error("Konnectivity connection is not established"));
      return;
    }
    const data = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    this.stream.write({
      type: "DATA",
      data: { connectID: this.connectId, data },
    }, callback);
  }

  override _final(callback: (error?: Error | null) => void): void {
    callback();
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    let finished = false;
    const finish = (result?: Error | null): void => {
      if (finished) return;
      finished = true;
      callback(result);
    };
    if (this.closeResponse === undefined && !this.destroyedByProxy) {
      if (this.connectId !== undefined) {
        const timeout = setTimeout(() => {
          this.closeResponse = undefined;
          finish(error);
          this.stream.cancel();
        }, grpcCloseTimeoutMs);
        timeout.unref();
        this.closeResponse = (closeError) => {
          clearTimeout(timeout);
          finish(closeError ?? error);
        };
        this.stream.write({ type: "CLOSE_REQ", closeRequest: { connectID: this.connectId } }, (writeError: Error | null | undefined) => {
          if (writeError !== null && writeError !== undefined) {
            clearTimeout(timeout);
            this.closeResponse = undefined;
            finish(writeError);
            this.stream.cancel();
          }
          else this.stream.end();
        });
      } else {
        this.stream.write({ type: "DIAL_CLS", closeDial: { random: String(this.dialRandom) } }, () => this.stream.end());
        finish(error);
      }
    } else {
      finish(error);
    }
  }

  private handlePacket(packet: ProxyPacket): void {
    const type = packet.type;
    const data = isRecord(packet.data) ? packet.data : undefined;
    if (data !== undefined) {
      if (typeof data.error === "string" && data.error !== "") {
        this.destroy(new Error("Konnectivity proxy data error: " + data.error));
        return;
      }
      if (Buffer.isBuffer(data.data) && data.data.byteLength > 0 && !this.push(data.data)) this.stream.pause();
      return;
    }
    const closeResponse = isRecord(packet.closeResponse) ? packet.closeResponse : undefined;
    if (type === "CLOSE_RSP" || closeResponse !== undefined) {
      const message = closeResponse?.error;
      this.closeResponse?.(typeof message === "string" && message !== "" ? new Error(message) : undefined);
      return;
    }
    if (type === "DIAL_CLS") this.destroy(new Error("Konnectivity proxy closed the tunnel"));
  }
}

async function openGrpcTunnel(client: ProxyServiceClient, hostname: string, port: number): Promise<Duplex> {
  const stream = client.Proxy();
  const random = randomInt(1, 2_147_483_647);
  const socket = new KonnectivitySocket(stream, random);
  const authority = targetAuthority(hostname, port);
  return await new Promise<Duplex>((resolvePromise, rejectPromise) => {
    let settled = false;
    const cleanup = (): void => {
      clearTimeout(timeout);
      stream.removeListener("data", onData);
      stream.removeListener("error", onStreamError);
      stream.removeListener("end", onStreamEnd);
    };
    const finishError = (error: Error): void => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      rejectPromise(error);
    };
    const onStreamError = (error: Error): void => finishError(error);
    const onStreamEnd = (): void => finishError(new Error("Konnectivity proxy closed before completing the dial"));
    const timeout = setTimeout(() => finishError(new Error("Konnectivity proxy dial timed out")), grpcConnectTimeoutMs);
    timeout.unref();
    const onData = (packet: ProxyPacket): void => {
      const response = isRecord(packet.dialResponse) ? packet.dialResponse : undefined;
      if (packet.type !== "DIAL_RSP" && response === undefined) return;
      if (response === undefined) {
        finishError(new Error("Konnectivity proxy returned an invalid dial response"));
        return;
      }
      if (String(response.random) !== String(random)) {
        finishError(new Error("Konnectivity proxy dial response did not match the request"));
        return;
      }
      if (typeof response.error === "string" && response.error !== "") {
        finishError(new Error("Konnectivity proxy dial failed: " + response.error));
        return;
      }
      if (response.connectID === undefined || String(response.connectID) === "0") {
        finishError(new Error("Konnectivity proxy returned an empty connection ID"));
        return;
      }
      settled = true;
      cleanup();
      socket.connected(String(response.connectID));
      resolvePromise(socket);
    };
    stream.on("data", onData);
    stream.once("error", onStreamError);
    stream.once("end", onStreamEnd);
    stream.write({
      type: "DIAL_REQ",
      dialRequest: { protocol: "tcp", address: authority, random: String(random) },
    }, (error: Error | null | undefined) => {
      if (error !== null && error !== undefined) finishError(error);
    });
  });
}

export class OidcEgressSelector {
  private readonly selections: Map<string, EgressConnection>;
  private readonly grpcClients = new Map<string, ProxyServiceClient>();
  private closed = false;

  constructor(configFile?: string) {
    if (configFile === undefined) {
      this.selections = new Map();
      return;
    }
    const source = readFileSync(configFile);
    this.selections = parseEgressConfig(source, configFile);
  }

  has(name: string): boolean {
    return this.selections.has(name);
  }

  async dial(name: string, hostname: string, port: number): Promise<Duplex> {
    if (this.closed) throw new Error("OIDC egress selector is closed");
    const selection = this.selections.get(name);
    if (selection === undefined) throw new Error("OIDC egress selector " + name + " is not configured");
    switch (selection.protocol) {
      case "Direct":
        return await connectTcp(hostname, port);
      case "HTTPConnect": {
        let proxySocket: Socket;
        let proxyLabel: string;
        if (selection.transport.kind === "uds") {
          proxySocket = await connectUds(selection.transport.value);
          proxyLabel = selection.transport.value;
        } else {
          const transport = selection.transport.value;
          const address = transport.url.hostname;
          const proxyPort = Number(transport.url.port || (transport.url.protocol === "https:" ? 443 : 80));
          const tcpSocket = await connectTcp(address, proxyPort);
          proxySocket = transport.url.protocol === "https:" ? await secureProxySocket(tcpSocket, transport) : tcpSocket;
          proxyLabel = transport.url.host;
        }
        return await httpConnectTunnel(proxySocket, proxyLabel, hostname, port);
      }
      case "GRPC": {
        let client = this.grpcClients.get(selection.udsName);
        if (client === undefined) {
          const address = "unix://" + selection.udsName;
          client = new proxyPackage.ProxyService(address, grpc.credentials.createInsecure());
          this.grpcClients.set(selection.udsName, client);
        }
        return await openGrpcTunnel(client, hostname, port);
      }
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const client of this.grpcClients.values()) client.close();
    this.grpcClients.clear();
  }
}

export class OidcEgressHttpsAgent extends HttpsAgent {
  constructor(
    private readonly selector: OidcEgressSelector,
    private readonly selectorName: string,
  ) {
    super({ keepAlive: false });
  }

  override createConnection(
    options: RequestOptions,
    callback?: (error: Error | null, stream: Duplex) => void,
  ): Duplex | null | undefined {
    if (callback === undefined) return undefined;
    const hostname = options.hostname ?? options.host;
    const host = typeof hostname === "string" ? hostname : "";
    const port = typeof options.port === "number" ? options.port : Number(options.port ?? 443);
    if (host === "" || !Number.isInteger(port) || port < 1 || port > 65_535) {
      callback(new Error("OIDC HTTPS request has an invalid destination"), undefined as unknown as Duplex);
      return undefined;
    }
    void this.selector.dial(this.selectorName, host, port).then((tunnel) => {
      try {
        const identityName = options.servername ?? hostForSocket(host);
        const servername = isIP(identityName) === 0 ? identityName : undefined;
        const checkServerIdentity = options.checkServerIdentity ?? verifyTlsHostname;
        const targetTlsOptions: ConnectionOptions = {
          socket: tunnel,
          ...(servername === undefined ? {} : { servername }),
          ...(options.ca === undefined ? {} : { ca: options.ca }),
          checkServerIdentity: (_servername, certificate) => checkServerIdentity(
            identityName,
            certificate as import("node:tls").DetailedPeerCertificate,
          ),
          rejectUnauthorized: options.rejectUnauthorized ?? true,
        };
        callback(null, connectTls(targetTlsOptions));
      } catch (error) {
        tunnel.destroy();
        callback(error instanceof Error ? error : new Error("OIDC target TLS initialization failed"), undefined as unknown as Duplex);
      }
    }, (error: unknown) => {
      callback(error instanceof Error ? error : new Error("OIDC egress connection failed"), undefined as unknown as Duplex);
    });
    return undefined;
  }
}
