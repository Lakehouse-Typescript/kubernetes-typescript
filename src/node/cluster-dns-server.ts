import { record, records } from "../api/json.js";
import { readFileSync } from "node:fs";
import { randomInt } from "node:crypto";
import { createSocket, type Socket as DatagramSocket } from "node:dgram";
import { createConnection, createServer, isIP, type Server as TcpServer, type Socket as TcpSocket } from "node:net";
import { isKubernetesObject, type KubernetesObject } from "../api/types.js";
import { KubernetesApiClient, KubernetesApiError } from "./kubernetes-api-client.js";
import { listSnapshot } from "./list-pages.js";
import { ipv4Bytes, ipv6Bytes } from "./ip-address.js";
import { DnsClientAccess } from "./dns-client-access.js";
import { DnsResponseCache } from "./dns-response-cache.js";
import { DnsUpstreamPool, type DnsForwardPolicy } from "./dns-upstream-pool.js";
import {
  dnsConfigMapPath, parseDnsForwardConfig, matchingStubDomain, type DnsForwardConfig, type ResolverAddress,
} from "./dns-forward-config.js";

interface DnsQuestion {
  name: string;
  type: number;
  class: number;
  end: number;
}

interface DnsAnswer {
  type: number;
  value: string | { port: number; target: string; weight?: number } | { zone: string; serial: number };
  owner?: string;
  ttl?: number;
}

interface DnsLookup {
  answers: DnsAnswer[];
  responseCode: number;
  additional?: DnsAnswer[];
}

const DNS_TTL_SECONDS = 30;
const MAX_CONCURRENT_FORWARDS = 1_000;
const MAX_TCP_CLIENTS = 1_024;
const MAX_TCP_CLIENTS_PER_ADDRESS = 128;
const TCP_IDLE_MS = 8_000;
const DNS_TYPES = { A: 1, NS: 2, CNAME: 5, SOA: 6, PTR: 12, TXT: 16, AAAA: 28, SRV: 33 } as const;


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

// Each pointer must lead to an earlier part of the packet than the labels being
// read, and the name may not exceed its wire limit. Together these bound the
// work for one name whatever the packet contains.
function readName(packet: Buffer, start: number): { name: string; end: number } {
  const labels: string[] = [];
  let cursor = start;
  let segment = start;
  let end: number | undefined;
  let size = 1;
  while (cursor < packet.byteLength) {
    const length = packet[cursor]!;
    if ((length & 0xc0) === 0xc0) {
      if (cursor + 1 >= packet.byteLength) throw new Error("truncated DNS name pointer");
      const pointer = ((length & 0x3f) << 8) | packet[cursor + 1]!;
      if (pointer < 12 || pointer >= segment) throw new Error("invalid DNS name pointer");
      end ??= cursor + 2;
      cursor = segment = pointer;
      continue;
    }
    if ((length & 0xc0) !== 0) throw new Error("invalid DNS label");
    cursor += 1;
    if (length === 0) return { name: labels.join(".").toLowerCase(), end: end ?? cursor };
    size += length + 1;
    if (size > 255) throw new Error("DNS name is longer than 255 bytes");
    if (cursor + length > packet.byteLength) throw new Error("truncated DNS label");
    labels.push(packet.toString("latin1", cursor, cursor + length));
    cursor += length;
  }
  throw new Error("truncated DNS name");
}

function readQuestion(packet: Buffer): DnsQuestion {
  if (packet.byteLength < 12 || packet.readUInt16BE(4) !== 1) throw new Error("DNS query must have one question");
  const parsedName = readName(packet, 12);
  if (parsedName.end + 4 > packet.byteLength) throw new Error("truncated DNS question");
  return {
    name: parsedName.name,
    type: packet.readUInt16BE(parsedName.end),
    class: packet.readUInt16BE(parsedName.end + 2),
    end: parsedName.end + 4,
  };
}

function matchesResponse(query: Buffer, response: Buffer): boolean {
  if (response.length < 12 || response.readUInt16BE(0) !== query.readUInt16BE(0) ||
      (response.readUInt16BE(2) & 0xf800) !== (0x8000 | (query.readUInt16BE(2) & 0x7800))) return false;
  try {
    const expected = readQuestion(query);
    const actual = readQuestion(response);
    return actual.name === expected.name && actual.type === expected.type && actual.class === expected.class;
  } catch { return false; }
}

function udpPayloadSize(packet: Buffer): number | undefined {
  if (packet.byteLength < 12) return undefined;
  let cursor = 12;
  const questions = packet.readUInt16BE(4);
  const answerCount = packet.readUInt16BE(6);
  const authorityCount = packet.readUInt16BE(8);
  const additionalCount = packet.readUInt16BE(10);
  try {
    for (let index = 0; index < questions; index += 1) {
      const question = readName(packet, cursor);
      cursor = question.end + 4;
      if (cursor > packet.byteLength) return undefined;
    }
    const answerSectionCount = answerCount + authorityCount;
    const totalRecords = answerSectionCount + additionalCount;
    for (let index = 0; index < totalRecords; index += 1) {
      const owner = readName(packet, cursor);
      cursor = owner.end;
      if (cursor + 10 > packet.byteLength) return undefined;
      const type = packet.readUInt16BE(cursor);
      const udpSize = packet.readUInt16BE(cursor + 2);
      const dataLength = packet.readUInt16BE(cursor + 8);
      cursor += 10;
      if (cursor + dataLength > packet.byteLength) return undefined;
      if (index >= answerSectionCount && type === 41) return Math.min(4_096, Math.max(512, udpSize));
      cursor += dataLength;
    }
  } catch {
    return undefined;
  }
  return undefined;
}

function encodeOptRecord(payloadSize: number | undefined): Buffer | undefined {
  if (payloadSize === undefined) return undefined;
  const packet = Buffer.alloc(11);
  packet.writeUInt16BE(41, 1);
  packet.writeUInt16BE(payloadSize, 3);
  packet.writeUInt32BE(0, 5);
  packet.writeUInt16BE(0, 9);
  return packet;
}

function fitForwardedUdpResponse(query: Buffer, response: Buffer): Buffer {
  const payloadSize = udpPayloadSize(query);
  if (response.length <= (payloadSize ?? 512)) return response;
  const question = readQuestion(query);
  const header = Buffer.from(response.subarray(0, 12));
  header.writeUInt16BE(header.readUInt16BE(2) | 0x0200, 2);
  header.writeUInt16BE(1, 4);
  header.writeUInt16BE(0, 6);
  header.writeUInt16BE(0, 8);
  const opt = encodeOptRecord(payloadSize);
  header.writeUInt16BE(opt === undefined ? 0 : 1, 10);
  return Buffer.concat([header, query.subarray(12, question.end), ...(opt === undefined ? [] : [opt])]);
}

function encodeName(name: string): Buffer {
  const labels = name.replace(/\.$/, "").split(".").filter((label) => label !== "");
  const parts: Buffer[] = [];
  for (const label of labels) {
    const bytes = Buffer.from(label, "ascii");
    if (bytes.byteLength > 63) throw new Error("DNS label is longer than 63 bytes");
    parts.push(Buffer.from([bytes.byteLength]), bytes);
  }
  parts.push(Buffer.from([0]));
  return Buffer.concat(parts);
}

function encodeAnswer(answer: DnsAnswer): Buffer {
  let data: Buffer;
  if (answer.type === DNS_TYPES.SRV && typeof answer.value !== "string" && "port" in answer.value) {
    const target = encodeName(answer.value.target);
    data = Buffer.alloc(6 + target.byteLength);
    data.writeUInt16BE(0, 0);
    data.writeUInt16BE(answer.value.weight ?? 100, 2);
    data.writeUInt16BE(answer.value.port, 4);
    target.copy(data, 6);
  } else if (answer.type === DNS_TYPES.SOA && typeof answer.value !== "string" && "serial" in answer.value) {
    const primary = encodeName("ns.dns." + answer.value.zone);
    const mailbox = encodeName("hostmaster." + answer.value.zone);
    const timing = Buffer.alloc(20);
    [answer.value.serial, 7200, 1800, 86400, DNS_TTL_SECONDS].forEach((value, index) => timing.writeUInt32BE(value, index * 4));
    data = Buffer.concat([primary, mailbox, timing]);
  } else if (answer.type === DNS_TYPES.TXT && typeof answer.value === "string") {
    const text = Buffer.from(answer.value, "utf8");
    if (text.byteLength > 255) throw new Error("DNS TXT value is longer than 255 bytes");
    data = Buffer.concat([Buffer.from([text.byteLength]), text]);
  } else if ((answer.type === DNS_TYPES.CNAME || answer.type === DNS_TYPES.PTR || answer.type === DNS_TYPES.NS) && typeof answer.value === "string") {
    data = encodeName(answer.value);
  } else if (answer.type === DNS_TYPES.A && typeof answer.value === "string") {
    data = ipv4Bytes(answer.value) ?? Buffer.alloc(0);
  } else if (answer.type === DNS_TYPES.AAAA && typeof answer.value === "string") {
    data = ipv6Bytes(answer.value) ?? Buffer.alloc(0);
  } else {
    data = Buffer.alloc(0);
  }
  const owner = answer.owner === undefined ? Buffer.from([0xc0, 0x0c]) : encodeName(answer.owner);
  const header = Buffer.alloc(10);
  header.writeUInt16BE(answer.type, 0);
  header.writeUInt16BE(1, 2);
  header.writeUInt32BE(answer.ttl ?? DNS_TTL_SECONDS, 4);
  header.writeUInt16BE(data.byteLength, 8);
  return Buffer.concat([owner, header, data]);
}

function addressQuery(packet: Buffer, name: string, type: number): Buffer {
  const header = Buffer.alloc(12);
  header.writeUInt16BE(packet.readUInt16BE(0), 0);
  header.writeUInt16BE(packet.readUInt16BE(2) & 0x0100, 2);
  header.writeUInt16BE(1, 4);
  const tail = Buffer.alloc(4);
  tail.writeUInt16BE(type, 0);
  tail.writeUInt16BE(1, 2);
  return Buffer.concat([header, encodeName(name), tail]);
}

function addressAnswers(packet: Buffer): DnsAnswer[] {
  const question = readQuestion(packet);
  const answers: DnsAnswer[] = [];
  let cursor = question.end;
  const count = packet.readUInt16BE(6);
  for (let index = 0; index < count; index += 1) {
    const owner = readName(packet, cursor);
    cursor = owner.end;
    if (cursor + 10 > packet.length) throw new Error("truncated DNS answer");
    const type = packet.readUInt16BE(cursor), klass = packet.readUInt16BE(cursor + 2);
    const ttl = packet.readUInt32BE(cursor + 4), length = packet.readUInt16BE(cursor + 8);
    cursor += 10;
    if (cursor + length > packet.length) throw new Error("truncated DNS data");
    const data = packet.subarray(cursor, cursor + length);
    let value: string | undefined;
    if (klass === 1 && type === DNS_TYPES.A && length === 4) value = [...data].join(".");
    else if (klass === 1 && type === DNS_TYPES.AAAA && length === 16) {
      value = Array.from({ length: 8 }, (_, group) => data.readUInt16BE(group * 2).toString(16)).join(":");
    } else if (klass === 1 && type === DNS_TYPES.CNAME) value = readName(packet, cursor).name;
    if (value !== undefined) answers.push({ owner: owner.name, type, value, ttl });
    cursor += length;
  }
  return answers;
}

function ipv4FromReverse(name: string): string | undefined {
  const suffix = ".in-addr.arpa";
  if (!name.endsWith(suffix)) return undefined;
  const octets = name.slice(0, -suffix.length).split(".").reverse();
  if (octets.length !== 4 || octets.some((octet) => !/^\d{1,3}$/.test(octet) || Number(octet) > 255)) return undefined;
  return octets.join(".");
}

function ipv6FromReverse(name: string): string | undefined {
  const suffix = ".ip6.arpa";
  if (!name.endsWith(suffix)) return undefined;
  const nibbles = name.slice(0, -suffix.length).split(".").reverse();
  if (nibbles.length !== 32 || nibbles.some((nibble) => !/^[0-9a-f]$/.test(nibble))) return undefined;
  const groups = Array.from({ length: 8 }, (_, index) => nibbles.slice(index * 4, index * 4 + 4).join(""));
  return groups.join(":");
}

function addressKey(address: string): string | undefined {
  const bytes = ipv4Bytes(address) ?? ipv6Bytes(address);
  return bytes === undefined ? undefined : `${bytes.length}/${bytes.toString("hex")}`;
}

function endpointHostname(endpoint: Record<string, unknown>, address: string, usePodNames: boolean): string {
  const hostname = stringValue(endpoint.hostname);
  if (hostname !== undefined && hostname !== "") return hostname;
  const podName = stringValue(record(endpoint.targetRef)?.name);
  if (usePodNames && podName !== undefined && podName !== "" && Buffer.byteLength(podName) < 64) return podName;
  const dashed = address.replace(/[.:]/g, "-");
  return dashed.endsWith("-") ? dashed + "0" : dashed;
}

function resolverAddresses(path: string): ResolverAddress[] {
  let contents: string;
  try {
    contents = readFileSync(path, "utf8");
  } catch {
    return [];
  }
  const addresses: ResolverAddress[] = [];
  for (const line of contents.split(/\r?\n/)) {
    const match = /^\s*nameserver\s+(\S+)/i.exec(line);
    const address = match?.[1]?.replace(/^\[|\]$/g, "");
    const family = address === undefined ? 0 : isIP(address);
    if ((family === 4 || family === 6) && !addresses.some((entry) => entry.address === address)) {
      addresses.push({ address: address as string, family });
    }
  }
  return addresses;
}

function objectKey(value: unknown): string | undefined {
  const metadata = record(record(value)?.metadata);
  const name = stringValue(metadata?.name);
  if (name === undefined) return undefined;
  return `${stringValue(metadata?.namespace) ?? ""}/${name}`;
}

// DNS only needs the fields used by the verified Pod records and forwarding client index.
function projectDnsPod(pod: KubernetesObject): KubernetesObject {
  const status = record(pod.status);
  return {
    apiVersion: pod.apiVersion, kind: pod.kind,
    metadata: { name: pod.metadata.name, namespace: pod.metadata.namespace },
    spec: { hostNetwork: record(pod.spec)?.hostNetwork === true },
    status: { podIP: stringValue(status?.podIP), podIPs: records(status?.podIPs).map(({ ip }) => ({ ip: stringValue(ip) })) },
  };
}

function endpointSliceServiceName(slice: KubernetesObject): string | undefined {
  return stringValue(record(slice.metadata.labels)?.["kubernetes.io/service-name"]);
}

function endpointSliceServiceKey(slice: KubernetesObject): string | undefined {
  const namespace = slice.metadata.namespace;
  const name = endpointSliceServiceName(slice);
  return namespace && name ? `${namespace}/${name}` : undefined;
}

export type DnsPodMode = "disabled" | "verified" | "insecure";

export interface ClusterDnsServerOptions {
  bindAddresses: string[];
  clusterDomain?: string;
  resolvConf?: string;
  port?: number;
  forwardClientCidrs?: string[];
  podMode?: DnsPodMode;
  endpointPodNames?: boolean;
  forwardConfigMap?: string;
  cacheTtlSeconds?: number;
  forwardPolicy?: DnsForwardPolicy;
}

export class ClusterDnsServer {
  private readonly clusterDomain: string;
  private readonly resolverFile: string;
  private readonly port: number;
  private readonly services = new Map<string, KubernetesObject>();
  private readonly endpointSlices = new Map<string, KubernetesObject>();
  private readonly endpointSlicesByService = new Map<string, Map<string, KubernetesObject>>();
  private readonly pods = new Map<string, KubernetesObject>();
  private readonly podAddressCounts = new Map<string, number>();
  private readonly namespaces = new Map<string, KubernetesObject>();
  private readonly initialVersions = new Map<string, string>();
  private reverseIndex?: Map<string, string[]>;
  private serial = Math.floor(Date.now() / 1000) >>> 0;
  private readonly clientAccess: DnsClientAccess;
  private readonly localCache: DnsResponseCache;
  private readonly forwardCache: DnsResponseCache;
  private readonly upstreamPool: DnsUpstreamPool;
  private readonly forwardConfigPath?: string;
  private forwardConfig: DnsForwardConfig = { stubDomains: [] };
  private udpServers: DatagramSocket[] = [];
  private tcpServers: TcpServer[] = [];
  private readonly tcpClients = new Set<TcpSocket>();
  private readonly tcpClientsPerAddress = new Map<string, number>();
  private activeForwards = 0;

  constructor(private readonly api: KubernetesApiClient, private readonly options: ClusterDnsServerOptions) {
    this.clusterDomain = (options.clusterDomain ?? "cluster.local").replace(/^\.|\.$/g, "").toLowerCase();
    if (this.clusterDomain.length > 253 || !/^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)(?:\.(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?))*$/.test(this.clusterDomain)) {
      throw new Error("Kubernetes cluster domain must be a DNS subdomain");
    }
    this.resolverFile = options.resolvConf ?? "/etc/resolv.conf";
    if (options.podMode !== undefined && !["disabled", "verified", "insecure"].includes(options.podMode)) {
      throw new Error("invalid cluster DNS Pod mode");
    }
    this.clientAccess = new DnsClientAccess(options.forwardClientCidrs);
    this.localCache = new DnsResponseCache(options.cacheTtlSeconds);
    this.forwardCache = new DnsResponseCache(options.cacheTtlSeconds);
    this.upstreamPool = new DnsUpstreamPool(async (resolver) => {
      const query = Buffer.alloc(17);
      query.writeUInt16BE(randomInt(65_536), 0);
      query.writeUInt16BE(0x0100, 2);
      query.writeUInt16BE(1, 4);
      query.writeUInt16BE(DNS_TYPES.NS, 13);
      query.writeUInt16BE(1, 15);
      await this.forwardUdp(query, resolver, 1_000);
      return true;
    }, options.forwardPolicy);
    this.forwardConfigPath = options.forwardConfigMap === undefined ? undefined : dnsConfigMapPath(options.forwardConfigMap);
    this.port = options.port ?? 53;
    if (!Number.isSafeInteger(this.port) || this.port < 1 || this.port > 65_535) {
      throw new Error("Kubernetes cluster DNS port must be an integer from 1 to 65535");
    }
    if (options.bindAddresses.length === 0 || options.bindAddresses.some((address) => isIP(address) === 0)) {
      throw new Error("Kubernetes cluster DNS bind addresses must contain one or more IP addresses");
    }
  }

  serviceSnapshot(): readonly KubernetesObject[] {
    return [...this.services.values()];
  }

  async initializeServiceCache(signal?: AbortSignal): Promise<void> {
    await this.refreshCache("/api/v1/services", this.services, signal);
  }

  async runServiceCache(signal: AbortSignal): Promise<void> {
    await this.watchResource("/api/v1/services", this.services, signal);
  }

  async listen(signal?: AbortSignal): Promise<void> {
    if (this.udpServers.length > 0 || this.tcpServers.length > 0) throw new Error("cluster DNS server is already listening");
    this.upstreamPool.start();
    await this.initializeServiceCache(signal);
    await this.refreshCache("/apis/discovery.k8s.io/v1/endpointslices", this.endpointSlices, signal);
    await this.refreshCache("/api/v1/pods", this.pods, signal);
    if (this.options.podMode === "insecure") await this.refreshCache("/api/v1/namespaces", this.namespaces, signal);
    if (this.forwardConfigPath !== undefined) await this.refreshForwardConfig(signal);
    const udpServers: DatagramSocket[] = [];
    const tcpServers: TcpServer[] = [];
    try {
      await Promise.all(this.options.bindAddresses.map(async (address) => {
        const family = isIP(address);
        const udp = family === 6 ? createSocket({ type: "udp6", ipv6Only: true }) : createSocket("udp4");
        const tcp = createServer((socket) => this.handleTcpConnection(socket));
        udp.on("error", () => undefined);
        tcp.on("error", () => undefined);
        udpServers.push(udp);
        tcpServers.push(tcp);
        await Promise.all([
          new Promise<void>((resolve, reject) => {
            const onError = (error: Error): void => reject(error);
            udp.once("error", onError);
            udp.once("listening", () => {
              udp.removeListener("error", onError);
              resolve();
            });
            udp.on("message", (message, remote) => {
              void this.handleMessage(message, false, remote.address).then((response) => {
                if (response !== undefined) udp.send(response, remote.port, remote.address, () => undefined);
              }).catch(() => undefined);
            });
            udp.bind(this.port, address);
          }),
          new Promise<void>((resolve, reject) => {
            const onError = (error: Error): void => reject(error);
            tcp.once("error", onError);
            tcp.listen({ port: this.port, host: address, ...(family === 6 ? { ipv6Only: true } : {}) }, () => {
              tcp.removeListener("error", onError);
              resolve();
            });
          }),
        ]);
      }));
    } catch (error) {
      for (const udp of udpServers) {
        try { udp.close(); } catch {}
      }
      for (const tcp of tcpServers) {
        try { tcp.close(); } catch {}
      }
      throw error;
    }
    this.udpServers = udpServers;
    this.tcpServers = tcpServers;
    if (signal?.aborted) this.close();
  }

  async run(signal: AbortSignal): Promise<void> {
    await Promise.all([
      this.watchResource("/api/v1/services", this.services, signal),
      this.watchResource("/apis/discovery.k8s.io/v1/endpointslices", this.endpointSlices, signal),
      this.watchResource("/api/v1/pods", this.pods, signal),
      ...(this.options.podMode === "insecure" ? [this.watchResource("/api/v1/namespaces", this.namespaces, signal)] : []),
      ...(this.forwardConfigPath === undefined ? [] : [this.runForwardConfigRefresh(signal)]),
    ]);
  }

  private async refreshForwardConfig(signal?: AbortSignal): Promise<void> {
    if (this.forwardConfigPath === undefined) return;
    try {
      const config = await this.api.get<KubernetesObject>(this.forwardConfigPath, signal);
      this.setForwardConfig(parseDnsForwardConfig(config.data));
    } catch (error) {
      if (error instanceof KubernetesApiError && error.statusCode === 404) {
        this.setForwardConfig({ stubDomains: [] });
        return;
      }
      throw error;
    }
  }

  private setForwardConfig(config: DnsForwardConfig): void {
    if (JSON.stringify(config) === JSON.stringify(this.forwardConfig)) return;
    this.forwardConfig = config;
    this.localCache.clear();
    this.forwardCache.clear();
    this.upstreamPool.clear();
  }

  private affectsLocalCache(cache: Map<string, KubernetesObject>): boolean {
    return cache === this.services || cache === this.endpointSlices ||
      (cache === this.pods && this.options.podMode === "verified") ||
      (cache === this.namespaces && this.options.podMode === "insecure");
  }

  private async runForwardConfigRefresh(signal: AbortSignal): Promise<void> {
    let lastError: string | undefined;
    while (!signal.aborted) {
      await new Promise<void>((resolvePromise) => {
        const finish = (): void => {
          clearTimeout(timer);
          signal.removeEventListener("abort", finish);
          resolvePromise();
        };
        const timer = setTimeout(finish, 30_000);
        signal.addEventListener("abort", finish, { once: true });
        if (signal.aborted) finish();
      });
      if (signal.aborted) return;
      try {
        await this.refreshForwardConfig(signal);
        lastError = undefined;
      } catch (error) {
        if (signal.aborted) return;
        const message = String(error);
        if (message !== lastError) console.error("Cluster DNS forwarding configuration could not be refreshed", error);
        lastError = message;
      }
    }
  }

  close(): void {
    for (const udp of this.udpServers) udp.close();
    for (const tcp of this.tcpServers) tcp.close();
    for (const socket of this.tcpClients) socket.destroy();
    this.udpServers = [];
    this.tcpServers = [];
    this.initialVersions.clear();
    this.localCache.clear();
    this.forwardCache.clear();
    this.upstreamPool.stop();
  }

  private async refreshCache(path: string, cache: Map<string, KubernetesObject>, signal?: AbortSignal): Promise<string | undefined> {
    const snapshot = await listSnapshot(this.api, path, signal, cache === this.pods ? projectDnsPod : undefined);
    cache.clear();
    if (cache === this.endpointSlices) this.endpointSlicesByService.clear();
    if (cache === this.pods) this.podAddressCounts.clear();
    for (const object of snapshot.items) {
      const key = objectKey(object);
      if (key === undefined) continue;
      cache.set(key, object);
      if (cache === this.endpointSlices) this.updateEndpointSliceIndex(key, undefined, object);
      if (cache === this.pods) this.updatePodAddressIndex(undefined, object);
    }
    if (cache === this.pods) this.clientAccess.replacePods(cache.values());
    if (this.affectsLocalCache(cache)) this.localCache.clear();
    if (cache === this.services || cache === this.endpointSlices) {
      this.reverseIndex = undefined;
      this.serial = Math.max(this.serial + 1, Math.floor(Date.now() / 1000)) >>> 0;
    }
    const version = stringValue(snapshot.metadata?.resourceVersion);
    if (version) this.initialVersions.set(path, version);
    else this.initialVersions.delete(path);
    return version;
  }

  private async watchResource(path: string, cache: Map<string, KubernetesObject>, signal: AbortSignal): Promise<void> {
    const reported = new Set<string>();
    const report = (error: unknown): void => {
      // An expired revision is routine: the next list replaces it.
      if (signal.aborted || (error instanceof KubernetesApiError && error.statusCode === 410)) return;
      const failure = `${String(error)} ${error instanceof Error ? String(error.cause) : ""}`;
      if (reported.has(failure)) return;
      reported.add(failure);
      console.error(`Cluster DNS answers may be outdated, the watch of ${path} failed and will retry`, error);
    };
    while (!signal.aborted) {
      try {
        // Consume the startup snapshot once. A later watch needs a fresh list, including removals.
        const resourceVersion = this.initialVersions.get(path) ?? await this.refreshCache(path, cache, signal);
        this.initialVersions.delete(path);
        if (signal.aborted) return;
        const query: Record<string, string> = resourceVersion === undefined ? {} : { resourceVersion };
        try {
          for await (const event of this.api.watch(path, query, signal, {
            restartOnExpired: true, replayLastRevision: Boolean(resourceVersion), onRetry: report,
          })) {
            // Any event, bookmarks included, proves that the watch works again. A list alone does not.
            reported.clear();
            const key = objectKey(event.object);
            if (key === undefined) continue;
            if (this.affectsLocalCache(cache) && ["ADDED", "MODIFIED", "DELETED"].includes(event.type)) {
              this.localCache.clear();
            }
            if (cache === this.services || cache === this.endpointSlices) {
              this.reverseIndex = undefined;
              this.serial = Math.max(this.serial + 1, Math.floor(Date.now() / 1000)) >>> 0;
            }
            if (event.type === "DELETED") {
              if (cache === this.endpointSlices) this.updateEndpointSliceIndex(key, cache.get(key), undefined);
              if (cache === this.pods) this.updatePodAddressIndex(cache.get(key), undefined);
              cache.delete(key);
              if (cache === this.pods) this.clientAccess.removePod(key);
            } else if (event.type === "ADDED" || event.type === "MODIFIED") {
              if (isKubernetesObject(event.object)) {
                const object = cache === this.pods ? projectDnsPod(event.object) : event.object;
                if (cache === this.endpointSlices) this.updateEndpointSliceIndex(key, cache.get(key), object);
                if (cache === this.pods) this.updatePodAddressIndex(cache.get(key), object);
                cache.set(key, object);
                if (cache === this.pods) this.clientAccess.updatePod(object);
              }
            }
          }
        } finally {
          if (cache === this.pods) this.clientAccess.replacePods([]);
        }
        if (!signal.aborted) throw new Error("cluster DNS watch ended");
      } catch (error) {
        report(error);
        if (cache === this.pods) this.clientAccess.replacePods([]);
        if (signal.aborted) return;
        await new Promise<void>((resolvePromise) => {
          const finish = (): void => {
            clearTimeout(timer);
            signal.removeEventListener("abort", finish);
            resolvePromise();
          };
          const timer = setTimeout(finish, 1_000);
          signal.addEventListener("abort", finish, { once: true });
          if (signal.aborted) finish();
        });
      }
    }
  }

  private async handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined> {
    // Answering a response, or a packet too short to tell, would let two servers
    // keep each other busy forever with a single spoofed datagram.
    if (packet.byteLength < 12 || (packet.readUInt16BE(2) & 0x8000) !== 0) return undefined;
    if ((packet.readUInt16BE(2) & 0x7800) !== 0) return this.errorResponse(packet, 4);
    if (packet.readUInt16BE(6) > 1 || packet.readUInt16BE(8) > 1 || packet.readUInt16BE(10) > 2) return this.errorResponse(packet, 1);
    let question: DnsQuestion;
    try {
      question = readQuestion(packet);
    } catch {
      return this.errorResponse(packet, 1);
    }
    if (question.class !== 1) return this.localResponse(packet, question, { answers: [], responseCode: 4 }, overTcp);
    const allowed = this.clientAccess.allows(remoteAddress);
    const clusterName = question.name === this.clusterDomain || question.name.endsWith(`.${this.clusterDomain}`);
    const reverseName = question.type === DNS_TYPES.PTR &&
      (ipv4FromReverse(question.name) !== undefined || ipv6FromReverse(question.name) !== undefined);
    const cache = clusterName || reverseName ? this.localCache : this.forwardCache;
    const scope = `${overTcp ? "tcp" : "udp"}/${allowed ? "allowed" : "local"}`;
    const cached = cache.get(packet, scope);
    if (cached !== undefined) return cached;
    const generation = cache.generation;
    const response = await this.answerMessage(packet, question, overTcp, allowed);
    cache.set(packet, response, scope, generation);
    return response;
  }

  private async answerMessage(packet: Buffer, question: DnsQuestion, overTcp: boolean, allowed: boolean): Promise<Buffer> {
    const stub = matchingStubDomain(this.forwardConfig, question.name);
    const clusterName = question.name === this.clusterDomain || question.name.endsWith(`.${this.clusterDomain}`);
    if (stub !== undefined && clusterName && stub.domain.length > this.clusterDomain.length) {
      if (!allowed) return this.localResponse(packet, question, { answers: [], responseCode: 5 }, overTcp);
      return this.forward(packet, overTcp, stub.resolvers);
    }
    const lookup = this.lookup(question);
    if (lookup !== undefined) {
      if ((question.type === DNS_TYPES.A || question.type === DNS_TYPES.AAAA) &&
          lookup.answers[0]?.type === DNS_TYPES.CNAME) {
        lookup.answers = await this.resolveCname(packet, question, lookup.answers, allowed);
      }
      return this.localResponse(packet, question, lookup, overTcp);
    }
    if (!allowed) {
      return this.localResponse(packet, question, { answers: [], responseCode: 5 }, overTcp);
    }
    return this.forward(packet, overTcp, stub?.resolvers ?? this.forwardConfig.upstreams);
  }

  private async resolveCname(
    packet: Buffer, question: DnsQuestion, initial: DnsAnswer[], allowed: boolean,
  ): Promise<DnsAnswer[]> {
    const answers = [...initial];
    const visited = new Set([question.name]);
    let target = typeof initial[0]?.value === "string" ? initial[0].value.toLowerCase().replace(/\.$/, "") : "";
    while (target && visited.size < 11 && !visited.has(target)) {
      visited.add(target);
      const local = this.lookup({ ...question, name: target });
      if (local !== undefined) {
        answers.push(...local.answers.map((answer) => ({ ...answer, owner: target })));
        const next = local.answers[0];
        if (next?.type !== DNS_TYPES.CNAME || typeof next.value !== "string") break;
        target = next.value.toLowerCase().replace(/\.$/, "");
        continue;
      }
      if (!allowed) break;
      try {
        const query = addressQuery(packet, target, question.type);
        const stub = matchingStubDomain(this.forwardConfig, target);
        const response = await this.forward(query, false, stub?.resolvers ?? this.forwardConfig.upstreams);
        const upstream = addressAnswers(response);
        for (let index = 0; index < 10 && target; index += 1) {
          const matching = upstream.filter((answer) => answer.owner === target &&
            (answer.type === question.type || answer.type === DNS_TYPES.CNAME));
          if (matching.length === 0) break;
          const cname = matching.find((answer) => answer.type === DNS_TYPES.CNAME && typeof answer.value === "string");
          if (cname === undefined) { answers.push(...matching); break; }
          const next = String(cname.value).toLowerCase().replace(/\.$/, "");
          if (visited.has(next)) break;
          answers.push(cname);
          visited.add(next);
          target = next;
        }
      } catch { /* The CNAME remains available when its target cannot be resolved. */ }
      break;
    }
    return answers;
  }

  private lookup(question: DnsQuestion): DnsLookup | undefined {
    const name = question.name.replace(/\.$/, "");
    const domain = this.clusterDomain;
    if (name === domain) {
      const answers: DnsAnswer[] = question.type === DNS_TYPES.SOA
        ? [{ type: DNS_TYPES.SOA, value: { zone: domain, serial: this.serial } }]
        : question.type === DNS_TYPES.NS ? [{ type: DNS_TYPES.NS, value: "ns.dns." + domain }] : [];
      return { responseCode: 0, answers };
    }
    if (name === "ns.dns." + domain) {
      const family = question.type === DNS_TYPES.A ? 4 : question.type === DNS_TYPES.AAAA ? 6 : 0;
      return { responseCode: 0, answers: this.options.bindAddresses.filter((address) => isIP(address) === family && family !== 0)
        .map((address) => ({ type: question.type, value: address })) };
    }
    if (name === `dns-version.${domain}`) {
      return {
        responseCode: 0,
        answers: question.type === DNS_TYPES.TXT ? [{ type: DNS_TYPES.TXT, value: "1.1.0" }] : [],
      };
    }

    if (question.type === DNS_TYPES.PTR) {
      const address = ipv4FromReverse(name) ?? ipv6FromReverse(name);
      if (address !== undefined) {
        const targets = this.reverseTargets(address);
        if (targets.length > 0) return { responseCode: 0, answers: targets.map((value) => ({ type: DNS_TYPES.PTR, value })) };
      }
    }

    const podSuffix = `.pod.${domain}`;
    if (name.endsWith(podSuffix) && this.options.podMode !== undefined && this.options.podMode !== "disabled") {
      const labels = name.slice(0, -podSuffix.length).split(".");
      const [encoded, namespace] = labels;
      if (labels.length !== 2 || encoded === undefined || namespace === undefined) return { responseCode: 3, answers: [] };
      const address = encoded.split("-").length === 4 && !encoded.includes("--")
        ? encoded.replaceAll("-", ".") : encoded.replaceAll("-", ":");
      const key = addressKey(address);
      const exists = key !== undefined && (this.options.podMode === "insecure" ? this.namespaces.has("/" + namespace) :
        this.podAddressCounts.has(`${namespace}/${key}`));
      if (!exists) return { responseCode: 3, answers: [] };
      const type = isIP(address) === 4 ? DNS_TYPES.A : DNS_TYPES.AAAA;
      return { responseCode: 0, answers: question.type === type ? [{ type, value: address }] : [] };
    }

    const srv = /^_([^.]*)\._(tcp|udp|sctp)\.(.+)$/.exec(name);
    if (srv !== null) {
      const parsedService = this.serviceNameFromFqdn(srv[3]!);
      const parsedEndpoint = this.endpointFromFqdn(srv[3]!);
      if (parsedService !== undefined || parsedEndpoint !== undefined) {
        const service = this.services.get(`${(parsedService ?? parsedEndpoint)!.namespace}/${parsedService?.name ?? parsedEndpoint?.service}`);
        if (service === undefined) return { responseCode: 3, answers: [] };
        const result = this.serviceSrvAnswers(service, srv[1]!, srv[2]!, parsedEndpoint?.hostname);
        return question.type === DNS_TYPES.SRV
          ? { responseCode: result.answers.length === 0 ? 3 : 0, ...result }
          : { responseCode: result.answers.length === 0 ? 3 : 0, answers: [] };
      }
    }

    const parsedService = this.serviceNameFromFqdn(name);
    if (parsedService !== undefined) {
      const service = this.services.get(`${parsedService.namespace}/${parsedService.name}`);
      if (service === undefined) return { responseCode: 3, answers: [] };
      if (record(service.spec)?.clusterIP === "None" && this.serviceEndpoints(service).length === 0) return { responseCode: 3, answers: [] };
      return { responseCode: 0, answers: this.serviceAddressAnswers(service, question.type) };
    }

    const endpoint = this.endpointFromFqdn(name);
    if (endpoint !== undefined) {
      const service = this.services.get(`${endpoint.namespace}/${endpoint.service}`);
      if (service === undefined || record(service.spec)?.type === "ExternalName") return { responseCode: 3, answers: [] };
      if (!this.serviceEndpoints(service).some((item) => item.hostname === endpoint.hostname)) {
        return { responseCode: 3, answers: [] };
      }
      return { responseCode: 0, answers: this.endpointHostnameAnswers(service, endpoint.hostname, question.type) };
    }

    if (name === domain || name.endsWith(`.${domain}`)) return { responseCode: 3, answers: [] };
    return undefined;
  }

  private podAddresses(pod: KubernetesObject): string[] {
    const status = record(pod.status) ?? {};
    return [...new Set([stringValue(status.podIP), ...records(status.podIPs).map((entry) => stringValue(entry.ip))]
      .filter((ip): ip is string => ip !== undefined && isIP(ip) !== 0))];
  }

  private updateEndpointSliceIndex(key: string, previous: KubernetesObject | undefined, next: KubernetesObject | undefined): void {
    const previousService = previous === undefined ? undefined : endpointSliceServiceKey(previous);
    if (previousService !== undefined) {
      const slices = this.endpointSlicesByService.get(previousService);
      slices?.delete(key);
      if (slices?.size === 0) this.endpointSlicesByService.delete(previousService);
    }
    const nextService = next === undefined ? undefined : endpointSliceServiceKey(next);
    if (nextService !== undefined && next !== undefined) {
      const slices = this.endpointSlicesByService.get(nextService) ?? new Map<string, KubernetesObject>();
      slices.set(key, next);
      this.endpointSlicesByService.set(nextService, slices);
    }
  }

  private updatePodAddressIndex(previous: KubernetesObject | undefined, next: KubernetesObject | undefined): void {
    const adjust = (pod: KubernetesObject | undefined, delta: number): void => {
      const namespace = pod?.metadata.namespace;
      if (pod === undefined || namespace === undefined) return;
      const keys = new Set(this.podAddresses(pod).flatMap((address) => {
        const key = addressKey(address);
        return key === undefined ? [] : [`${namespace}/${key}`];
      }));
      for (const key of keys) {
        const count = (this.podAddressCounts.get(key) ?? 0) + delta;
        if (count > 0) this.podAddressCounts.set(key, count);
        else this.podAddressCounts.delete(key);
      }
    };
    adjust(previous, -1);
    adjust(next, 1);
  }

  private serviceEndpoints(service: KubernetesObject): Array<{ address: string; hostname: string; slice: KubernetesObject }> {
    const namespace = service.metadata.namespace, name = service.metadata.name;
    if (namespace === undefined || name === undefined) return [];
    const endpoints: Array<{ address: string; hostname: string; slice: KubernetesObject }> = [];
    for (const slice of this.endpointSlicesByService.get(`${namespace}/${name}`)?.values() ?? []) {
      const addressFamily = slice.addressType === "IPv4" ? 4 : slice.addressType === "IPv6" ? 6 : 0;
      if (addressFamily === 0) continue;
      for (const endpoint of records(slice.endpoints)) {
        const conditions = record(endpoint.conditions) ?? {};
        if (conditions.ready === false) continue;
        if (!Array.isArray(endpoint.addresses)) continue;
        for (const address of endpoint.addresses) {
          if (typeof address !== "string" || isIP(address) !== addressFamily) continue;
          endpoints.push({ address, hostname: endpointHostname(endpoint, address, this.options.endpointPodNames === true), slice });
        }
      }
    }
    return endpoints;
  }

  private reverseTargets(address: string): string[] {
    if (this.reverseIndex === undefined) {
      const index = new Map<string, Set<string>>();
      const add = (ip: string, target: string): void => {
        const key = addressKey(ip);
        if (key === undefined) return;
        const targets = index.get(key) ?? new Set<string>();
        targets.add(target);
        index.set(key, targets);
      };
      for (const service of this.services.values()) {
        const namespace = service.metadata.namespace, name = service.metadata.name;
        if (namespace === undefined || name === undefined) continue;
        const spec = record(service.spec) ?? {};
        const fqdn = `${name}.${namespace}.svc.${this.clusterDomain}`;
        const ips = [stringValue(spec.clusterIP), ...(Array.isArray(spec.clusterIPs) ? spec.clusterIPs.filter((ip): ip is string => typeof ip === "string") : [])];
        for (const ip of ips) if (ip !== undefined) add(ip, fqdn);
      }
      const serviceAddresses = new Set(index.keys());
      for (const service of this.services.values()) {
        const namespace = service.metadata.namespace, name = service.metadata.name;
        if (namespace === undefined || name === undefined) continue;
        const fqdn = `${name}.${namespace}.svc.${this.clusterDomain}`;
        for (const endpoint of this.serviceEndpoints(service)) {
          const key = addressKey(endpoint.address);
          if (key !== undefined && !serviceAddresses.has(key)) add(endpoint.address, `${endpoint.hostname}.${fqdn}`);
        }
      }
      this.reverseIndex = new Map([...index].map(([key, targets]) => [key, [...targets].sort()]));
    }
    return this.reverseIndex.get(addressKey(address) ?? "") ?? [];
  }

  private serviceNameFromFqdn(name: string): { name: string; namespace: string } | undefined {
    const suffix = `.svc.${this.clusterDomain}`;
    if (!name.endsWith(suffix)) return undefined;
    const labels = name.slice(0, -suffix.length).split(".");
    if (labels.length !== 2) return undefined;
    return { name: labels[0]!, namespace: labels[1]! };
  }

  private endpointFromFqdn(name: string): { hostname: string; service: string; namespace: string } | undefined {
    const suffix = `.svc.${this.clusterDomain}`;
    if (!name.endsWith(suffix)) return undefined;
    const labels = name.slice(0, -suffix.length).split(".");
    if (labels.length !== 3) return undefined;
    return { hostname: labels[0]!, service: labels[1]!, namespace: labels[2]! };
  }

  private serviceAddressAnswers(service: KubernetesObject, type: number): DnsAnswer[] {
    const namespace = stringValue(service.metadata.namespace);
    const serviceName = stringValue(service.metadata.name);
    if (namespace === undefined || serviceName === undefined) return [];
    const spec = record(service.spec) ?? {};
    const externalName = stringValue(spec.externalName);
    if (stringValue(spec.type) === "ExternalName" && externalName !== undefined) {
      return type === DNS_TYPES.A || type === DNS_TYPES.AAAA || type === DNS_TYPES.CNAME
        ? [{ type: DNS_TYPES.CNAME, value: externalName }]
        : [];
    }
    const clusterIp = stringValue(spec.clusterIP);
    if (clusterIp === "None") {
      return this.endpointAddresses(service, type);
    }
    const ips = [clusterIp, ...(Array.isArray(spec.clusterIPs) ? spec.clusterIPs.filter((value): value is string => typeof value === "string") : [])]
      .filter((ip): ip is string => ip !== undefined && ip !== "" && ip !== "None");
    const expectedFamily = type === DNS_TYPES.A ? 4 : type === DNS_TYPES.AAAA ? 6 : 0;
    if (expectedFamily === 0) return [];
    return [...new Set(ips)].flatMap((ip) => isIP(ip) === expectedFamily ? [{ type, value: ip }] : []);
  }

  private endpointAddresses(service: KubernetesObject, type: number): DnsAnswer[] {
    const family = type === DNS_TYPES.A ? 4 : type === DNS_TYPES.AAAA ? 6 : 0;
    if (family === 0) return [];
    const addresses = new Set(this.serviceEndpoints(service).filter((endpoint) => isIP(endpoint.address) === family)
      .map((endpoint) => endpoint.address));
    return [...addresses].map((address) => ({ type, value: address }));
  }

  private endpointHostnameAnswers(service: KubernetesObject, hostname: string, type: number): DnsAnswer[] {
    const namespace = stringValue(service.metadata.namespace);
    const serviceName = stringValue(service.metadata.name);
    if (namespace === undefined || serviceName === undefined) return [];
    const expectedFamily = type === DNS_TYPES.A ? 4 : type === DNS_TYPES.AAAA ? 6 : 0;
    if (expectedFamily === 0) return [];
    const addresses = new Set(this.serviceEndpoints(service).filter((endpoint) => endpoint.hostname === hostname &&
      isIP(endpoint.address) === expectedFamily).map((endpoint) => endpoint.address));
    return [...addresses].map((address) => ({ type, value: address }));
  }

  private serviceSrvAnswers(
    service: KubernetesObject, portName: string, protocolName: string, hostname?: string,
  ): { answers: DnsAnswer[]; additional: DnsAnswer[] } {
    const answers: DnsAnswer[] = [];
    const additional: DnsAnswer[] = [];
    const result = { answers, additional };
    const addresses = new Set<string>();
    const addAddress = (owner: string, type: number, value: string): void => {
      const key = `${owner}/${type}/${addressKey(value)!}`;
      if (addresses.has(key)) return;
      addresses.add(key);
      additional.push({ type, value, owner });
    };
    const namespace = stringValue(service.metadata.namespace);
    const serviceName = stringValue(service.metadata.name);
    if (namespace === undefined || serviceName === undefined) return result;
    const spec = record(service.spec) ?? {};
    if (spec.type === "ExternalName") return result;
    const servicePort = records(spec.ports).find((port) => {
      const protocol = (stringValue(port.protocol) ?? "TCP").toLowerCase();
      return stringValue(port.name) === portName && protocol === protocolName;
    });
    if (servicePort === undefined) return result;
    const port = typeof servicePort.port === "number" ? servicePort.port : Number(servicePort.port);
    if (!Number.isInteger(port) || port < 1 || port > 65_535) return result;
    const serviceFqdn = `${serviceName}.${namespace}.svc.${this.clusterDomain}`;
    if (hostname === undefined && stringValue(spec.clusterIP) !== "None") {
      for (const type of [DNS_TYPES.A, DNS_TYPES.AAAA]) {
        for (const answer of this.serviceAddressAnswers(service, type)) {
          if (typeof answer.value === "string") addAddress(serviceFqdn, type, answer.value);
        }
      }
      if (additional.length > 0) {
        answers.push({ type: DNS_TYPES.SRV, value: { port, target: serviceFqdn, weight: Math.max(1, Math.floor(100 / additional.length)) } });
      }
      return result;
    }
    const seen = new Set<string>();
    let count = 0;
    for (const endpoint of this.serviceEndpoints(service)) {
      if (hostname !== undefined && endpoint.hostname !== hostname) continue;
      const endpointPort = records(endpoint.slice.ports).find((entry) =>
        stringValue(entry.name) === portName && (stringValue(entry.protocol) ?? "TCP").toLowerCase() === protocolName);
      if (typeof endpointPort?.port !== "number" || !Number.isInteger(endpointPort.port) || endpointPort.port < 1 || endpointPort.port > 65_535) continue;
      count += 1;
      const target = `${endpoint.hostname}.${serviceFqdn}`;
      addAddress(target, isIP(endpoint.address) === 4 ? DNS_TYPES.A : DNS_TYPES.AAAA, endpoint.address);
      const key = endpoint.hostname + "/" + endpointPort.port;
      if (seen.has(key)) continue;
      seen.add(key);
      answers.push({ type: DNS_TYPES.SRV, value: { port: endpointPort.port, target } });
    }
    const weight = Math.max(1, Math.floor(100 / Math.max(1, count)));
    for (const answer of answers) {
      if (typeof answer.value !== "string" && "port" in answer.value) answer.value.weight = weight;
    }
    return result;
  }

  private localResponse(packet: Buffer, question: DnsQuestion, lookup: DnsLookup, overTcp: boolean): Buffer {
    const questionBytes = packet.subarray(12, question.end);
    const answerPackets = lookup.answers.map(encodeAnswer);
    const opt = encodeOptRecord(udpPayloadSize(packet));
    const inZone = question.name === this.clusterDomain || question.name.endsWith("." + this.clusterDomain);
    let authority = inZone && (lookup.responseCode === 3 || (lookup.responseCode === 0 && answerPackets.length === 0))
      ? [encodeAnswer({ type: DNS_TYPES.SOA, value: { zone: this.clusterDomain, serial: this.serial }, owner: this.clusterDomain })] : [];
    let additional = (lookup.additional ?? []).map(encodeAnswer);
    if (question.name === this.clusterDomain && question.type === DNS_TYPES.NS && answerPackets.length > 0) {
      additional = this.options.bindAddresses.map((address) => encodeAnswer({ type: isIP(address) === 4 ? DNS_TYPES.A : DNS_TYPES.AAAA,
        value: address, owner: "ns.dns." + this.clusterDomain }));
    }
    const limit = overTcp ? 65_535 : opt === undefined ? 512 : udpPayloadSize(packet) ?? 512;
    const size = (records: Buffer[]): number => records.reduce((total, entry) => total + entry.length, 0);
    const baseSize = 12 + questionBytes.length + (opt?.length ?? 0);
    const answerSize = size(answerPackets);
    if (baseSize + answerSize + size(authority) + size(additional) > limit) {
      additional = [];
    }
    if (baseSize + answerSize + size(authority) <= limit) {
      return this.responsePacket(packet, questionBytes, answerPackets, opt, lookup.responseCode, false, authority, additional);
    }
    if (baseSize + size(authority) > limit) authority = [];
    let used = baseSize + size(authority);
    if (used > limit) return this.errorResponse(packet, 1);
    const selected: Buffer[] = [];
    for (const answer of answerPackets) {
      if (used + answer.length > limit) break;
      selected.push(answer);
      used += answer.length;
    }
    return this.responsePacket(packet, questionBytes, selected, opt, lookup.responseCode, true, authority);
  }

  private responsePacket(
    packet: Buffer,
    question: Buffer,
    answers: Buffer[],
    opt: Buffer | undefined,
    responseCode: number,
    truncated: boolean,
    authority: Buffer[] = [],
    additional: Buffer[] = [],
  ): Buffer {
    const response = Buffer.alloc(12);
    response.writeUInt16BE(packet.readUInt16BE(0), 0);
    const queryFlags = packet.readUInt16BE(2);
    const flags = 0x8000 | (queryFlags & 0x0100) | 0x0400 | 0x0080 | (truncated ? 0x0200 : 0) | responseCode;
    response.writeUInt16BE(flags, 2);
    response.writeUInt16BE(1, 4);
    response.writeUInt16BE(answers.length, 6);
    response.writeUInt16BE(authority.length, 8);
    response.writeUInt16BE(additional.length + (opt === undefined ? 0 : 1), 10);
    return Buffer.concat([response, question, ...answers, ...authority, ...additional, ...(opt === undefined ? [] : [opt])]);
  }

  private errorResponse(packet: Buffer, responseCode: number): Buffer {
    const response = Buffer.alloc(12);
    response.writeUInt16BE(packet.readUInt16BE(0), 0);
    response.writeUInt16BE(0x8000 | (packet.readUInt16BE(2) & 0x7900) | responseCode, 2);
    return response;
  }

  private async forward(packet: Buffer, overTcp: boolean, configured?: ResolverAddress[]): Promise<Buffer> {
    // Each exchange holds a socket until the upstream answers or times out.
    if (this.activeForwards >= MAX_CONCURRENT_FORWARDS) {
      return this.localResponse(packet, readQuestion(packet), { answers: [], responseCode: 5 }, overTcp);
    }
    this.activeForwards += 1;
    try {
      // The client knows its own query ID, so a fresh one keeps it from
      // spoofing upstream answers into the shared cache.
      const query = Buffer.from(packet);
      query.writeUInt16BE(randomInt(65_536), 0);
      const response = Buffer.from(await this.exchange(query, overTcp, configured));
      response.writeUInt16BE(packet.readUInt16BE(0), 0);
      return response;
    } finally {
      this.activeForwards -= 1;
    }
  }

  private async exchange(packet: Buffer, overTcp: boolean, configured?: ResolverAddress[]): Promise<Buffer> {
    const dnsService = this.services.get("kube-system/kube-dns");
    const dnsSpec = record(dnsService?.spec) ?? {};
    const clusterIps = new Set([
      stringValue(dnsSpec.clusterIP),
      ...(Array.isArray(dnsSpec.clusterIPs) ? dnsSpec.clusterIPs.filter((ip): ip is string => typeof ip === "string") : []),
    ]);
    const localAddresses = new Set([...this.options.bindAddresses, ...clusterIps].flatMap((address) => {
      const key = address === undefined ? undefined : addressKey(address);
      return key === undefined ? [] : [key];
    }));
    const resolvers = this.upstreamPool.order((configured ?? resolverAddresses(this.resolverFile)).filter((resolver) =>
      !localAddresses.has(addressKey(resolver.address) ?? "")));
    const generation = this.upstreamPool.generation;
    const deadline = performance.now() + 5_000;
    let truncated: Buffer | undefined;
    for (const resolver of resolvers) {
      const remaining = Math.ceil(deadline - performance.now());
      if (remaining <= 0) break;
      try {
        let response = overTcp
          ? await this.forwardTcp(packet, resolver.address, resolver.port, Math.min(2_000, remaining))
          : await this.forwardUdp(packet, resolver, Math.min(2_000, remaining));
        if (!matchesResponse(packet, response)) throw new Error("upstream DNS response does not match the query");
        const flags = response.readUInt16BE(2);
        if ((flags & 15) === 2 || (flags & 15) === 5) {
          this.upstreamPool.succeeded(resolver, generation);
          continue;
        }
        if (!overTcp && (flags & 0x0200) !== 0) {
          truncated = response;
          const tcpRemaining = Math.ceil(deadline - performance.now());
          if (tcpRemaining <= 0) break;
          response = await this.forwardTcp(packet, resolver.address, resolver.port, Math.min(2_000, tcpRemaining));
          if (!matchesResponse(packet, response)) throw new Error("upstream DNS response does not match the query");
          if ([2, 5].includes(response.readUInt16BE(2) & 15)) {
            this.upstreamPool.succeeded(resolver, generation);
            continue;
          }
        }
        this.upstreamPool.succeeded(resolver, generation);
        return overTcp ? response : fitForwardedUdpResponse(packet, response);
      } catch {
        this.upstreamPool.failed(resolver, generation);
        continue;
      }
    }
    if (truncated !== undefined && !overTcp) return fitForwardedUdpResponse(packet, truncated);
    return this.localResponse(packet, readQuestion(packet), { answers: [], responseCode: 2 }, overTcp);
  }

  private forwardUdp(packet: Buffer, resolver: ResolverAddress, timeoutMs = 2_000): Promise<Buffer> {
    return new Promise((resolvePromise, reject) => {
      const socket = resolver.family === 6
        ? createSocket({ type: "udp6", ipv6Only: true })
        : createSocket("udp4");
      let finished = false;
      const timeout = setTimeout(() => finish(new Error("upstream DNS request timed out")), timeoutMs);
      const finish = (error?: Error, response?: Buffer): void => {
        if (finished) return;
        finished = true;
        clearTimeout(timeout);
        socket.removeAllListeners();
        try { socket.close(); } catch {}
        if (error !== undefined) reject(error);
        else if (response !== undefined) resolvePromise(response);
        else reject(new Error("upstream DNS returned an empty response"));
      };
      socket.once("error", (error) => finish(error));
      // Stray and spoofed datagrams must not end the wait for the real answer.
      socket.on("message", (message) => { if (matchesResponse(packet, message)) finish(undefined, message); });
      socket.connect(resolver.port ?? 53, resolver.address, () => {
        if (finished) return;
        socket.send(packet, (error) => { if (error !== null) finish(error); });
      });
    });
  }

  private forwardTcp(packet: Buffer, resolverAddress: string, port = 53, timeoutMs = 2_000): Promise<Buffer> {
    return new Promise((resolvePromise, reject) => {
      const socket = createConnection({ host: resolverAddress, port });
      let response = Buffer.alloc(0);
      let expectedLength: number | undefined;
      let finished = false;
      const timer = setTimeout(() => finish(new Error("upstream DNS TCP request timed out")), timeoutMs);
      const finish = (error?: Error, value?: Buffer): void => {
        if (finished) return;
        finished = true;
        clearTimeout(timer);
        socket.destroy();
        if (error !== undefined) reject(error);
        else if (value !== undefined) resolvePromise(value);
        else reject(new Error("upstream DNS TCP returned an empty response"));
      };
      socket.once("error", (error) => finish(error));
      socket.once("connect", () => {
        const frame = Buffer.alloc(2 + packet.byteLength);
        frame.writeUInt16BE(packet.byteLength, 0);
        packet.copy(frame, 2);
        socket.write(frame);
      });
      socket.on("data", (chunk) => {
        response = Buffer.concat([response, Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)]);
        if (expectedLength === undefined && response.byteLength >= 2) expectedLength = response.readUInt16BE(0);
        if (expectedLength !== undefined && response.byteLength >= expectedLength + 2) {
          finish(undefined, response.subarray(2, expectedLength + 2));
        }
      });
    });
  }

  private handleTcpConnection(socket: TcpSocket): void {
    socket.on("error", () => undefined);
    const address = socket.remoteAddress ?? "";
    const held = this.tcpClientsPerAddress.get(address) ?? 0;
    if (this.tcpClients.size >= MAX_TCP_CLIENTS || held >= MAX_TCP_CLIENTS_PER_ADDRESS) {
      socket.destroy();
      return;
    }
    this.tcpClients.add(socket);
    this.tcpClientsPerAddress.set(address, held + 1);
    // The deadline covers a whole exchange. Neither a query sent byte by byte
    // nor a client that never reads its answers can hold the connection.
    const deadline = setTimeout(() => socket.destroy(), TCP_IDLE_MS);
    socket.once("close", () => {
      clearTimeout(deadline);
      this.tcpClients.delete(socket);
      const remaining = this.tcpClientsPerAddress.get(address)! - 1;
      if (remaining === 0) this.tcpClientsPerAddress.delete(address);
      else this.tcpClientsPerAddress.set(address, remaining);
    });
    let buffer = Buffer.alloc(0);
    const answerQueries = async (): Promise<void> => {
      while (!socket.destroyed && buffer.byteLength >= 2) {
        const length = buffer.readUInt16BE(0);
        if (buffer.byteLength < length + 2) break;
        const packet = buffer.subarray(2, length + 2);
        buffer = buffer.subarray(length + 2);
        const response = await this.handleMessage(packet, true, address);
        // Empty and unanswerable messages would otherwise renew the deadline.
        if (response === undefined) { socket.destroy(); return; }
        const frame = Buffer.alloc(2 + response.byteLength);
        frame.writeUInt16BE(response.byteLength, 0);
        response.copy(frame, 2);
        await new Promise<void>((resolvePromise, reject) => {
          socket.write(frame, (error) => { if (error) reject(error); else resolvePromise(); });
        });
        deadline.refresh();
      }
      socket.resume();
    };
    socket.on("data", (chunk: Buffer) => {
      // Reading stops while a query is answered, which bounds pipelined queries.
      socket.pause();
      buffer = Buffer.concat([buffer, chunk]);
      answerQueries().catch(() => socket.destroy());
    });
  }
}
