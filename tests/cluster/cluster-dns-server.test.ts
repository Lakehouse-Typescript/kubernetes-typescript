import assert from "node:assert/strict";
import { createSocket } from "node:dgram";
import { Resolver } from "node:dns/promises";
import { createConnection, createServer } from "node:net";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { ClusterDnsServer } from "../../src/node/cluster-dns-server.js";
import { DnsClientAccess } from "../../src/node/dns-client-access.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { ipv6Bytes } from "../../src/node/ip-address.js";

function dnsApi(resources: Record<string, KubernetesObject[]>): KubernetesApiClient {
  return {
    async list(path: string) {
      const resource = new URL(path, "http://localhost").pathname.split("/").at(-1)!;
      return { items: resources[resource] ?? [] };
    },
  } as unknown as KubernetesApiClient;
}

function pod(name: string, ip: string, hostNetwork = false): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default" },
    spec: { hostNetwork }, status: { podIP: ip },
  };
}

test("DNS access follows Pod addresses and excludes host network Pods", () => {
  const access = new DnsClientAccess(["2001:db8:abcd::/48", "192.0.2.128/25"]);
  access.replacePods([pod("one", "10.0.0.1"), pod("two", "10.0.0.1"), pod("host", "192.0.2.1", true)]);
  assert.equal(access.allows("::ffff:10.0.0.1"), true);
  assert.equal(access.allows("192.0.2.1"), false);
  assert.equal(access.allows("192.0.2.128"), true);
  assert.equal(access.allows("192.0.2.127"), false);
  assert.equal(access.allows("2001:db8:abcd::1234"), true);
  assert.equal(access.allows("2001:db8:abce::1"), false);
  access.removePod("default/one");
  assert.equal(access.allows("10.0.0.1"), true);
  access.updatePod(pod("two", "10.0.0.2"));
  assert.equal(access.allows("10.0.0.1"), false);
  assert.equal(access.allows("10.0.0.2"), true);
  access.replacePods([]);
  assert.equal(access.allows("10.0.0.2"), false);
  assert.equal(access.allows(undefined), false);
  assert.throws(() => new DnsClientAccess(["10.0.0.0/33"]));
  assert.throws(() => new DnsClientAccess(["invalid"]));
});

test("DNS retains the last complete Service cache across inconsistent pages", async () => {
  let version = "1";
  const service = (name: string) => ({ apiVersion: "v1", kind: "Service", metadata: { name, namespace: "default" } });
  const api = {
    async list(request: string) {
      const { searchParams } = new URL(request, "http://localhost");
      assert.equal(searchParams.get("limit"), "500");
      if (version === "1") return { metadata: { resourceVersion: version }, items: [service("old")] };
      if (!searchParams.has("continue")) return {
        metadata: { resourceVersion: version, continue: "next" }, items: [service("first")],
      };
      return { metadata: { resourceVersion: "3" }, items: [service("last")] };
    },
  } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  try {
    await server.initializeServiceCache();
    version = "2";
    await assert.rejects(server.initializeServiceCache(), /resource version/);
    assert.deepEqual(server.serviceSnapshot(), [service("old")]);
    version = "3";
    await server.initializeServiceCache();
    assert.deepEqual(server.serviceSnapshot(), [service("first"), service("last")]);
  } finally { server.close(); }
});

test("DNS watches the initialized snapshot once and relists after expiration and restart", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const versions: string[] = [];
  let lists = 0;
  const api = {
    async list() {
      const version = String(++lists);
      return { metadata: { resourceVersion: version }, items: [
        { apiVersion: "v1", kind: "Service", metadata: { name: "service-" + version, namespace: "default" } },
      ] };
    },
    async *watch(_path: string, query: Record<string, string>, signal: AbortSignal) {
      versions.push(query.resourceVersion!);
      if (versions.length === 1) throw new KubernetesApiError(410, "Expired", "expired");
      yield { type: "BOOKMARK", object: { metadata: { resourceVersion: "10" } } };
      await new Promise<void>(resolve => signal.addEventListener("abort", () => resolve(), { once: true }));
    },
  } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const turn = () => new Promise<void>(resolve => setImmediate(resolve));
  const stop = new AbortController();
  await server.initializeServiceCache();
  const running = server.runServiceCache(stop.signal);
  try {
    await turn();
    assert.deepEqual(versions, ["1"]);
    context.mock.timers.tick(1_000);
    await turn();
    assert.deepEqual(versions, ["1", "2"]);
    assert.deepEqual(server.serviceSnapshot().map(item => item.metadata.name), ["service-2"]);
  } finally { stop.abort(); await running; }
  const restart = new AbortController();
  const restarted = server.runServiceCache(restart.signal);
  try {
    await turn();
    assert.deepEqual(versions, ["1", "2", "3"]);
    assert.equal(lists, 3);
  } finally { restart.abort(); await restarted; server.close(); }
});

test("DNS replaces Pod addresses only after all pages succeed and keeps only DNS fields", async () => {
  const path = "/api/v1/pods";
  let attempts = 0;
  const api = {
    async list(request: string) {
      const query = new URL(request, "http://localhost").searchParams;
      assert.equal(query.get("limit"), "500");
      if (!query.has("continue")) {
        attempts++;
        if (attempts === 1) return { metadata: { resourceVersion: "1" }, items: [pod("old", "10.0.0.1")] };
        const next = pod("new", "10.0.0.2");
        next.metadata.annotations = { description: "large payload" };
        next.spec = { containers: [{ name: "app" }] };
        next.status = { ...next.status, podIPs: [{ ip: "2001:db8::2" }], containerStatuses: [{ name: "app" }] };
        return { metadata: { resourceVersion: String(attempts), continue: "more" }, items: [next] };
      }
      assert.equal(query.get("continue"), "more");
      if (attempts < 4) throw new KubernetesApiError(410, "Expired", "expired");
      return { metadata: { resourceVersion: "4" }, items: [pod("host", "10.0.0.3", true)] };
    },
  } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], podMode: "verified" });
  const internal = server as unknown as {
    refreshCache(path: string, cache: Map<string, KubernetesObject>): Promise<string>;
    pods: Map<string, KubernetesObject>;
    clientAccess: DnsClientAccess;
    lookup(question: { name: string; type: number }): { responseCode: number };
  };
  const refresh = () => internal.refreshCache(path, internal.pods);
  const lookup = (ip: string) => internal.lookup({ name: ip + ".default.pod.cluster.local", type: 1 }).responseCode;
  try {
    assert.equal(await refresh(), "1");
    await assert.rejects(refresh(), { statusCode: 410 });
    assert.equal(attempts, 3);
    assert.deepEqual([...internal.pods.keys()], ["default/old"]);
    assert.equal(lookup("10-0-0-1"), 0);
    assert.equal(lookup("10-0-0-2"), 3);
    assert.equal(await refresh(), "4");
    assert.equal(lookup("10-0-0-1"), 3);
    assert.equal(lookup("10-0-0-2"), 0);
    assert.equal(internal.clientAccess.allows("10.0.0.1"), false);
    assert.equal(internal.clientAccess.allows("2001:db8::2"), true);
    assert.equal(internal.clientAccess.allows("10.0.0.3"), false);
    const cached = internal.pods.get("default/new");
    assert.ok(cached);
    assert.equal(cached.metadata.annotations, undefined);
    assert.equal(cached.spec?.containers, undefined);
    assert.equal(cached.status?.containerStatuses, undefined);
  } finally { server.close(); }
});

test("DNS watches update and remove cached resources and refresh forwarding configuration", async () => {
  const paths = ["/api/v1/services", "/apis/discovery.k8s.io/v1/endpointslices", "/api/v1/pods", "/api/v1/namespaces"];
  const initial = new Map<string, KubernetesObject>([
    [paths[0]!, { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" }, spec: { clusterIP: "10.0.0.1" } }],
    [paths[1]!, { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: { name: "slice", namespace: "default", labels: { "kubernetes.io/service-name": "web" } } }],
    [paths[2]!, pod("web", "10.1.0.1")],
    [paths[3]!, { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } }],
  ]);
  let processed = 0, ready!: () => void;
  const allProcessed = new Promise<void>((resolve) => { ready = resolve; });
  let config: "valid" | "missing" | "invalid" = "valid";
  const api = {
    async list(path: string) {
      const resource = initial.get(new URL(path, "http://localhost").pathname);
      assert.ok(resource);
      return { metadata: { resourceVersion: "7" }, items: [resource] };
    },
    async get() {
      if (config === "missing") throw new KubernetesApiError(404, "NotFound", "missing");
      return { data: config === "valid" ? { stubDomains: '{"example.test":["192.0.2.1"]}' } : { stubDomains: "invalid" } };
    },
    async *watch(path: string, query: Record<string, string>, signal: AbortSignal) {
      assert.equal(query.resourceVersion, "7");
      const object = initial.get(path)!;
      const temporary = { ...object, metadata: { ...object.metadata, name: "temporary" } };
      yield { type: "BOOKMARK", object: {} };
      yield { type: "ADDED", object: temporary };
      yield { type: "MODIFIED", object: { ...object, metadata: { ...object.metadata, labels: { ...object.metadata.labels, updated: "yes" } } } };
      yield { type: "DELETED", object: temporary };
      if (++processed === paths.length) ready();
      await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
    },
  } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], podMode: "insecure", forwardConfigMap: "system/dns" });
  const internal = server as unknown as { refreshForwardConfig(): Promise<void>; forwardConfig: { stubDomains: Array<{ domain: string }> };
    clientAccess: DnsClientAccess; endpointSlicesByService: Map<string, unknown>; pods: Map<string, KubernetesObject> };
  const stop = new AbortController();
  const running = server.run(stop.signal);
  try {
    await allProcessed;
    assert.equal(server.serviceSnapshot()[0]?.metadata.labels?.updated, "yes");
    assert.equal(server.serviceSnapshot().length, 1);
    assert.equal(internal.clientAccess.allows("10.1.0.1"), true);
    assert.deepEqual([...internal.pods.keys()], ["default/web"]);
    assert.equal(internal.pods.get("default/web")?.metadata.labels, undefined);
    assert.equal(internal.endpointSlicesByService.has("default/web"), true);
    await internal.refreshForwardConfig();
    assert.equal(internal.forwardConfig.stubDomains[0]?.domain, "example.test");
    await internal.refreshForwardConfig();
    assert.equal(internal.forwardConfig.stubDomains[0]?.domain, "example.test");
    config = "missing";
    await internal.refreshForwardConfig();
    assert.deepEqual(internal.forwardConfig.stubDomains, []);
    config = "invalid";
    await assert.rejects(internal.refreshForwardConfig(), /stubDomains/);
  } finally {
    stop.abort();
    await running;
    server.close();
  }
});

function query(): Buffer {
  return Buffer.from("123401000001000000000000076578616d706c6503636f6d0000010001", "hex");
}

function namedQuery(name: string, type = 1): Buffer {
  const labels = name.replace(/\.$/, "").split(".").map((label) => Buffer.concat([Buffer.from([label.length]), Buffer.from(label)]));
  return Buffer.concat([Buffer.from("123401000001000000000000", "hex"), ...labels, Buffer.from([0, type >> 8, type & 0xff, 0, 1])]);
}

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function udpQuery(port: number, source: string, packet = query()): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const socket = createSocket("udp4");
    const timeout = setTimeout(() => { socket.close(); reject(new Error("DNS request timed out")); }, 2_000);
    socket.once("error", (error) => { clearTimeout(timeout); socket.close(); reject(error); });
    socket.once("message", (message) => { clearTimeout(timeout); socket.close(); resolve(message); });
    socket.bind(0, source, () => socket.send(packet, port, "127.0.0.1"));
  });
}

function tcpQuery(port: number, source: string, packet = query()): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const socket = createConnection({ host: "127.0.0.1", port, localAddress: source });
    const frame = Buffer.alloc(packet.length + 2);
    frame.writeUInt16BE(packet.length);
    packet.copy(frame, 2);
    const timeout = setTimeout(() => { socket.destroy(); reject(new Error("DNS request timed out")); }, 2_000);
    let data = Buffer.alloc(0);
    socket.once("connect", () => socket.write(frame));
    socket.once("error", (error) => { clearTimeout(timeout); reject(error); });
    socket.on("data", (chunk) => {
      data = Buffer.concat([data, chunk]);
      if (data.length >= 2 && data.length >= data.readUInt16BE(0) + 2) {
        clearTimeout(timeout);
        socket.destroy();
        resolve(data.subarray(2));
      }
    });
  });
}

test("DNS query parsing returns format and unsupported-class errors", async () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const internal = server as unknown as {
    handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined>;
  };
  try {
    assert.equal(await internal.handleMessage(Buffer.from([0xab]), false, "127.0.0.1"), undefined);

    const noQuestion = Buffer.alloc(12);
    noQuestion.writeUInt16BE(0x4321, 0);
    noQuestion.writeUInt16BE(0x0100, 2);
    const malformed = await internal.handleMessage(noQuestion, false, "127.0.0.1");
    assert.ok(malformed);
    assert.equal(malformed.readUInt16BE(0), 0x4321);
    assert.equal(malformed.readUInt16BE(2) & 15, 1);

    const unsupportedClass = query();
    unsupportedClass.writeUInt16BE(3, unsupportedClass.byteLength - 2);
    const rejected = await internal.handleMessage(unsupportedClass, false, "127.0.0.1");
    assert.ok(rejected);
    assert.equal(rejected.readUInt16BE(2) & 15, 4);

    const header = Buffer.alloc(12);
    header.writeUInt16BE(1, 4);
    const malformedPackets = [
      Buffer.concat([header, Buffer.from([0xc0])]),
      Buffer.concat([header, Buffer.from([0xc0, 0xff])]),
      Buffer.concat([header, Buffer.from([0x40])]),
      Buffer.concat([header, Buffer.from([3, 0x61])]),
      Buffer.concat([header, Buffer.from([1, 0x61])]),
      Buffer.concat([header, Buffer.from([0xc0, 0x0c, 0, 1, 0, 1])]),
      Buffer.concat([header, Buffer.from([0])]),
    ];
    for (const packet of malformedPackets) {
      const response = await internal.handleMessage(packet, true, undefined);
      assert.ok(response);
      assert.equal(response.readUInt16BE(2) & 15, 1);
    }
  } finally {
    server.close();
  }
});

test("local DNS lookups distinguish infrastructure, Service, Pod, and missing names", () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], podMode: "verified" });
  const internal = server as unknown as {
    lookup(question: { name: string; type: number }): { responseCode: number; answers: Array<{ type: number; value: unknown }> } | undefined;
    services: Map<string, KubernetesObject>;
    endpointSlicesByService: Map<string, Map<string, KubernetesObject>>;
    updatePodAddressIndex(previous: KubernetesObject | undefined, next: KubernetesObject | undefined): void;
  };
  const lookup = (name: string, type: number) => internal.lookup({ name, type });
  try {
    assert.equal(lookup("cluster.local", 6)?.answers.length, 1);
    assert.equal(lookup("cluster.local", 2)?.answers[0]?.value, "ns.dns.cluster.local");
    assert.deepEqual(lookup("ns.dns.cluster.local", 1)?.answers.map((answer) => answer.value), ["127.0.0.1"]);
    assert.equal(lookup("ns.dns.cluster.local", 28)?.answers.length, 0);
    assert.equal(lookup("dns-version.cluster.local", 16)?.answers[0]?.value, "1.1.0");

    internal.updatePodAddressIndex(undefined, pod("worker", "10.0.0.1"));
    assert.equal(lookup("10-0-0-1.default.pod.cluster.local", 1)?.responseCode, 0);
    assert.deepEqual(lookup("10-0-0-1.default.pod.cluster.local", 28)?.answers, []);
    assert.equal(lookup("10-0-0-1.extra.default.pod.cluster.local", 1)?.responseCode, 3);

    internal.services.set("default/web", { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
      spec: { clusterIP: "10.0.0.10", ports: [{ name: "http", port: 80 }] } });
    internal.services.set("default/db", { apiVersion: "v1", kind: "Service", metadata: { name: "db", namespace: "default" },
      spec: { clusterIP: "None" } });
    assert.equal(lookup("web.default.svc.cluster.local", 16)?.responseCode, 0);
    assert.deepEqual(lookup("web.default.svc.cluster.local", 16)?.answers, []);
    assert.equal(lookup("db.default.svc.cluster.local", 1)?.responseCode, 3);
    assert.equal(lookup("missing.default.svc.cluster.local", 1)?.responseCode, 3);
    assert.equal(lookup("_http._tcp.missing.default.svc.cluster.local", 33)?.responseCode, 3);
    assert.equal(lookup("_missing._tcp.web.default.svc.cluster.local", 1)?.responseCode, 3);
    assert.equal(lookup("_http._tcp.web.default.svc.cluster.local", 1)?.responseCode, 0);
    assert.deepEqual(lookup("_http._tcp.web.default.svc.cluster.local", 1)?.answers, []);
    assert.equal(lookup("missing.cluster.local", 1)?.responseCode, 3);
    assert.equal(lookup("outside.example.test", 1), undefined);

    internal.services.set("default/external", { apiVersion: "v1", kind: "Service",
      metadata: { name: "external", namespace: "default" }, spec: { type: "ExternalName", externalName: "example.test" } });
    assert.deepEqual(lookup("external.default.svc.cluster.local", 16), { responseCode: 0, answers: [] });

    internal.updatePodAddressIndex(undefined, pod("peer", "10.0.0.1"));
    internal.updatePodAddressIndex(pod("worker", "10.0.0.1"), undefined);
    assert.equal(lookup("10-0-0-1.default.pod.cluster.local", 1)?.responseCode, 0);
    internal.updatePodAddressIndex(pod("peer", "10.0.0.1"), undefined);
    assert.equal(lookup("10-0-0-1.default.pod.cluster.local", 1)?.responseCode, 3);
  } finally {
    server.close();
  }
});

test("large headless Service answers honor UDP size and EDNS while TCP returns every address", async () => {
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "db", namespace: "default" },
    spec: { clusterIP: "None" } };
  const slice: KubernetesObject = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "db-1", namespace: "default", labels: { "kubernetes.io/service-name": "db" } },
    addressType: "IPv4", endpoints: Array.from({ length: 50 }, (_, i) => ({ addresses: ["10.1.0." + (i + 1)], conditions: { ready: true } })) };
  const api = dnsApi({ services: [service], endpointslices: [slice] });
  const port = await freePort();
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], port });
  const header = Buffer.alloc(12);
  header.writeUInt16BE(0x1234, 0);
  header.writeUInt16BE(0x0100, 2);
  header.writeUInt16BE(1, 4);
  const name = Buffer.concat([..."db.default.svc.cluster.local".split(".").flatMap((label) => [Buffer.from([label.length]), Buffer.from(label)]), Buffer.from([0])]);
  const question = Buffer.concat([header, name, Buffer.from([0, 1, 0, 1])]);
  const edns = Buffer.from([0, 0, 41, 4, 208, 0, 0, 0, 0, 0, 0]);
  const withEdns = Buffer.concat([question, edns]);
  withEdns.writeUInt16BE(1, 10);
  await server.listen();
  try {
    await assert.rejects(server.listen(), /already listening/);
    const udp = await udpQuery(port, "127.0.0.1", question);
    assert.ok(udp.length <= 512);
    assert.ok((udp.readUInt16BE(2) & 0x0200) !== 0);
    assert.ok(udp.readUInt16BE(6) > 0 && udp.readUInt16BE(6) < 50);
    const extended = await udpQuery(port, "127.0.0.1", withEdns);
    assert.ok(extended.length <= 1232);
    assert.equal(extended.readUInt16BE(2) & 0x0200, 0);
    assert.equal(extended.readUInt16BE(6), 50);
    assert.equal(extended.readUInt16BE(10), 1);
    const tcp = await tcpQuery(port, "127.0.0.1", question);
    assert.equal(tcp.readUInt16BE(2) & 0x0200, 0);
    assert.equal(tcp.readUInt16BE(6), 50);
  } finally { server.close(); }
});

test("UDP and TCP forward only queries from allowed sources", async () => {
  const port = await freePort();
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], port, forwardClientCidrs: ["127.0.0.1/32"] });
  let forwarded = 0;
  const access = server as unknown as { forward(packet: Buffer, overTcp: boolean): Promise<Buffer> };
  access.forward = async (packet) => {
    forwarded += 1;
    const response = Buffer.from(packet);
    response.writeUInt16BE(0x8180, 2);
    return response;
  };
  await server.listen();
  try {
    for (const send of [udpQuery, tcpQuery]) {
      const allowed = await send(port, "127.0.0.1");
      const denied = await send(port, "127.0.0.2");
      assert.equal(allowed.readUInt16BE(2) & 15, 0);
      assert.equal(denied.readUInt16BE(2) & 15, 5);
    }
    assert.equal(forwarded, 2);
  } finally {
    server.close();
  }
});

test("reverse DNS and headless names follow ready endpoints across address families", async () => {
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "db", namespace: "default" },
    spec: { clusterIP: "None", ports: [{ name: "sql", port: 5432 }] } };
  const slice: KubernetesObject = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "db-1", namespace: "default", labels: { "kubernetes.io/service-name": "db" } },
    addressType: "IPv4", ports: [{ name: "sql", port: 5432 }], endpoints: [
      { hostname: "db-0", addresses: ["10.0.0.1"], conditions: { ready: true } },
      { addresses: ["10.0.0.2"], targetRef: { name: "other" }, conditions: { ready: true } },
      { hostname: "pending", addresses: ["10.0.0.3"], conditions: { ready: false } },
    ] };
  const ipv6: KubernetesObject = { ...slice, addressType: "IPv6", metadata: { ...slice.metadata, name: "db-2" },
    endpoints: [{ hostname: "db-0", addresses: ["2001:db8::1"], conditions: { ready: true } }] };
  const api = dnsApi({ services: [service], endpointslices: [slice, ipv6] });
  const port = await freePort();
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], port });
  await server.listen();
  try {
    const internals = server as unknown as {
      lookup(question: { name: string; type: number }): { responseCode: number; answers: Array<{ value: unknown }> } | undefined;
      handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined>;
    };
    const lookup = (name: string, type: number) => internals.lookup({ name, type });
    const reverse = [...(ipv6Bytes("2001:db8::1") ?? [])].map((byte) => byte.toString(16).padStart(2, "0")).join("").split("").reverse().join(".") + ".ip6.arpa";
    assert.deepEqual(lookup(reverse, 12)?.answers.map((answer) => answer.value), ["db-0.db.default.svc.cluster.local"]);
    const reversePacket = namedQuery(reverse, 12);
    const reverseResponse = await internals.handleMessage(reversePacket, false, undefined);
    const cachedReverseResponse = await internals.handleMessage(reversePacket, false, undefined);
    assert.ok(reverseResponse);
    assert.deepEqual(cachedReverseResponse, reverseResponse);
    assert.equal(reverseResponse.readUInt16BE(6), 1);
    assert.deepEqual(lookup("2.0.0.10.in-addr.arpa", 12)?.answers.map((answer) => answer.value), ["10-0-0-2.db.default.svc.cluster.local"]);
    assert.equal(lookup("10-0-0-2.db.default.svc.cluster.local", 1)?.answers.length, 1);
    assert.equal(lookup("other.db.default.svc.cluster.local", 1)?.responseCode, 3);
    assert.equal(lookup("pending.db.default.svc.cluster.local", 1)?.responseCode, 3);
    assert.equal(lookup("_sql._tcp.db.default.svc.cluster.local", 33)?.answers.length, 2);
  } finally { server.close(); }
});

test("Pod DNS modes verify namespace and dual-stack Pod addresses", async () => {
  const pods = [{ ...pod("worker", "10.0.0.1"), status: { podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }, { ip: "2001:db8::1" }] } }];
  const api = dnsApi({ pods, namespaces: [{ apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } }] });
  for (const mode of ["disabled", "verified", "insecure"] as const) {
    const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], port: await freePort(), podMode: mode });
    await server.listen();
    try {
      const internals = server as unknown as { lookup(question: { name: string; type: number }): { responseCode: number; answers: Array<{ value: unknown }> } };
      const lookup = (name: string, type: number) => internals.lookup({ name, type });
      assert.equal(lookup("10-0-0-1.default.pod.cluster.local", 1).responseCode, mode === "disabled" ? 3 : 0);
      assert.equal(lookup("2001-db8--1.default.pod.cluster.local", 28).responseCode, mode === "disabled" ? 3 : 0);
      assert.equal(lookup("10-0-0-2.default.pod.cluster.local", 1).responseCode, mode === "insecure" ? 0 : 3);
      assert.equal(lookup("10-0-0-1.missing.pod.cluster.local", 1).responseCode, 3);
    } finally { server.close(); }
  }
});

test("endpoint names and SRV records resolve for ClusterIP Services", async () => {
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { clusterIP: "10.0.0.10", ports: [{ name: "stream", protocol: "SCTP", port: 80 }] } };
  const slice: KubernetesObject = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    addressType: "IPv4", ports: [{ name: "stream", protocol: "SCTP", port: 8080 }],
    endpoints: [{ hostname: "web-0", addresses: ["10.1.0.1"], conditions: { ready: true } }] };
  const api = dnsApi({ services: [service], endpointslices: [slice] });
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], port: await freePort() });
  await server.listen();
  try {
    const internals = server as unknown as { lookup(question: { name: string; type: number }):
      { responseCode: number; answers: Array<{ value: unknown }> } };
    const lookup = (name: string, type: number) => internals.lookup({ name, type });
    assert.deepEqual(lookup("web-0.web.default.svc.cluster.local", 1).answers.map((answer) => answer.value), ["10.1.0.1"]);
    assert.deepEqual(lookup("_stream._sctp.web-0.web.default.svc.cluster.local", 33).answers.map((answer) => answer.value),
      [{ port: 8080, target: "web-0.web.default.svc.cluster.local", weight: 100 }]);
    assert.deepEqual(lookup("_stream._sctp.web.default.svc.cluster.local", 33).answers.map((answer) => answer.value),
      [{ port: 80, target: "web.default.svc.cluster.local", weight: 100 }]);
  } finally { server.close(); }
});

test("DNS ignores unusable EndpointSlice entries and validates SRV ports", () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], endpointPodNames: true });
  const internal = server as unknown as {
    endpointSlicesByService: Map<string, Map<string, KubernetesObject>>;
    serviceEndpoints(service: KubernetesObject): Array<{ address: string; hostname: string }>;
    reverseTargets(address: string): string[];
    serviceSrvAnswers(service: KubernetesObject, portName: string, protocolName: string, hostname?: string): {
      answers: Array<{ value: unknown }>;
      additional: Array<{ value: unknown }>;
    };
  };
  const service: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "db", namespace: "ns" },
    spec: { clusterIP: "None", ports: [{ name: "sql", port: "5432" }] } };
  const ignoredFamily: KubernetesObject = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "ignored", namespace: "ns" }, addressType: "FQDN",
    endpoints: [{ addresses: ["10.0.0.9"] }] };
  const slice: KubernetesObject = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "db-1", namespace: "ns" }, addressType: "IPv4", ports: [{ name: "sql", port: 5432 }],
    endpoints: [
      null as unknown as Record<string, unknown>,
      { addresses: "invalid" },
      { addresses: [null, "not-an-ip", "2001:db8::1"], conditions: { ready: true } },
      { addresses: ["10.0.0.1"], targetRef: { name: "db-0" } },
      { addresses: ["10.0.0.1"], targetRef: { name: "db-0" } },
      { addresses: ["10.0.0.2"], conditions: { ready: false } },
      { addresses: ["10.0.0.3"] },
    ] };
  const trailingIpv6Slice: KubernetesObject = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "edge-1", namespace: "ns" }, addressType: "IPv6", endpoints: [{ addresses: ["2001:db8::"] }] };
  internal.endpointSlicesByService.set("ns/db", new Map([["ignored", ignoredFamily], ["db-1", slice]]));
  internal.endpointSlicesByService.set("ns/edge", new Map([["edge-1", trailingIpv6Slice]]));
  try {
    const endpoints = internal.serviceEndpoints(service);
    assert.deepEqual(endpoints.map(({ address, hostname }) => [address, hostname]), [
      ["10.0.0.1", "db-0"], ["10.0.0.1", "db-0"], ["10.0.0.3", "10-0-0-3"],
    ]);
    const srv = internal.serviceSrvAnswers(service, "sql", "tcp");
    assert.deepEqual(srv.answers.map((answer) => answer.value), [
      { port: 5432, target: "db-0.db.ns.svc.cluster.local", weight: 33 },
      { port: 5432, target: "10-0-0-3.db.ns.svc.cluster.local", weight: 33 },
    ]);
    assert.equal(srv.additional.length, 2);
    assert.deepEqual(internal.serviceSrvAnswers(service, "sql", "tcp", "missing"), { answers: [], additional: [] });
    assert.deepEqual(internal.serviceSrvAnswers(service, "missing", "tcp"), { answers: [], additional: [] });
    assert.deepEqual(internal.serviceSrvAnswers({ ...service, spec: { type: "ExternalName", ports: [{ name: "sql", port: 5432 }] } },
      "sql", "tcp"), { answers: [], additional: [] });
    assert.deepEqual(internal.serviceSrvAnswers({ ...service, spec: { ports: [{ name: "sql", port: 65_536 }] } },
      "sql", "tcp"), { answers: [], additional: [] });
    const edgeService: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { name: "edge", namespace: "ns" },
      spec: { clusterIP: "None" } };
    assert.deepEqual(internal.serviceEndpoints(edgeService).map(({ address, hostname }) => [address, hostname]), [
      ["2001:db8::", "2001-db8--0"],
    ]);

    const invalidPortSlice = (port: unknown): KubernetesObject => ({ ...slice,
      metadata: { name: "db-invalid-port", namespace: "ns" },
      ports: [{ name: "sql", port }],
      endpoints: [{ hostname: "db-0", addresses: ["10.0.0.1"] }],
    });
    const invalidPortService = { ...service, spec: { clusterIP: "None" } };
    for (const port of [undefined, 0, 65_536, 5_432.5, "5432"]) {
      internal.endpointSlicesByService.set("ns/db", new Map([["invalid", invalidPortSlice(port)]]));
      assert.deepEqual(internal.serviceSrvAnswers(invalidPortService, "sql", "tcp"), { answers: [], additional: [] });
    }
    assert.deepEqual(internal.reverseTargets("not-an-ip"), []);
  } finally { server.close(); }
});

test("forwarding retries truncated UDP responses over TCP", async () => {
  const directory = await mkdtemp(join(tmpdir(), "dns-forward-"));
  const udp = createSocket("udp4");
  const tcp = createServer((socket) => socket.on("data", (frame) => {
    const response = Buffer.from(frame.subarray(2));
    response.writeUInt16BE(0x8180, 2);
    const result = Buffer.alloc(response.length + 2);
    result.writeUInt16BE(response.length); response.copy(result, 2); socket.end(result);
  }));
  await new Promise<void>((resolve) => tcp.listen(0, "127.0.0.1", resolve));
  const address = tcp.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve) => udp.bind(address.port, "127.0.0.1", resolve));
  udp.on("message", (packet, remote) => {
    const response = Buffer.from(packet); response.writeUInt16BE(0x8380, 2); udp.send(response, remote.port, remote.address);
  });
  try {
    const resolvConf = join(directory, "resolv.conf");
    await writeFile(resolvConf, "nameserver 127.0.0.1\n");
    const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
    const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.2"], resolvConf });
    const internals = server as unknown as { forward(packet: Buffer, tcp: boolean): Promise<Buffer>;
      forwardUdp(packet: Buffer, resolver: { address: string; family: number; port?: number }): Promise<Buffer>;
      forwardTcp(packet: Buffer, address: string, port?: number): Promise<Buffer> };
    const forwardUdp = internals.forwardUdp.bind(server), forwardTcp = internals.forwardTcp.bind(server);
    internals.forwardUdp = (packet, resolver) => forwardUdp(packet, { ...resolver, port: address.port });
    internals.forwardTcp = (packet, host) => forwardTcp(packet, host, address.port);
    const response = await internals.forward(query(), false);
    assert.equal(response.readUInt16BE(2), 0x8180);
  } finally {
    udp.close(); await new Promise<void>((resolve) => tcp.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("ExternalName chains return address records with the correct owner and TTL", async () => {
  const services: KubernetesObject[] = [
    { apiVersion: "v1", kind: "Service", metadata: { name: "external", namespace: "default" },
      spec: { type: "ExternalName", externalName: "www.example.org" } },
    { apiVersion: "v1", kind: "Service", metadata: { name: "alias", namespace: "default" },
      spec: { type: "ExternalName", externalName: "web.default.svc.cluster.local" } },
    { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
      spec: { clusterIP: "10.96.0.10" } },
  ];
  const api = dnsApi({ services });
  const port = await freePort();
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.2"], port, forwardClientCidrs: ["127.0.0.1/32"] });
  const internals = server as unknown as { forward(packet: Buffer): Promise<Buffer> };
  let forwarded = 0;
  internals.forward = async (packet) => {
    forwarded += 1;
    const type = packet.readUInt16BE(packet.length - 4);
    const header = Buffer.from(packet.subarray(0, 12));
    header.writeUInt16BE(0x8180, 2);
    header.writeUInt16BE(2, 6);
    const target = Buffer.from("0465646765076578616d706c65036f726700", "hex");
    const cname = Buffer.alloc(12);
    cname.writeUInt16BE(0xc00c); cname.writeUInt16BE(5, 2); cname.writeUInt16BE(1, 4);
    cname.writeUInt32BE(60, 6); cname.writeUInt16BE(target.length, 10);
    const address = Buffer.alloc(12);
    address.writeUInt16BE(0xc000 | (packet.length + 12), 0);
    const data = type === 28 ? ipv6Bytes("2001:db8::5")! : Buffer.from([192, 0, 2, 5]);
    address.writeUInt16BE(type, 2); address.writeUInt16BE(1, 4); address.writeUInt32BE(120, 6); address.writeUInt16BE(data.length, 10);
    return Buffer.concat([header, packet.subarray(12), cname, target, address, data]);
  };
  await server.listen();
  try {
    const resolver = new Resolver();
    resolver.setServers(["127.0.0.2:" + port]);
    assert.deepEqual(await resolver.resolveNs("cluster.local"), ["ns.dns.cluster.local"]);
    const soa = await resolver.resolveSoa("cluster.local");
    assert.equal(soa.nsname, "ns.dns.cluster.local");
    assert.equal(soa.hostmaster, "hostmaster.cluster.local");
    assert.ok(soa.serial > 0);
    assert.deepEqual(await resolver.resolve4("ns.dns.cluster.local"), ["127.0.0.2"]);
    await assert.rejects(resolver.resolve4("missing.default.svc.cluster.local"), { code: "ENOTFOUND" });
    assert.deepEqual(await resolver.resolveCname("external.default.svc.cluster.local"), ["www.example.org"]);
    assert.deepEqual(await resolver.resolve4("external.default.svc.cluster.local", { ttl: true }), [{ address: "192.0.2.5", ttl: 30 }]);
    assert.deepEqual(await resolver.resolve6("external.default.svc.cluster.local"), ["2001:db8::5"]);
    assert.deepEqual(await resolver.resolve4("alias.default.svc.cluster.local"), ["10.96.0.10"]);
    assert.equal(forwarded, 2);
  } finally { server.close(); }
});

test("DNS server validates its listener and domain configuration", () => {
  const api = {} as KubernetesApiClient;
  const options = { bindAddresses: ["127.0.0.1"] };
  assert.throws(() => new ClusterDnsServer(api, { ...options, clusterDomain: "bad..domain" }), /DNS subdomain/);
  assert.throws(() => new ClusterDnsServer(api, { ...options, podMode: "unverified" as "verified" }), /Pod mode/);
  assert.throws(() => new ClusterDnsServer(api, { ...options, port: 0 }), /port/);
  assert.throws(() => new ClusterDnsServer(api, { ...options, port: 65536 }), /port/);
  assert.throws(() => new ClusterDnsServer(api, { bindAddresses: [] }), /bind addresses/);
  assert.throws(() => new ClusterDnsServer(api, { bindAddresses: ["localhost"] }), /bind addresses/);
  assert.throws(() => new ClusterDnsServer(api, { ...options, forwardConfigMap: "dns" }), /namespace\/name/);
});

test("DNS listener releases partial sockets when a bind address is occupied", async () => {
  const occupied = createServer();
  await new Promise<void>((resolve) => occupied.listen(0, "127.0.0.1", resolve));
  const address = occupied.address();
  assert.ok(address !== null && typeof address !== "string");
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], port: address.port });
  try {
    await assert.rejects(server.listen());
  } finally {
    server.close();
    await new Promise<void>((resolve) => occupied.close(() => resolve()));
  }
});

test("DNS service watches relist after a closed watch and stop on abort", async () => {
  const stop = new AbortController();
  let lists = 0;
  let ready!: () => void;
  const recovered = new Promise<void>((resolve) => { ready = resolve; });
  const api = {
    async list() {
      lists += 1;
      return { items: [{ apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
        spec: { clusterIP: lists === 1 ? "10.0.0.1" : "10.0.0.2" } }] };
    },
    async *watch(_path: string, query: Record<string, string>, signal: AbortSignal) {
      assert.deepEqual(query, {});
      yield { type: "BOOKMARK", object: {} };
      if (lists === 1) return;
      ready();
      await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
    },
  } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const watching = server.runServiceCache(stop.signal);
  try {
    await recovered;
    assert.equal(lists, 2);
    assert.deepEqual(server.serviceSnapshot()[0]?.spec, { clusterIP: "10.0.0.2" });
  } finally {
    stop.abort();
    await watching;
    server.close();
  }
});

test("DNS forward config refresh retries and logs a repeated failure once", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const errors: unknown[] = [];
  context.mock.method(console, "error", (...args: unknown[]) => {
    if (args[0] === "Cluster DNS forwarding configuration could not be refreshed") errors.push(args);
  });
  let calls = 0;
  const api = {
    async get() { calls += 1; throw new Error("configuration temporarily unavailable"); },
  } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], forwardConfigMap: "system/dns" });
  const internal = server as unknown as { runForwardConfigRefresh(signal: AbortSignal): Promise<void> };
  const stop = new AbortController();
  const running = internal.runForwardConfigRefresh(stop.signal);
  const waitForCall = async (target: number): Promise<void> => {
    for (let attempt = 0; calls < target && attempt < 20; attempt += 1) {
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
    assert.equal(calls, target);
  };
  try {
    context.mock.timers.tick(30_000);
    await waitForCall(1);
    context.mock.timers.tick(30_000);
    await waitForCall(2);
    assert.equal(errors.length, 1);
  } finally {
    stop.abort();
    await running;
    server.close();
  }
});

test("DNS forwarding tries the next resolver after failures and preserves truncated answers", async () => {
  const api = {} as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], forwardPolicy: "sequential" });
  const internals = server as unknown as {
    forward(packet: Buffer, tcp: boolean, resolvers: Array<{ address: string; family: 4 }>): Promise<Buffer>;
    forwardUdp(packet: Buffer, resolver: { address: string; family: 4 }): Promise<Buffer>;
    forwardTcp(packet: Buffer, address: string): Promise<Buffer>;
  };
  const response = (packet: Buffer, flags: number): Buffer => {
    const result = Buffer.from(packet);
    result.writeUInt16BE(flags, 2);
    return result;
  };
  const resolvers = ["127.0.0.1", "192.0.2.1", "192.0.2.2", "192.0.2.3"]
    .map((address) => ({ address, family: 4 as const }));
  const attempts: string[] = [];
  internals.forwardUdp = async (packet, resolver) => {
    if (packet.length === 17) return response(packet, 0x8180);
    attempts.push(resolver.address);
    return response(packet, resolver.address === "192.0.2.1" ? 0x8182 : resolver.address === "192.0.2.2" ? 0x8380 : 0x8180);
  };
  internals.forwardTcp = async (_packet, address) => { attempts.push("tcp/" + address); throw new Error("unavailable"); };
  try {
    const result = await internals.forward(query(), false, resolvers);
    assert.equal(result.readUInt16BE(2), 0x8180);
    assert.deepEqual(attempts, ["192.0.2.1", "192.0.2.2", "tcp/192.0.2.2", "192.0.2.3"]);
    const truncated = await internals.forward(query(), false, [resolvers[2]!]);
    assert.equal(truncated.readUInt16BE(2) & 0x0200, 0x0200);
    const unavailable = await internals.forward(query(), false, [resolvers[1]!]);
    assert.equal(unavailable.readUInt16BE(2) & 15, 2);
    attempts.length = 0;
    internals.forwardTcp = async (packet) => response(packet, 0x8182);
    const tcpFailure = await internals.forward(query(), false, [resolvers[2]!, resolvers[3]!]);
    assert.equal(tcpFailure.readUInt16BE(2) & 15, 0);
    assert.deepEqual(attempts, ["192.0.2.2", "192.0.2.3"]);

    internals.forwardUdp = async (packet) => Buffer.concat([response(packet, 0x8180), Buffer.alloc(700)]);
    const truncatedWithoutEdns = await internals.forward(query(), false, [resolvers[3]!]);
    assert.equal(truncatedWithoutEdns.readUInt16BE(2) & 0x0200, 0x0200);
    assert.equal(truncatedWithoutEdns.readUInt16BE(10), 0);

    const withNonEdnsAdditional = Buffer.concat([query(), Buffer.from([0, 0, 1, 0, 1, 0, 0, 0, 0, 0, 4, 192, 0, 2, 1])]);
    withNonEdnsAdditional.writeUInt16BE(1, 10);
    const truncatedWithUnknownAdditional = await internals.forward(withNonEdnsAdditional, false, [resolvers[3]!]);
    assert.equal(truncatedWithUnknownAdditional.readUInt16BE(2) & 0x0200, 0x0200);
    assert.equal(truncatedWithUnknownAdditional.readUInt16BE(10), 0);

  } finally { server.close(); }
});

test("DNS local CNAMEs preserve targets for denied clients and stub domains use source policy", async () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], forwardClientCidrs: ["127.0.0.1/32"] });
  const internal = server as unknown as {
    services: Map<string, KubernetesObject>;
    forwardConfig: { stubDomains: Array<{ domain: string; resolvers: Array<{ address: string; family: number }> }>; upstreams: [] };
    handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined>;
    resolveCname(packet: Buffer, question: { name: string; type: number }, initial: Array<{ type: number; value: unknown }>, allowed: boolean): Promise<Array<{ type: number; value: unknown }>>;
    forward(packet: Buffer, overTcp: boolean, resolvers?: Array<{ address: string; family: number }>): Promise<Buffer>;
  };
  internal.services.set("default/alias", { apiVersion: "v1", kind: "Service", metadata: { name: "alias", namespace: "default" },
    spec: { type: "ExternalName", externalName: "unavailable.example.test" } });
  internal.forwardConfig = { stubDomains: [{ domain: "example.cluster.local", resolvers: [{ address: "192.0.2.1", family: 4 }] }], upstreams: [] };
  const forwarded: Array<{ name: string; resolvers: unknown }> = [];
  internal.forward = async (packet, _overTcp, resolvers) => {
    forwarded.push({ name: packet.toString("hex"), resolvers });
    const response = Buffer.from(packet);
    response.writeUInt16BE(0x8180, 2);
    return response;
  };
  try {
    const deniedCname = await internal.handleMessage(namedQuery("alias.default.svc.cluster.local"), false, "192.0.2.2");
    assert.ok(deniedCname);
    assert.equal(deniedCname.readUInt16BE(6), 1);
    assert.equal(forwarded.length, 0);

    const blockedStub = await internal.handleMessage(namedQuery("db.example.cluster.local"), false, "192.0.2.2");
    assert.ok(blockedStub);
    assert.equal(blockedStub.readUInt16BE(2) & 15, 5);
    const allowedStub = await internal.handleMessage(namedQuery("db.example.cluster.local"), false, "127.0.0.1");
    assert.ok(allowedStub);
    assert.equal(allowedStub.readUInt16BE(2) & 15, 0);
    assert.equal(forwarded.length, 1);
    const initial = [{ type: 5, value: "unavailable.example.test" }];
    const question = { name: "alias.default.svc.cluster.local", type: 1 };
    assert.deepEqual(await internal.resolveCname(namedQuery(question.name), question, initial, true), initial);
    internal.forward = async () => { throw new Error("upstream unavailable"); };
    assert.deepEqual(await internal.resolveCname(namedQuery(question.name), question, initial, true), initial);
  } finally { server.close(); }
});

test("DNS forwarding skips malformed and mismatched upstream questions", async () => {
  const api = {} as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], forwardPolicy: "sequential" });
  type Resolver = { address: string; family: 4 };
  const internal = server as unknown as {
    upstreamPool: {
      order(resolvers: Resolver[]): Resolver[];
      generation: number;
      succeeded(resolver: Resolver, generation: number): void;
      failed(resolver: Resolver, generation: number): void;
      stop(): void;
    };
    forward(packet: Buffer, overTcp: boolean, resolvers: Resolver[]): Promise<Buffer>;
    forwardUdp(packet: Buffer, resolver: Resolver): Promise<Buffer>;
  };
  const originalPool = internal.upstreamPool;
  internal.upstreamPool = {
    order: (resolvers) => resolvers,
    generation: 0,
    succeeded() {},
    failed() {},
    stop() {},
  };
  const resolvers: Resolver[] = ["192.0.2.1", "192.0.2.2", "192.0.2.3"].map((address) => ({ address, family: 4 }));
  const attempts: string[] = [];
  internal.forwardUdp = async (packet, resolver) => {
    attempts.push(resolver.address);
    if (resolver.address === "192.0.2.1") {
      const malformed = Buffer.alloc(13);
      malformed.writeUInt16BE(packet.readUInt16BE(0), 0);
      malformed.writeUInt16BE(0x8180, 2);
      malformed.writeUInt16BE(1, 4);
      malformed[12] = 0xc0;
      return malformed;
    }
    const response = Buffer.from(packet);
    response.writeUInt16BE(resolver.address === "192.0.2.2" ? 0x4321 : packet.readUInt16BE(0), 0);
    response.writeUInt16BE(0x8180, 2);
    return response;
  };
  try {
    const response = await internal.forward(query(), false, resolvers);
    assert.equal(response.readUInt16BE(2), 0x8180);
    assert.deepEqual(attempts, resolvers.map((resolver) => resolver.address));
  } finally {
    internal.upstreamPool = originalPool;
    server.close();
  }
});

test("DNS lookup covers infrastructure records, service boundaries, and local CNAME chains", async () => {
  const api = { async list() { return { items: [] }; } } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1", "::1"], podMode: "verified" });
  const internal = server as unknown as {
    lookup(question: { name: string; type: number }): { responseCode: number; answers: Array<{ type: number; value: unknown }> } | undefined;
    resolveCname(packet: Buffer, question: { name: string; type: number }, initial: Array<{ type: number; value: unknown }>, allowed: boolean): Promise<Array<{ type: number; value: unknown }>>;
    handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined>;
    services: Map<string, KubernetesObject>;
    forward(packet: Buffer, overTcp: boolean, resolvers?: Array<{ address: string; family: number }>): Promise<Buffer>;
    forwardTcp(packet: Buffer, address: string, port?: number, timeoutMs?: number): Promise<Buffer>;
  };
  const lookup = (name: string, type: number) => internal.lookup({ name, type });
  internal.services.set("ns/web", { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "ns" },
    spec: { clusterIP: "10.96.0.10", ports: [{ name: "http", protocol: "TCP", port: 80 }] } });
  internal.services.set("ns/headless", { apiVersion: "v1", kind: "Service", metadata: { name: "headless", namespace: "ns" },
    spec: { clusterIP: "None" } });
  internal.services.set("ns/external", { apiVersion: "v1", kind: "Service", metadata: { name: "external", namespace: "ns" },
    spec: { type: "ExternalName", externalName: "alias.ns.svc.cluster.local" } });
  internal.services.set("ns/alias", { apiVersion: "v1", kind: "Service", metadata: { name: "alias", namespace: "ns" },
    spec: { type: "ExternalName", externalName: "target.ns.svc.cluster.local" } });
  internal.services.set("ns/target", { apiVersion: "v1", kind: "Service", metadata: { name: "target", namespace: "ns" },
    spec: { clusterIP: "10.96.0.99" } });

  const soa = lookup("cluster.local", 6)?.answers[0]?.value as { zone: string; serial: number };
  assert.equal(soa.zone, "cluster.local");
  assert.ok(Number.isInteger(soa.serial));
  assert.deepEqual(lookup("cluster.local", 2)?.answers[0]?.value, "ns.dns.cluster.local");
  assert.deepEqual(lookup("ns.dns.cluster.local", 28)?.answers.map((answer) => answer.value), ["::1"]);
  assert.deepEqual(lookup("dns-version.cluster.local", 16)?.answers.map((answer) => answer.value), ["1.1.0"]);
  assert.equal(lookup("missing.ns.svc.cluster.local", 1)?.responseCode, 3);
  assert.equal(lookup("headless.ns.svc.cluster.local", 1)?.responseCode, 3);
  assert.equal(lookup("external.ns.svc.cluster.local", 1)?.answers[0]?.type, 5);
  assert.equal(lookup("ghost.web.ns.svc.cluster.local", 1)?.responseCode, 3);
  assert.deepEqual(lookup("_missing._tcp.web.ns.svc.cluster.local", 33)?.answers, []);

  const reverse = await internal.handleMessage(namedQuery("10.0.96.10.in-addr.arpa", 12), false, "192.0.2.1");
  assert.ok(reverse);

  const name = "external.ns.svc.cluster.local";
  const question = { name, type: 1 };
  const initial = lookup(name, 1)?.answers ?? [];
  const resolved = await internal.resolveCname(namedQuery(name, 1), question, initial, true);
  assert.deepEqual(resolved.map((answer) => answer.value), ["alias.ns.svc.cluster.local", "target.ns.svc.cluster.local", "10.96.0.99"]);

  const forwarded: string[] = [];
  internal.forwardTcp = async (packet, address) => {
    forwarded.push(address);
    const response = Buffer.from(packet);
    response.writeUInt16BE(0x8180, 2);
    return response;
  };
  const response = await internal.forward(query(), true, [{ address: "192.0.2.53", family: 4 }]);
  assert.deepEqual(forwarded, ["192.0.2.53"]);
  assert.equal(response.readUInt16BE(2), 0x8180);
});

test("DNS forwarding sends IPv6 upstream requests over an IPv6 socket", async (context) => {
  const upstream = createSocket({ type: "udp6", ipv6Only: true });
  try {
    await new Promise<void>((resolve, reject) => {
      upstream.once("error", reject);
      upstream.bind(0, "::1", resolve);
    });
  } catch {
    try { upstream.close(); } catch { /* The socket may not have bound. */ }
    context.skip("IPv6 loopback is unavailable");
    return;
  }
  const address = upstream.address();
  upstream.on("message", (packet, remote) => {
    const response = Buffer.from(packet);
    response.writeUInt16BE(0x8180, 2);
    upstream.send(response, remote.port, remote.address);
  });
  const api = { async list() { return { items: [] }; } } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["::1"] });
  const internal = server as unknown as {
    forwardUdp(packet: Buffer, resolver: { address: string; family: number; port?: number }): Promise<Buffer>;
  };
  try {
    assert.ok(address.address.includes(":"));
    const response = await internal.forwardUdp(query(), { address: "::1", family: 6, port: address.port });
    assert.equal(response.readUInt16BE(2), 0x8180);
  } finally {
    server.close();
    await new Promise<void>((resolve) => upstream.close(() => resolve()));
  }
});
