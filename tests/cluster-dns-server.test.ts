import assert from "node:assert/strict";
import { createSocket } from "node:dgram";
import { Resolver } from "node:dns/promises";
import { createConnection, createServer } from "node:net";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { ClusterDnsServer } from "../src/node/cluster-dns-server.js";
import { DnsClientAccess } from "../src/node/dns-client-access.js";
import type { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { ipv6Bytes } from "../src/node/ip-address.js";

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

function query(): Buffer {
  return Buffer.from("123401000001000000000000076578616d706c6503636f6d0000010001", "hex");
}

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function udpQuery(port: number, source: string): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const socket = createSocket("udp4");
    const timeout = setTimeout(() => { socket.close(); reject(new Error("DNS request timed out")); }, 2_000);
    socket.once("error", (error) => { clearTimeout(timeout); socket.close(); reject(error); });
    socket.once("message", (message) => { clearTimeout(timeout); socket.close(); resolve(message); });
    socket.bind(0, source, () => socket.send(query(), port, "127.0.0.1"));
  });
}

function tcpQuery(port: number, source: string): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const socket = createConnection({ host: "127.0.0.1", port, localAddress: source });
    const packet = query();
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
  const api = { list: async (path: string) => ({ items: path.endsWith("services") ? [service] : path.endsWith("endpointslices") ? [slice, ipv6] : [] }) } as unknown as KubernetesApiClient;
  const port = await freePort();
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], port });
  await server.listen();
  try {
    const internals = server as unknown as { lookup(question: { name: string; type: number }): { responseCode: number; answers: Array<{ value: unknown }> } | undefined };
    const lookup = (name: string, type: number) => internals.lookup({ name, type });
    const reverse = [...(ipv6Bytes("2001:db8::1") ?? [])].map((byte) => byte.toString(16).padStart(2, "0")).join("").split("").reverse().join(".") + ".ip6.arpa";
    assert.deepEqual(lookup(reverse, 12)?.answers.map((answer) => answer.value), ["db-0.db.default.svc.cluster.local"]);
    assert.deepEqual(lookup("2.0.0.10.in-addr.arpa", 12)?.answers.map((answer) => answer.value), ["10-0-0-2.db.default.svc.cluster.local"]);
    assert.equal(lookup("10-0-0-2.db.default.svc.cluster.local", 1)?.answers.length, 1);
    assert.equal(lookup("other.db.default.svc.cluster.local", 1)?.responseCode, 3);
    assert.equal(lookup("pending.db.default.svc.cluster.local", 1)?.responseCode, 3);
    assert.equal(lookup("_sql._tcp.db.default.svc.cluster.local", 33)?.answers.length, 2);
  } finally { server.close(); }
});

test("Pod DNS modes verify namespace and dual-stack Pod addresses", async () => {
  const pods = [{ ...pod("worker", "10.0.0.1"), status: { podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }, { ip: "2001:db8::1" }] } }];
  const api = { list: async (path: string) => ({ items: path.endsWith("pods") ? pods : path.endsWith("namespaces")
    ? [{ apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } }] : [] }) } as unknown as KubernetesApiClient;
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
  const api = { list: async (path: string) => ({ items: path.endsWith("services") ? [service] :
    path.endsWith("endpointslices") ? [slice] : [] }) } as unknown as KubernetesApiClient;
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
  const api = { list: async (path: string) => ({ items: path.endsWith("services") ? services : [] }) } as unknown as KubernetesApiClient;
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
