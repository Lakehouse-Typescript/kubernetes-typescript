import assert from "node:assert/strict";
import test from "node:test";
import { ClusterDnsServer } from "../../src/node/cluster-dns-server.js";
import { dnsConfigMapPath, matchingStubDomain, parseDnsForwardConfig, type ResolverAddress } from "../../src/node/dns-forward-config.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";

function query(name: string): Buffer {
  const header = Buffer.alloc(12);
  header.writeUInt16BE(1234, 0);
  header.writeUInt16BE(0x0100, 2);
  header.writeUInt16BE(1, 4);
  const labels = name.split(".").flatMap((label) => [Buffer.from([label.length]), Buffer.from(label)]);
  return Buffer.concat([header, ...labels, Buffer.from([0, 0, 1, 0, 1])]);
}

test("DNS forwarding config validates and selects the longest matching domain", () => {
  const config = parseDnsForwardConfig({
    stubDomains: JSON.stringify({ "example.test": ["192.0.2.1"], "deep.example.test.": ["2001:db8::1"] }),
    upstreamNameservers: '["192.0.2.2","2001:db8::2"]',
  });
  assert.equal(matchingStubDomain(config, "A.DEEP.EXAMPLE.TEST.")?.domain, "deep.example.test");
  assert.equal(matchingStubDomain(config, "example.test")?.domain, "example.test");
  assert.equal(matchingStubDomain(config, "notexample.test"), undefined);
  assert.equal(config.upstreams?.length, 2);
  assert.equal(dnsConfigMapPath("kube-system/kube-dns"), "/api/v1/namespaces/kube-system/configmaps/kube-dns");
  assert.throws(() => dnsConfigMapPath("kube-system/../secret"));
  for (const data of [
    { stubDomains: "{" }, { stubDomains: "[]" }, { stubDomains: '{"example.test":[]}' },
    { stubDomains: '{"example.test":["not-an-ip"]}' }, { stubDomains: '{"example.test":["192.0.2.1"],"EXAMPLE.TEST.":["192.0.2.2"]}' },
    { upstreamNameservers: '["1.1.1.1","2.2.2.2","3.3.3.3","4.4.4.4"]' },
  ]) assert.throws(() => parseDnsForwardConfig(data));
});

test("DNS forwarding reloads atomically and keeps cluster records local", async () => {
  let data: unknown = { stubDomains: '{"example.test":["192.0.2.1"],"deep.example.test":["192.0.2.2"]}',
    upstreamNameservers: '["192.0.2.3"]' };
  let missing = false;
  const api = { get: async (path: string) => {
    assert.equal(path, "/api/v1/namespaces/kube-system/configmaps/kube-dns");
    if (missing) throw new KubernetesApiError(404, "NotFound", "missing");
    return { data };
  } } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, {
    bindAddresses: ["127.0.0.1"], resolvConf: "", forwardClientCidrs: ["127.0.0.1/32"], forwardConfigMap: "kube-system/kube-dns",
  });
  const internals = server as unknown as {
    refreshForwardConfig(): Promise<void>;
    handleMessage(packet: Buffer, tcp: boolean, remote: string): Promise<Buffer>;
    forwardUdp(packet: Buffer, resolver: ResolverAddress): Promise<Buffer>;
    forwardTcp(packet: Buffer, address: string): Promise<Buffer>;
  };
  const destinations: string[] = [];
  const respond = (packet: Buffer, address: string): Buffer => {
    destinations.push(address);
    const response = Buffer.from(packet);
    response.writeUInt16BE(0x8180, 2);
    return response;
  };
  internals.forwardUdp = async (packet, resolver) => respond(packet, resolver.address);
  internals.forwardTcp = async (packet, address) => respond(packet, address);
  await internals.refreshForwardConfig();
  for (const [name, tcp] of [["x.deep.example.test", false], ["example.test", true], ["outside.test", false]] as const) {
    await internals.handleMessage(query(name), tcp, "127.0.0.1");
  }
  assert.deepEqual(destinations, ["192.0.2.2", "192.0.2.1", "192.0.2.3"]);
  const denied = await internals.handleMessage(query("example.test"), false, "192.0.2.10");
  assert.equal(denied.readUInt16BE(2) & 15, 5);
  const local = await internals.handleMessage(query("missing.default.svc.cluster.local"), false, "127.0.0.1");
  assert.equal(local.readUInt16BE(2) & 15, 3);
  data = { stubDomains: "invalid" };
  await assert.rejects(internals.refreshForwardConfig());
  await internals.handleMessage(query("x.example.test"), false, "127.0.0.1");
  assert.equal(destinations.at(-1), "192.0.2.1");
  missing = true;
  await internals.refreshForwardConfig();
  data = {};
  await internals.handleMessage(query("x.example.test"), false, "127.0.0.1");
  assert.equal(destinations.length, 4);
});

test("forwarded TCP answers respect the original UDP payload limit", async () => {
  const api = {} as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const internals = server as unknown as {
    forward(packet: Buffer, tcp: boolean, resolvers: ResolverAddress[]): Promise<Buffer>;
    forwardUdp(packet: Buffer): Promise<Buffer>;
    forwardTcp(packet: Buffer): Promise<Buffer>;
  };
  const response = (packet: Buffer, flags: number, padding: number): Buffer => {
    const value = Buffer.concat([packet, Buffer.alloc(padding)]);
    value.writeUInt16BE(flags, 2);
    return value;
  };
  internals.forwardUdp = async (packet) => response(packet, 0x8380, 0);
  internals.forwardTcp = async (packet) => response(packet, 0x8180, 700);
  const resolvers: ResolverAddress[] = [{ address: "192.0.2.1", family: 4 }];
  const udp = await internals.forward(query("example.test"), false, resolvers);
  assert.ok(udp.length <= 512);
  assert.equal(udp.readUInt16BE(2) & 0x0200, 0x0200);
  assert.equal(udp.readUInt16BE(6), 0);
  const tcp = await internals.forward(query("example.test"), true, resolvers);
  assert.ok(tcp.length > 512);
  assert.equal(tcp.readUInt16BE(2) & 0x0200, 0);
});
