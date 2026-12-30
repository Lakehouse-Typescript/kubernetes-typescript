import assert from "node:assert/strict";
import test from "node:test";
import { ClusterDnsServer } from "../../src/node/cluster-dns-server.js";
import type { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";

function dnsHeader(questionCount = 1): Buffer {
  const header = Buffer.alloc(12);
  header.writeUInt16BE(0x6142, 0);
  header.writeUInt16BE(0x0100, 2);
  header.writeUInt16BE(questionCount, 4);
  return header;
}

function wireName(name: string): Buffer {
  const labels = name.split(".");
  return Buffer.concat([...labels.map((label) => Buffer.concat([Buffer.from([label.length]), Buffer.from(label)])), Buffer.from([0])]);
}

test("DNS parsing rejects forward pointers and pointer loops", async () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const internal = server as unknown as {
    handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined>;
  };
  try {
    const compressed = Buffer.concat([
      dnsHeader(),
      Buffer.from([0xc0, 0x13, 0, 1, 0, 1]),
      Buffer.from([0]),
      wireName("missing.default.svc.cluster.local"),
    ]);
    const response = await internal.handleMessage(compressed, false, "127.0.0.1");
    assert.ok(response);
    assert.equal(response.readUInt16BE(0), 0x6142);
    assert.equal(response.readUInt16BE(2) & 15, 1);

    const pointerLoop = Buffer.concat([dnsHeader(), Buffer.from([0xc0, 0x0c])]);
    const failed = await internal.handleMessage(pointerLoop, false, "127.0.0.1");
    assert.ok(failed);
    assert.equal(failed.readUInt16BE(0), 0x6142);
    assert.equal(failed.readUInt16BE(2) & 15, 1);
  } finally {
    server.close();
  }
});

test("DNS names enforce the maximum expanded wire length", async () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const internal = server as unknown as {
    handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined>;
  };
  const queryFor = (labels: string[]): Buffer => Buffer.concat([
    dnsHeader(), wireName(labels.join(".")), Buffer.from([0, 1, 0, 1]),
  ]);
  try {
    const maximum = queryFor(["a".repeat(63), "b".repeat(63), "c".repeat(63), "d".repeat(61)]);
    const oversized = queryFor(["a".repeat(63), "b".repeat(63), "c".repeat(63), "d".repeat(62)]);
    const validResponse = await internal.handleMessage(maximum, false, undefined);
    const invalidResponse = await internal.handleMessage(oversized, false, undefined);
    assert.ok(validResponse);
    assert.ok(invalidResponse);
    assert.equal(validResponse.readUInt16BE(2) & 15, 5);
    assert.equal(invalidResponse.readUInt16BE(2) & 15, 1);
  } finally {
    server.close();
  }
});

test("DNS responses omit EDNS sizing for malformed additional records", async () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const internal = server as unknown as {
    handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined>;
  };
  const queryWithRecord = (record: Buffer): Buffer => {
    const header = dnsHeader();
    header.writeUInt16BE(1, 10);
    return Buffer.concat([header, wireName("missing.default.svc.cluster.local"), Buffer.from([0, 1, 0, 1]), record]);
  };
  const malformedRecords = [
    Buffer.from([0xc0, 0xff]),
    Buffer.from([0, 0, 41, 0]),
    Buffer.from([0, 0, 41, 4, 208, 0, 0, 0, 0, 0, 4]),
  ];
  try {
    for (const record of malformedRecords) {
      const response = await internal.handleMessage(queryWithRecord(record), false, undefined);
      assert.ok(response);
      assert.equal(response.readUInt16BE(10), 0);
    }
  } finally {
    server.close();
  }
});

test("DNS answer encoding handles optional weights, malformed addresses, and unknown types", () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const internal = server as unknown as {
    localResponse(packet: Buffer, question: { name: string; type: number; class: number; end: number },
      lookup: { answers: Array<{ type: number; value: unknown; owner?: string; ttl?: number }>; responseCode: number },
      overTcp: boolean): Buffer;
  };
  const packet = Buffer.concat([dnsHeader(), wireName("answer.example.test"), Buffer.from([0, 16, 0, 1])]);
  const question = { name: "answer.example.test", type: 16, class: 1, end: packet.length };
  const lookup = { responseCode: 0, answers: [
    { type: 33, value: { port: 8443, target: "service.example.test" } },
    { type: 16, value: "ready" },
    { type: 1, value: "invalid-ip", owner: "bad.example.test", ttl: 0 },
    { type: 28, value: "invalid-ipv6" },
    { type: 99, value: "unrecognized" },
  ] };
  try {
    const response = internal.localResponse(packet, question, lookup, false);
    assert.equal(response.readUInt16BE(6), lookup.answers.length);
    assert.throws(() => internal.localResponse(packet, question, {
      responseCode: 0, answers: [{ type: 1, value: "192.0.2.1", owner: "x".repeat(64) }],
    }, false), /DNS label is longer than 63 bytes/);
    assert.throws(() => internal.localResponse(packet, question, {
      responseCode: 0, answers: [{ type: 16, value: "x".repeat(256) }],
    }, false), /DNS TXT value is longer than 255 bytes/);
  } finally {
    server.close();
  }
});

test("ExternalName lookups retain their CNAME when upstream answer records are truncated", async () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"], forwardClientCidrs: ["127.0.0.1/32"] });
  const internal = server as unknown as {
    services: Map<string, { apiVersion: string; kind: string; metadata: { name: string; namespace: string };
      spec: { type: string; externalName: string } }>;
    forward(packet: Buffer, overTcp: boolean, resolvers?: unknown[]): Promise<Buffer>;
    handleMessage(packet: Buffer, overTcp: boolean, remoteAddress: string | undefined): Promise<Buffer | undefined>;
  };
  internal.forward = async (query) => {
    const header = Buffer.from(query.subarray(0, 12));
    header.writeUInt16BE(0x8180, 2);
    header.writeUInt16BE(1, 6);
    const question = query.subarray(12);
    const truncatedHeader = Buffer.from([0xc0, 0x0c, 0, 1, 0, 1]);
    const truncatedData = Buffer.alloc(12);
    truncatedData.writeUInt16BE(0xc00c, 0);
    truncatedData.writeUInt16BE(1, 2);
    truncatedData.writeUInt16BE(1, 4);
    truncatedData.writeUInt16BE(4, 10);
    const invalidCnameTarget = Buffer.alloc(14);
    invalidCnameTarget.writeUInt16BE(0xc00c, 0);
    invalidCnameTarget.writeUInt16BE(5, 2);
    invalidCnameTarget.writeUInt16BE(1, 4);
    invalidCnameTarget.writeUInt16BE(2, 10);
    invalidCnameTarget[12] = 0xc0;
    invalidCnameTarget[13] = 0xff;
    const malformedRecord = query.includes(Buffer.from("short-data")) ? truncatedData
      : query.includes(Buffer.from("bad-cname")) ? invalidCnameTarget : truncatedHeader;
    return Buffer.concat([header, question, malformedRecord]);
  };
  const queryFor = (name: string): Buffer => Buffer.concat([
    dnsHeader(), wireName(name), Buffer.from([0, 1, 0, 1]),
  ]);
  try {
    for (const [name, externalName] of [
      ["short-header", "header.example.test"],
      ["short-data", "data.example.test"],
      ["bad-cname", "cname.example.test"],
    ] as const) {
      internal.services.set(`default/${name}`, { apiVersion: "v1", kind: "Service",
        metadata: { name, namespace: "default" }, spec: { type: "ExternalName", externalName } });
      const response = await internal.handleMessage(queryFor(`${name}.default.svc.cluster.local`), false, "127.0.0.1");
      assert.ok(response);
      assert.equal(response.readUInt16BE(6), 1);
    }
  } finally {
    server.close();
  }
});

test("reverse lookups reject out-of-range IPv4 octets and malformed IPv6 nibbles", () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  const internal = server as unknown as {
    lookup(question: { name: string; type: number }): { responseCode: number; answers: unknown[] } | undefined;
  };
  try {
    assert.equal(internal.lookup({ name: "256.1.0.10.in-addr.arpa", type: 12 }), undefined);
    assert.equal(internal.lookup({ name: `${"g.".repeat(31)}g.ip6.arpa`, type: 12 }), undefined);
  } finally {
    server.close();
  }
});

test("DNS forwarding clamps EDNS payloads and falls back for missing or malformed options", async () => {
  const api = { list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const server = new ClusterDnsServer(api, { bindAddresses: ["127.0.0.1"] });
  type Resolver = { address: string; port: number; family: 4 };
  const internal = server as unknown as {
    upstreamPool: {
      order(resolvers: Resolver[]): Resolver[];
      generation: number;
      succeeded(resolver: Resolver, generation: number): void;
      failed(resolver: Resolver, generation: number): void;
      stop(): void;
    };
    forwardUdp(packet: Buffer, resolver: Resolver, timeoutMs?: number): Promise<Buffer>;
    forward(packet: Buffer, overTcp: boolean, configured?: Resolver[]): Promise<Buffer>;
  };
  const originalPool = internal.upstreamPool;
  const resolver: Resolver = { address: "192.0.2.53", port: 53, family: 4 };
  internal.upstreamPool = {
    order: (resolvers) => resolvers,
    generation: 0,
    succeeded() {},
    failed() {},
    stop() {},
  };
  internal.forwardUdp = async (packet) => {
    const header = Buffer.from(packet.subarray(0, 12));
    header.writeUInt16BE(0x8180, 2);
    header.writeUInt16BE(0, 6);
    header.writeUInt16BE(0, 8);
    header.writeUInt16BE(0, 10);
    const questionEnd = 12 + wireName("example.test").byteLength + 4;
    return Buffer.concat([header, packet.subarray(12, questionEnd), Buffer.alloc(5_000)]);
  };

  const queryWithOpt = (size: number): Buffer => {
    const header = dnsHeader();
    header.writeUInt16BE(1, 10);
    const option = Buffer.alloc(11);
    option.writeUInt16BE(41, 1);
    option.writeUInt16BE(size, 3);
    return Buffer.concat([header, wireName("example.test"), Buffer.from([0, 1, 0, 1]), option]);
  };
  const queryWithoutOpt = dnsHeader();
  const question = Buffer.concat([queryWithoutOpt, wireName("example.test"), Buffer.from([0, 1, 0, 1])]);
  const malformedHeader = Buffer.from(question.subarray(0, 12));
  malformedHeader.writeUInt16BE(1, 10);
  const malformedOption = Buffer.concat([malformedHeader, question.subarray(12), Buffer.from([0])]);
  const forward = (packet: Buffer) => internal.forward(packet, false, [resolver]);

  try {
    for (const [advertised, expected] of [[128, 512], [600, 600], [8_192, 4_096]] as const) {
      const response = await forward(queryWithOpt(advertised));
      assert.notEqual(response.readUInt16BE(2) & 0x0200, 0);
      assert.equal(response.readUInt16BE(10), 1);
      assert.equal(response.readUInt16BE(12 + wireName("example.test").byteLength + 4 + 3), expected);
    }
    for (const packet of [question, malformedOption]) {
      const response = await forward(packet);
      assert.notEqual(response.readUInt16BE(2) & 0x0200, 0);
      assert.equal(response.readUInt16BE(10), 0);
    }
  } finally {
    internal.upstreamPool = originalPool;
    server.close();
  }
});
