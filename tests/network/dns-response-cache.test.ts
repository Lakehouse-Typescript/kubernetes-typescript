import assert from "node:assert/strict";
import test from "node:test";
import { DnsResponseCache } from "../../src/node/dns-response-cache.js";

function encodeName(name: string): Buffer {
  const labels = name.split(".").filter(Boolean).map((label) => {
    const value = Buffer.from(label, "ascii");
    return Buffer.concat([Buffer.from([value.length]), value]);
  });
  return Buffer.concat([...labels, Buffer.from([0])]);
}

function query(id = 0x1234, name = "service.example", type = 1, edns = false): Buffer {
  const question = Buffer.alloc(12);
  question.writeUInt16BE(id, 0);
  question.writeUInt16BE(0x0100, 2);
  question.writeUInt16BE(1, 4);
  question.writeUInt16BE(edns ? 1 : 0, 10);
  const typeAndClass = Buffer.alloc(4);
  typeAndClass.writeUInt16BE(type, 0);
  typeAndClass.writeUInt16BE(1, 2);
  const additional = edns ? Buffer.from([0, 0, 41, 4, 208, 0, 0, 0, 0, 0, 0]) : Buffer.alloc(0);
  return Buffer.concat([question, encodeName(name), typeAndClass, additional]);
}

function questionEnd(packet: Buffer): number {
  let cursor = 12;
  while (packet[cursor] !== 0) cursor += 1 + (packet[cursor] ?? 0);
  return cursor + 5;
}

function record(type: number, options: {
  owner?: Buffer;
  klass?: number;
  ttl?: number;
  data?: Buffer;
} = {}): Buffer {
  const owner = options.owner ?? Buffer.from([0xc0, 0x0c]);
  const data = options.data ?? Buffer.from([192, 0, 2, 1]);
  const fixed = Buffer.alloc(10);
  fixed.writeUInt16BE(type, 0);
  fixed.writeUInt16BE(options.klass ?? 1, 2);
  fixed.writeUInt32BE(options.ttl ?? 60, 4);
  fixed.writeUInt16BE(data.length, 8);
  return Buffer.concat([owner, fixed, data]);
}

function response(packet: Buffer, options: {
  flags?: number;
  answers?: Buffer[];
  authorities?: Buffer[];
  additionals?: Buffer[];
  question?: Buffer;
  tail?: Buffer;
} = {}): Buffer {
  const header = Buffer.alloc(12);
  header.writeUInt16BE(packet.readUInt16BE(0), 0);
  header.writeUInt16BE(options.flags ?? 0x8180, 2);
  header.writeUInt16BE(1, 4);
  header.writeUInt16BE(options.answers?.length ?? 0, 6);
  header.writeUInt16BE(options.authorities?.length ?? 0, 8);
  header.writeUInt16BE(options.additionals?.length ?? 0, 10);
  const question = options.question ?? packet.subarray(12, questionEnd(packet));
  return Buffer.concat([header, question, ...(options.answers ?? []), ...(options.authorities ?? []),
    ...(options.additionals ?? []), options.tail ?? Buffer.alloc(0)]);
}

function soaRecord(ttl: number, minimum: number): Buffer {
  const data = Buffer.alloc(24);
  data.writeUInt16BE(0xc00c, 0);
  data.writeUInt16BE(0xc00c, 2);
  data.writeUInt32BE(minimum, 20);
  return record(6, { ttl, data });
}

test("DNS response cache validates TTL configuration and caches scoped answers with adjusted IDs and TTLs", () => {
  for (const ttl of [-1, 1.5, Number.NaN, 86_401]) {
    assert.throws(() => new DnsResponseCache(ttl), /DNS cache TTL/);
  }
  const cache = new DnsResponseCache(20);
  const originalQuery = query(0x1111);
  const answer = response(originalQuery, { answers: [record(1, { ttl: 90 })] });
  const originalAnswer = Buffer.from(answer);
  cache.set(originalQuery, answer, "forward/upstream-a", cache.generation);
  assert.deepEqual(answer, originalAnswer);

  const sameQuestion = query(0x2222);
  const cached = cache.get(sameQuestion, "forward/upstream-a");
  assert.ok(cached);
  assert.equal(cached.readUInt16BE(0), 0x2222);
  assert.equal(cached.readUInt32BE(questionEnd(sameQuestion) + 6), 20);
  assert.equal(cache.get(sameQuestion, "forward/upstream-b"), undefined);

  const internals = cache as unknown as {
    entries: Map<string, { packet: Buffer; ttlOffsets: number[]; storedAt: number; expiresAt: number; size: number }>;
    bytes: number;
  };
  const entry = internals.entries.values().next().value;
  assert.ok(entry);
  entry.storedAt = performance.now() - 2_500;
  const aged = cache.get(sameQuestion, "forward/upstream-a");
  assert.ok(aged);
  assert.equal(aged.readUInt32BE(questionEnd(sameQuestion) + 6), 18);
  entry.expiresAt = 0;
  assert.equal(cache.get(sameQuestion, "forward/upstream-a"), undefined);
  assert.equal(internals.bytes, 0);

  const generation = cache.generation;
  cache.clear();
  assert.equal(cache.generation, generation + 1);
  cache.set(originalQuery, answer, "forward/upstream-a", generation);
  assert.equal(cache.get(originalQuery, "forward/upstream-a"), undefined);
});

test("DNS response cache rejects malformed queries and only accepts plain EDNS", () => {
  const cache = new DnsResponseCache();
  const valid = query();
  const malformed = [
    Buffer.alloc(16),
    Buffer.alloc(4097),
    (() => { const packet = query(); packet.writeUInt16BE(0x0200, 2); return packet; })(),
    (() => { const packet = query(); packet.writeUInt16BE(0, 4); return packet; })(),
    (() => { const packet = query(); packet.writeUInt16BE(1, 6); return packet; })(),
    (() => { const packet = query(); packet.writeUInt16BE(1, 8); return packet; })(),
    (() => { const packet = query(); packet.writeUInt16BE(2, 10); return packet; })(),
    (() => { const packet = query(); packet[12] = 0xc0; return packet; })(),
    (() => { const packet = query(); packet[12] = 64; return packet; })(),
    (() => { const packet = query(); packet[12] = 63; return packet; })(),
    (() => { const packet = Buffer.alloc(17); packet.writeUInt16BE(1, 4); packet[12] = 4; return packet; })(),
    (() => { const packet = query(); packet.writeUInt16BE(0, questionEnd(packet) - 4); return packet; })(),
    (() => { const packet = query(); packet.writeUInt16BE(249, questionEnd(packet) - 4); return packet; })(),
    Buffer.concat([valid, Buffer.from([0])]),
    (() => { const packet = query(0x1234, "a".repeat(63) + "." + "b".repeat(63) + "." +
      "c".repeat(63) + "." + "d".repeat(63)); return packet; })(),
  ];
  for (const packet of malformed) assert.equal(cache.get(packet, "scope"), undefined);

  const validEdns = query(0x1234, "service.example", 1, true);
  cache.set(validEdns, response(validEdns, { answers: [record(1)] }), "scope", cache.generation);
  assert.ok(cache.get(query(0x9999, "service.example", 1, true), "scope"));

  for (const mutate of [
    (packet: Buffer) => { packet[questionEnd(packet)] = 1; },
    (packet: Buffer) => { packet.writeUInt16BE(40, questionEnd(packet) + 1); },
    (packet: Buffer) => { packet.writeUInt32BE(1, questionEnd(packet) + 5); },
    (packet: Buffer) => { packet.writeUInt16BE(1, questionEnd(packet) + 9); },
    (packet: Buffer) => { packet.writeUInt16BE(1, 10); packet[packet.length - 1] = 1; },
  ]) {
    const packet = query(0x1234, "service.example", 1, true);
    mutate(packet);
    assert.equal(cache.get(packet, "scope"), undefined);
  }
});

test("DNS response cache rejects mismatched and malformed answer records", () => {
  const cache = new DnsResponseCache();
  const request = query();
  const answer = record(1);
  const wrongQuestion = query(0x1234, "other.example").subarray(12);
  const tooShort = response(request).subarray(0, questionEnd(request) - 1);
  const oversized = Buffer.alloc(65_536);
  const malformed = [
    response(query(0x9999), { answers: [answer] }),
    response(request, { flags: 0x0180, answers: [answer] }),
    response(request, { flags: 0x8280, answers: [answer] }),
    response(request, { flags: 0x8182, answers: [answer] }),
    response(request, { question: wrongQuestion, answers: [answer] }),
    tooShort,
    oversized,
    response(request),
    response(request, { answers: [record(1, { owner: Buffer.from([0xc0, 0xff]) })] }),
    (() => {
      const shortRdata = record(1, { data: Buffer.from([1, 2]) });
      shortRdata.writeUInt16BE(4, 10);
      return response(request, { answers: [shortRdata] });
    })(),
    response(request, { answers: [record(0)] }),
    response(request, { answers: [record(24)] }),
    response(request, { answers: [record(249)] }),
    response(request, { answers: [record(250)] }),
    response(request, { answers: [record(1, { klass: 3 })] }),
    response(request, { answers: [record(1, { ttl: 0 })] }),
    response(request, { answers: [record(41, { klass: 1232 })] }),
    response(request, { authorities: [record(41, { klass: 511 })] }),
    response(request, { additionals: [record(41, { ttl: 1 })] }),
    response(request, { additionals: [record(41, { data: Buffer.from([0]) })] }),
    response(request, { answers: [answer], additionals: [
      record(41, { klass: 1232, ttl: 0, data: Buffer.alloc(0) }),
      record(41, { klass: 1232, ttl: 0, data: Buffer.alloc(0) }),
    ] }),
    response(request, { answers: [answer], tail: Buffer.from([0]) }),
  ];
  for (const packet of malformed) {
    cache.set(request, packet, "scope", cache.generation);
    assert.equal(cache.get(request, "scope"), undefined);
  }

  const validOpt = response(request, { answers: [answer], additionals: [
    record(41, { klass: 1232, ttl: 0, data: Buffer.alloc(0) }),
  ] });
  cache.set(request, validOpt, "valid-opt", cache.generation);
  assert.ok(cache.get(request, "valid-opt"));

  const wrongResponseId = response(request, { answers: [answer] });
  wrongResponseId.writeUInt16BE(0x9999, 0);
  cache.set(request, wrongResponseId, "scope", cache.generation);
  assert.equal(cache.get(request, "scope"), undefined);
});

test("DNS response cache honors negative SOA TTLs and bypasses zero-TTL caches", () => {
  const cache = new DnsResponseCache(20);
  const request = query();
  const negative = response(request, { flags: 0x8183, authorities: [soaRecord(40, 5)] });
  cache.set(request, negative, "scope", cache.generation);
  const cached = cache.get(request, "scope");
  assert.ok(cached);
  assert.equal(cached.readUInt32BE(questionEnd(request) + 6), 5);

  const noSoa = response(request, { flags: 0x8183, authorities: [record(2)] });
  cache.set(request, noSoa, "missing-soa", cache.generation);
  assert.equal(cache.get(request, "missing-soa"), undefined);
  const zeroMinimum = response(request, { flags: 0x8183, authorities: [soaRecord(40, 0)] });
  cache.set(request, zeroMinimum, "zero-negative-ttl", cache.generation);
  assert.equal(cache.get(request, "zero-negative-ttl"), undefined);

  const multipleSoas = response(request, { flags: 0x8183, authorities: [soaRecord(40, 30), soaRecord(10, 5)] });
  cache.set(request, multipleSoas, "multiple-soas", cache.generation);
  const multipleCached = cache.get(request, "multiple-soas");
  assert.ok(multipleCached);
  assert.equal(multipleCached.readUInt32BE(questionEnd(request) + soaRecord(40, 30).length + 6), 5);

  for (const data of [
    (() => { const value = Buffer.alloc(24); value.writeUInt16BE(0xc0ff, 0); value.writeUInt16BE(0xc00c, 2); return value; })(),
    (() => { const value = Buffer.alloc(24); value.writeUInt16BE(0xc00c, 0); value.writeUInt16BE(0xc0ff, 2); return value; })(),
    (() => { const value = Buffer.alloc(23); value.writeUInt16BE(0xc00c, 0); value.writeUInt16BE(0xc00c, 2); return value; })(),
  ]) {
    cache.set(request, response(request, { flags: 0x8183, authorities: [record(6, { data })] }),
      `malformed-soa-${data.length}-${data.readUInt16BE(0)}`, cache.generation);
    assert.equal(cache.get(request, `malformed-soa-${data.length}-${data.readUInt16BE(0)}`), undefined);
  }

  const positiveWithSoa = response(request, { answers: [record(1, { ttl: 40 })], authorities: [soaRecord(60, 2)] });
  cache.set(request, positiveWithSoa, "positive-with-soa", cache.generation);
  const positiveCached = cache.get(request, "positive-with-soa");
  assert.ok(positiveCached);
  assert.equal(positiveCached.readUInt32BE(questionEnd(request) + 16 + 6), 20);

  const disabled = new DnsResponseCache(0);
  disabled.set(request, response(request, { answers: [record(1)] }), "scope", disabled.generation);
  assert.equal(disabled.get(request, "scope"), undefined);
});

test("DNS response cache refreshes entries and evicts the oldest key at capacity", () => {
  const cache = new DnsResponseCache();
  const first = query(1, "q0.example");
  const firstResponse = response(first, { answers: [record(1)] });
  cache.set(first, firstResponse, "scope", cache.generation);
  cache.set(first, response(first, { answers: [record(1, { ttl: 90 })] }), "scope", cache.generation);
  assert.ok(cache.get(first, "scope"));

  let last = first;
  for (let index = 1; index <= 4096; index += 1) {
    last = query(index + 1, `q${index}.example`);
    cache.set(last, response(last, { answers: [record(1)] }), "scope", cache.generation);
  }
  assert.equal(cache.get(first, "scope"), undefined);
  assert.ok(cache.get(last, "scope"));

  const tooLargeScope = "x".repeat(4_194_300);
  const bounded = new DnsResponseCache();
  const request = query();
  bounded.set(request, response(request, { answers: [record(1)] }), tooLargeScope, bounded.generation);
  assert.equal(bounded.get(request, tooLargeScope), undefined);
});
