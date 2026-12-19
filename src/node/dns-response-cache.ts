interface QueryShape {
  questionEnd: number;
  type: number;
}

interface CachedResponse {
  packet: Buffer;
  ttlOffsets: number[];
  storedAt: number;
  expiresAt: number;
  size: number;
}

const MAX_ENTRIES = 4096;
const MAX_BYTES = 8 * 1024 * 1024;

function nameEnd(packet: Buffer, start: number, compression: boolean): number | undefined {
  let cursor = start;
  let length = 0;
  while (cursor < packet.length) {
    const label = packet[cursor];
    if (label === undefined) return undefined;
    if ((label & 0xc0) === 0xc0) {
      if (!compression || cursor + 1 >= packet.length) return undefined;
      const pointer = ((label & 0x3f) << 8) | (packet[cursor + 1] ?? 0);
      return pointer >= 12 && pointer < cursor ? cursor + 2 : undefined;
    }
    if (label > 63 || cursor + 1 + label > packet.length) return undefined;
    cursor += 1 + label;
    length += 1 + label;
    if (length > 255) return undefined;
    if (label === 0) return cursor;
  }
  return undefined;
}

function queryShape(packet: Buffer): QueryShape | undefined {
  if (packet.length < 17 || packet.length > 4096 || (packet.readUInt16BE(2) & ~0x0130) !== 0 ||
      packet.readUInt16BE(4) !== 1 || packet.readUInt16BE(6) !== 0 || packet.readUInt16BE(8) !== 0) return undefined;
  const additional = packet.readUInt16BE(10);
  if (additional > 1) return undefined;
  const end = nameEnd(packet, 12, false);
  if (end === undefined || end + 4 > packet.length || packet.readUInt16BE(end + 2) !== 1) return undefined;
  const type = packet.readUInt16BE(end);
  if (type === 0 || type >= 249) return undefined;
  const questionEnd = end + 4;
  if (additional === 0) return questionEnd === packet.length ? { questionEnd, type } : undefined;
  // Options can contain client-specific data, so only cache plain EDNS queries.
  if (questionEnd + 11 !== packet.length || packet[questionEnd] !== 0 ||
      packet.readUInt16BE(questionEnd + 1) !== 41 ||
      (packet.readUInt32BE(questionEnd + 5) & 0xffff7fff) !== 0 ||
      packet.readUInt16BE(questionEnd + 9) !== 0) return undefined;
  return { questionEnd, type };
}

function cacheKey(query: Buffer, scope: string): string {
  return scope + "/" + query.subarray(2).toString("base64");
}

export class DnsResponseCache {
  private readonly entries = new Map<string, CachedResponse>();
  private bytes = 0;
  private revision = 0;

  constructor(private readonly maxTtlSeconds = 30) {
    if (!Number.isSafeInteger(maxTtlSeconds) || maxTtlSeconds < 0 || maxTtlSeconds > 86_400) {
      throw new Error("DNS cache TTL must be an integer from 0 to 86400 seconds");
    }
  }

  get generation(): number {
    return this.revision;
  }

  clear(): void {
    this.entries.clear();
    this.bytes = 0;
    this.revision += 1;
  }

  get(query: Buffer, scope: string): Buffer | undefined {
    if (this.maxTtlSeconds === 0 || queryShape(query) === undefined) return undefined;
    const key = cacheKey(query, scope);
    const entry = this.entries.get(key);
    if (entry === undefined) return undefined;
    const now = performance.now();
    this.entries.delete(key);
    if (now >= entry.expiresAt) {
      this.bytes -= entry.size;
      return undefined;
    }
    this.entries.set(key, entry);
    const response = Buffer.from(entry.packet);
    response.writeUInt16BE(query.readUInt16BE(0), 0);
    const age = Math.floor((now - entry.storedAt) / 1000);
    for (const offset of entry.ttlOffsets) response.writeUInt32BE(response.readUInt32BE(offset) - age, offset);
    return response;
  }

  set(query: Buffer, response: Buffer, scope: string, generation: number): void {
    if (this.maxTtlSeconds === 0 || generation !== this.revision) return;
    const shape = queryShape(query);
    if (shape === undefined || response.length < shape.questionEnd || response.length > 65_535 ||
        response.readUInt16BE(0) !== query.readUInt16BE(0) || response.readUInt16BE(4) !== 1 ||
        !response.subarray(12, shape.questionEnd).equals(query.subarray(12, shape.questionEnd))) return;
    const flags = response.readUInt16BE(2);
    const rcode = flags & 15;
    if ((flags & 0xfa00) !== 0x8000 || (rcode !== 0 && rcode !== 3)) return;
    const answerCount = response.readUInt16BE(6);
    const authorityCount = response.readUInt16BE(8);
    const total = answerCount + authorityCount + response.readUInt16BE(10);
    const offsets: number[] = [];
    const soaOffsets = new Set<number>();
    let negativeTtl: number | undefined;
    let hasAnswer = false;
    let optSeen = false;
    let cursor = shape.questionEnd;
    for (let index = 0; index < total; index += 1) {
      const ownerEnd = nameEnd(response, cursor, true);
      if (ownerEnd === undefined || ownerEnd + 10 > response.length) return;
      const type = response.readUInt16BE(ownerEnd);
      const klass = response.readUInt16BE(ownerEnd + 2);
      const ttlOffset = ownerEnd + 4;
      const ttl = response.readUInt32BE(ttlOffset);
      const dataEnd = ownerEnd + 10 + response.readUInt16BE(ownerEnd + 8);
      cursor = ownerEnd + 10;
      if (dataEnd > response.length) return;
      if (type === 41) {
        if (index < answerCount + authorityCount || optSeen || klass < 512 ||
            (ttl & 0xffff7fff) !== 0 || cursor !== dataEnd) return;
        optSeen = true;
      } else {
        if (klass !== 1 || type === 0 || type === 24 || type === 249 || type === 250 || ttl === 0) return;
        offsets.push(ttlOffset);
        if (index < answerCount && type === shape.type) hasAnswer = true;
        if (index >= answerCount && index < answerCount + authorityCount && type === 6) {
          const primaryEnd = nameEnd(response, cursor, true);
          const mailboxEnd = primaryEnd === undefined ? undefined : nameEnd(response, primaryEnd, true);
          if (mailboxEnd === undefined || mailboxEnd + 20 !== dataEnd) return;
          const minimum = response.readUInt32BE(mailboxEnd + 16);
          const ttlLimit = Math.min(ttl, minimum);
          negativeTtl = negativeTtl === undefined ? ttlLimit : Math.min(negativeTtl, ttlLimit);
          soaOffsets.add(ttlOffset);
        }
      }
      cursor = dataEnd;
    }
    if (cursor !== response.length || offsets.length === 0) return;
    const negative = rcode === 3 || !hasAnswer;
    if (negative && (negativeTtl === undefined || negativeTtl === 0)) return;
    const packet = Buffer.from(response);
    let lifetime = this.maxTtlSeconds;
    for (const offset of offsets) {
      const ttl = Math.min(packet.readUInt32BE(offset), this.maxTtlSeconds,
        negative && soaOffsets.has(offset) ? negativeTtl ?? 0 : this.maxTtlSeconds);
      packet.writeUInt32BE(ttl, offset);
      lifetime = Math.min(lifetime, ttl);
    }
    if (lifetime === 0) return;
    const key = cacheKey(query, scope);
    const size = packet.length + key.length * 2;
    if (size > MAX_BYTES) return;
    const previous = this.entries.get(key);
    if (previous !== undefined) {
      this.entries.delete(key);
      this.bytes -= previous.size;
    }
    while (this.entries.size >= MAX_ENTRIES || this.bytes + size > MAX_BYTES) {
      const oldest = this.entries.entries().next().value as [string, CachedResponse] | undefined;
      if (oldest === undefined) break;
      this.entries.delete(oldest[0]);
      this.bytes -= oldest[1].size;
    }
    const storedAt = performance.now();
    this.entries.set(key, { packet, ttlOffsets: offsets, storedAt, expiresAt: storedAt + lifetime * 1000, size });
    this.bytes += size;
  }
}
