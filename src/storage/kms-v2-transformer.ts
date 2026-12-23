import { createHash, createCipheriv, createDecipheriv, createHmac, randomBytes, randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import type { StorageValueTransformer } from "./storage-encryption.js";

const kmsPrefix = "k8s:enc:kms:v2:";
const seedSourceType = 1;
const legacyKeySourceType = 0;
const maximumKeyIdBytes = 1024;
const maximumEncryptedSeedBytes = 1024;
const maximumAnnotationBytes = 32 * 1024;
const seedLifetimeMs = 3 * 60 * 1000;
const maximumSeedCacheEntries = 16;
const decryptionCacheTtlMs = 24 * 60 * 60 * 1000;

interface KmsV2TransformerOptions {
  name: string;
  endpoint: string;
  timeoutMs?: number;
}

interface KmsStatusResponse {
  version?: unknown;
  healthz?: unknown;
  key_id?: unknown;
}

interface KmsEncryptResponse {
  ciphertext?: unknown;
  key_id?: unknown;
  annotations?: unknown;
}

interface KmsDecryptResponse {
  plaintext?: unknown;
}

interface KmsEncryptedObject {
  encryptedData: Buffer;
  keyID: string;
  encryptedDEKSource: Buffer;
  annotations: Map<string, Buffer>;
  encryptedDEKSourceType: number;
}

interface CachedSeed {
  keyID: string;
  encryptedSource: Buffer;
  annotations: Map<string, Buffer>;
  plaintext: Buffer;
  expiresAt: number;
}

interface CachedDecryptionSource {
  plaintext: Buffer;
  expiresAt: number;
}

const serviceProtoPath = fileURLToPath(new URL("../../upstream/v1.37/kms-v2/service.proto", import.meta.url));
const packageDefinition = protoLoader.loadSync(serviceProtoPath, {
  keepCase: true,
});
const kmsPackage = grpc.loadPackageDefinition(packageDefinition).v2 as unknown as {
  KeyManagementService: grpc.ServiceClientConstructor;
};

function writeVarint(value: number): Buffer {
  if (!Number.isSafeInteger(value) || value < 0) throw new Error("KMS encrypted object contains an invalid protobuf integer");
  const bytes: number[] = [];
  let remaining = value;
  while (remaining >= 0x80) {
    bytes.push((remaining & 0x7f) | 0x80);
    remaining = Math.floor(remaining / 128);
  }
  bytes.push(remaining);
  return Buffer.from(bytes);
}

function writeBytesField(field: number, value: Buffer): Buffer {
  return Buffer.concat([writeVarint((field << 3) | 2), writeVarint(value.byteLength), value]);
}

function writeStringField(field: number, value: string): Buffer {
  return writeBytesField(field, Buffer.from(value, "utf8"));
}

function readVarint(value: Buffer, offset: { current: number }): number {
  let result = 0;
  let multiplier = 1;
  for (let index = 0; index < 10; index += 1) {
    const byte = value[offset.current];
    if (byte === undefined) throw new Error("KMS encrypted object has a truncated protobuf integer");
    offset.current += 1;
    result += (byte & 0x7f) * multiplier;
    if ((byte & 0x80) === 0) {
      if (!Number.isSafeInteger(result)) throw new Error("KMS encrypted object protobuf integer is too large");
      return result;
    }
    multiplier *= 128;
  }
  throw new Error("KMS encrypted object has an invalid protobuf integer");
}

function readLengthDelimited(value: Buffer, offset: { current: number }): Buffer {
  const length = readVarint(value, offset);
  const end = offset.current + length;
  if (end > value.byteLength) throw new Error("KMS encrypted object has a truncated protobuf field");
  const field = value.subarray(offset.current, end);
  offset.current = end;
  return field;
}

function skipField(value: Buffer, offset: { current: number }, wireType: number): void {
  if (wireType === 0) {
    readVarint(value, offset);
    return;
  }
  if (wireType === 1) {
    offset.current += 8;
  } else if (wireType === 2) {
    readLengthDelimited(value, offset);
    return;
  } else if (wireType === 5) {
    offset.current += 4;
  } else {
    throw new Error("KMS encrypted object has an unsupported protobuf field");
  }
  if (offset.current > value.byteLength) throw new Error("KMS encrypted object has a truncated protobuf field");
}

function parseAnnotation(value: Buffer): [string, Buffer] {
  const offset = { current: 0 };
  let key = "";
  let annotation: Buffer = Buffer.alloc(0);
  while (offset.current < value.byteLength) {
    const tag = readVarint(value, offset);
    const field = tag >>> 3;
    const wireType = tag & 7;
    if (field === 1 && wireType === 2) key = readLengthDelimited(value, offset).toString("utf8");
    else if (field === 2 && wireType === 2) annotation = readLengthDelimited(value, offset);
    else skipField(value, offset, wireType);
  }
  return [key, annotation];
}

function validateAnnotations(annotations: Map<string, Buffer>): void {
  let size = 0;
  for (const [key, value] of annotations) {
    if (!/^(?=.{1,253}$)(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$/.test(key)) {
      throw new Error("KMS annotations must use fully qualified DNS names");
    }
    size += Buffer.byteLength(key, "utf8") + value.byteLength;
  }
  if (size >= maximumAnnotationBytes) throw new Error("KMS annotations exceed 32 KiB");
}

function encodeEncryptedObject(value: KmsEncryptedObject): Buffer {
  const fields = [
    writeBytesField(1, value.encryptedData),
    writeStringField(2, value.keyID),
    writeBytesField(3, value.encryptedDEKSource),
  ];
  const entries = [...value.annotations.entries()].sort(([left], [right]) => left.localeCompare(right));
  for (const [key, annotation] of entries) {
    const entry = Buffer.concat([writeStringField(1, key), writeBytesField(2, annotation)]);
    fields.push(writeBytesField(4, entry));
  }
  if (value.encryptedDEKSourceType !== 0) fields.push(Buffer.concat([writeVarint(5 << 3), writeVarint(value.encryptedDEKSourceType)]));
  return Buffer.concat(fields);
}

function decodeEncryptedObject(value: Buffer): KmsEncryptedObject {
  const result: KmsEncryptedObject = {
    encryptedData: Buffer.alloc(0),
    keyID: "",
    encryptedDEKSource: Buffer.alloc(0),
    annotations: new Map(),
    encryptedDEKSourceType: legacyKeySourceType,
  };
  const offset = { current: 0 };
  while (offset.current < value.byteLength) {
    const tag = readVarint(value, offset);
    const field = tag >>> 3;
    const wireType = tag & 7;
    if (field === 0) throw new Error("KMS encrypted object has an invalid protobuf field");
    if (field === 1 && wireType === 2) result.encryptedData = readLengthDelimited(value, offset);
    else if (field === 2 && wireType === 2) result.keyID = readLengthDelimited(value, offset).toString("utf8");
    else if (field === 3 && wireType === 2) result.encryptedDEKSource = readLengthDelimited(value, offset);
    else if (field === 4 && wireType === 2) {
      const [key, annotation] = parseAnnotation(readLengthDelimited(value, offset));
      result.annotations.set(key, annotation);
    } else if (field === 5 && wireType === 0) result.encryptedDEKSourceType = readVarint(value, offset);
    else skipField(value, offset, wireType);
  }
  if (result.encryptedData.byteLength === 0) throw new Error("KMS encrypted object has no encrypted data");
  if (result.keyID === "" || Buffer.byteLength(result.keyID, "utf8") >= maximumKeyIdBytes) {
    throw new Error("KMS encrypted object has an invalid key ID");
  }
  if (result.encryptedDEKSource.byteLength === 0 || result.encryptedDEKSource.byteLength >= maximumEncryptedSeedBytes) {
    throw new Error("KMS encrypted object has an invalid encrypted DEK source");
  }
  if (result.encryptedDEKSourceType !== legacyKeySourceType && result.encryptedDEKSourceType !== seedSourceType) {
    throw new Error("KMS encrypted object uses an unsupported DEK source type");
  }
  validateAnnotations(result.annotations);
  return result;
}

function annotationsFromResponse(value: unknown): Map<string, Buffer> {
  if (value === undefined || value === null) return new Map();
  if (typeof value !== "object" || Array.isArray(value)) throw new Error("KMS Encrypt returned invalid annotations");
  const annotations = new Map<string, Buffer>();
  for (const [key, annotation] of Object.entries(value)) {
    if (!Buffer.isBuffer(annotation) && !(annotation instanceof Uint8Array)) {
      throw new Error("KMS Encrypt returned a non-binary annotation");
    }
    annotations.set(key, Buffer.from(annotation));
  }
  validateAnnotations(annotations);
  return annotations;
}

function deriveSeedKey(seed: Buffer, info: Buffer): Buffer {
  if (seed.byteLength < 32 || info.byteLength !== 32) throw new Error("KMS v2 seed material has an invalid size");
  return createHmac("sha256", seed).update(info).update(Buffer.from([1])).digest();
}

function encryptAesGcm(key: Buffer, plaintext: Buffer, context: string): Buffer {
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, nonce);
  cipher.setAAD(Buffer.from(context, "utf8"));
  return Buffer.concat([nonce, cipher.update(plaintext), cipher.final(), cipher.getAuthTag()]);
}

function decryptAesGcm(key: Buffer, value: Buffer, context: string): Buffer {
  if (key.byteLength !== 32 || value.byteLength < 28) throw new Error("KMS v2 encrypted data has invalid AES-GCM parameters");
  const nonce = value.subarray(0, 12);
  const tag = value.subarray(value.byteLength - 16);
  const ciphertext = value.subarray(12, value.byteLength - 16);
  const decipher = createDecipheriv("aes-256-gcm", key, nonce);
  decipher.setAAD(Buffer.from(context, "utf8"));
  decipher.setAuthTag(tag);
  return Buffer.concat([decipher.update(ciphertext), decipher.final()]);
}

function cloneAnnotations(value: Map<string, Buffer>): Map<string, Buffer> {
  return new Map([...value.entries()].map(([key, annotation]) => [key, Buffer.from(annotation)]));
}

export class KmsV2StorageTransformer implements StorageValueTransformer {
  readonly kind = "kms" as const;
  readonly name: string;
  readonly endpoint: string;
  private readonly timeoutMs: number;
  private readonly client: grpc.Client;
  private readonly seedCache = new Map<string, CachedSeed>();
  private readonly decryptionCache = new Map<string, CachedDecryptionSource>();
  private currentKeyID: string | undefined;
  private healthy = false;
  private initialized = false;
  private closed = false;
  private pollTimer: NodeJS.Timeout | undefined;
  private lastStatusError: unknown;

  get isReady(): boolean {
    return this.healthy && this.currentKeyID !== undefined;
  }

  constructor(options: KmsV2TransformerOptions) {
    if (options.name.length === 0) throw new Error("KMS provider names must not be empty");
    if (!options.endpoint.startsWith("unix://")) {
      throw new Error("KMS v2 endpoints must use a Unix domain socket URL");
    }
    this.name = options.name;
    this.endpoint = options.endpoint;
    this.timeoutMs = options.timeoutMs ?? 3_000;
    if (!Number.isSafeInteger(this.timeoutMs) || this.timeoutMs < 1) throw new Error("KMS timeout must be a positive integer in milliseconds");
    this.client = new kmsPackage.KeyManagementService(
      this.endpoint,
      grpc.credentials.createInsecure(),
    ) as grpc.Client;
  }

  async initialize(): Promise<void> {
    if (this.initialized) return;
    this.initialized = true;
    try {
      await this.refreshStatus();
      await this.getWriteSeed();
    } catch (error) {
      this.healthy = false;
      this.lastStatusError = error;
    }
    this.scheduleStatusPoll(this.healthy ? 60_000 : 10_000);
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.pollTimer !== undefined) clearTimeout(this.pollTimer);
    this.pollTimer = undefined;
    this.client.close();
    this.seedCache.clear();
    this.decryptionCache.clear();
  }

  recognizes(encoded: Buffer): boolean {
    return encoded.subarray(0, Buffer.byteLength(this.prefix())).toString("utf8") === this.prefix();
  }

  async encode(plaintext: Buffer, context: string): Promise<Buffer> {
    // Keep using a recent key for a few minutes while the plugin is unavailable.
    if (this.cachedWriteSeed() === undefined) await this.ensureReady();
    const seed = await this.getWriteSeed();
    const info = randomBytes(32);
    const key = deriveSeedKey(seed.plaintext, info);
    const encryptedData = Buffer.concat([info, encryptAesGcm(key, plaintext, context)]);
    const encoded = encodeEncryptedObject({
      encryptedData,
      keyID: seed.keyID,
      encryptedDEKSource: seed.encryptedSource,
      annotations: seed.annotations,
      encryptedDEKSourceType: seedSourceType,
    });
    return Buffer.concat([Buffer.from(this.prefix(), "utf8"), encoded]);
  }

  async decode(encoded: Buffer, context: string): Promise<Buffer> {
    const value = decodeEncryptedObject(this.payload(encoded));
    const source = await this.getDecryptionSource(value);
    const key = value.encryptedDEKSourceType === seedSourceType
      ? deriveSeedKey(source, value.encryptedData.subarray(0, 32))
      : source;
    const encryptedData = value.encryptedDEKSourceType === seedSourceType
      ? value.encryptedData.subarray(32)
      : value.encryptedData;
    return decryptAesGcm(key, encryptedData, context);
  }

  async requiresMigration(encoded: Buffer, _context: string): Promise<boolean> {
    await this.ensureReady();
    if (!this.recognizes(encoded)) return true;
    const value = decodeEncryptedObject(this.payload(encoded));
    return value.keyID !== this.currentKeyID || value.encryptedDEKSourceType !== seedSourceType;
  }

  private prefix(): string {
    return kmsPrefix + this.name + ":";
  }

  private payload(encoded: Buffer): Buffer {
    if (!this.recognizes(encoded)) throw new Error("stored value does not use KMS provider " + this.name);
    return encoded.subarray(Buffer.byteLength(this.prefix()));
  }

  private async ensureReady(): Promise<void> {
    if (!this.initialized) await this.initialize();
    if (!this.healthy || this.currentKeyID === undefined) {
      const detail = this.lastStatusError instanceof Error ? ": " + this.lastStatusError.message : "";
      throw new Error("KMS provider " + this.name + " is unhealthy" + detail);
    }
  }

  private async refreshStatus(): Promise<void> {
    try {
      const response = await this.call<KmsStatusResponse>("status", {});
      if (response.version !== "v2" && response.version !== "v2beta1") {
        throw new Error("KMS provider " + this.name + " returned an unsupported protocol version");
      }
      if (response.healthz !== "ok") throw new Error("KMS provider " + this.name + " health status is " + String(response.healthz ?? "unknown"));
      if (typeof response.key_id !== "string" || response.key_id === "" || Buffer.byteLength(response.key_id, "utf8") >= maximumKeyIdBytes) {
        throw new Error("KMS provider " + this.name + " returned an invalid key ID");
      }
      this.currentKeyID = response.key_id;
      this.healthy = true;
      this.lastStatusError = undefined;
    } catch (error) {
      this.healthy = false;
      this.lastStatusError = error;
      throw error;
    }
  }

  private scheduleStatusPoll(delayMs: number): void {
    if (this.closed) return;
    this.pollTimer = setTimeout(() => {
      void this.pollStatus();
    }, delayMs);
    this.pollTimer.unref();
  }

  private async pollStatus(): Promise<void> {
    try {
      await this.refreshStatus();
      await this.getWriteSeed();
      this.scheduleStatusPoll(60_000);
    } catch (error) {
      this.healthy = false;
      this.lastStatusError = error;
      this.scheduleStatusPoll(10_000);
    }
  }

  private cachedWriteSeed(): CachedSeed | undefined {
    const cached = this.currentKeyID === undefined ? undefined : this.seedCache.get(this.currentKeyID);
    return cached !== undefined && cached.expiresAt > Date.now() ? cached : undefined;
  }

  private async getWriteSeed(): Promise<CachedSeed & { plaintext: Buffer }> {
    const keyID = this.currentKeyID;
    if (keyID === undefined) throw new Error("KMS provider has no active key ID");
    const cached = this.cachedWriteSeed();
    if (cached !== undefined) {
      this.seedCache.delete(keyID);
      this.seedCache.set(keyID, cached);
      return { ...cached, plaintext: Buffer.from(cached.plaintext) };
    }
    const plaintext = randomBytes(32);
    const response = await this.call<KmsEncryptResponse>("encrypt", {
      plaintext,
      uid: randomUUID(),
    });
    if (!Buffer.isBuffer(response.ciphertext) || response.ciphertext.byteLength === 0 || response.ciphertext.byteLength >= maximumEncryptedSeedBytes) {
      throw new Error("KMS Encrypt must return a non-empty ciphertext smaller than 1 KiB");
    }
    if (typeof response.key_id !== "string" || response.key_id === "" || Buffer.byteLength(response.key_id, "utf8") >= maximumKeyIdBytes) {
      throw new Error("KMS Encrypt returned an invalid key ID");
    }
    const annotations = annotationsFromResponse(response.annotations);
    if (response.key_id !== this.currentKeyID) {
      await this.refreshStatus();
      if (response.key_id !== this.currentKeyID) {
        throw new Error("KMS Encrypt key ID does not match the provider status key ID");
      }
    }
    const entry: CachedSeed = {
      keyID: response.key_id,
      encryptedSource: Buffer.from(response.ciphertext),
      annotations,
      plaintext: Buffer.from(plaintext),
      expiresAt: Date.now() + seedLifetimeMs,
    };
    this.seedCache.delete(entry.keyID);
    this.seedCache.set(entry.keyID, entry);
    while (this.seedCache.size > maximumSeedCacheEntries) {
      const oldest = this.seedCache.keys().next().value as string | undefined;
      if (oldest === undefined) break;
      this.seedCache.delete(oldest);
    }
    return { ...entry, plaintext };
  }

  private async getDecryptionSource(value: KmsEncryptedObject): Promise<Buffer> {
    const hash = createHash("sha256");
    hash.update(value.keyID);
    hash.update(value.encryptedDEKSource);
    for (const [key, annotation] of [...value.annotations.entries()].sort(([left], [right]) => left.localeCompare(right))) {
      hash.update(key);
      hash.update(annotation);
    }
    const cacheKey = hash.digest("hex");
    const cached = this.decryptionCache.get(cacheKey);
    if (cached !== undefined && cached.expiresAt > Date.now()) {
      this.decryptionCache.delete(cacheKey);
      this.decryptionCache.set(cacheKey, cached);
      return Buffer.from(cached.plaintext);
    }
    this.decryptionCache.delete(cacheKey);
    // A key that is already known does not need the plugin.
    await this.ensureReady();
    const plaintext = await this.decryptSource(value.keyID, value.encryptedDEKSource, value.annotations);
    if (plaintext.byteLength !== 32) throw new Error("KMS Decrypt returned a DEK source that is not 32 bytes");
    const now = Date.now();
    for (const [key, entry] of this.decryptionCache) {
      if (entry.expiresAt <= now) this.decryptionCache.delete(key);
    }
    this.decryptionCache.set(cacheKey, { plaintext: Buffer.from(plaintext), expiresAt: now + decryptionCacheTtlMs });
    return plaintext;
  }

  private async decryptSource(keyID: string, ciphertext: Buffer, annotations: Map<string, Buffer>): Promise<Buffer> {
    const response = await this.call<KmsDecryptResponse>("decrypt", {
      ciphertext,
      uid: randomUUID(),
      key_id: keyID,
      annotations: Object.fromEntries(cloneAnnotations(annotations)),
    });
    if (!Buffer.isBuffer(response.plaintext)) throw new Error("KMS Decrypt returned no plaintext");
    return Buffer.from(response.plaintext);
  }

  private call<T>(method: "status" | "encrypt" | "decrypt", request: Record<string, unknown>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const client = this.client as unknown as Record<
        string,
        (request: Record<string, unknown>, options: grpc.CallOptions, callback: (error: grpc.ServiceError | null, response?: T) => void) => grpc.ClientUnaryCall
      >;
      const invoke = client[method];
      if (invoke === undefined) {
        reject(new Error("KMS v2 client does not implement " + method));
        return;
      }
      invoke.call(this.client, request, { deadline: Date.now() + this.timeoutMs }, (error, response) => {
        if (error !== null) reject(error);
        else if (response === undefined) reject(new Error("KMS " + method + " returned an empty response"));
        else resolve(response);
      });
    });
  }
}
