import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";

const envelopeFormat = "kubernetes-typescript-storage/v1";

export interface StorageEncryptionKey {
  id: string;
  key: Buffer | Uint8Array;
}

export interface StorageValueTransformer {
  initialize?(): Promise<void>;
  encode(plaintext: Buffer, context: string): Buffer | Promise<Buffer>;
  decode(encoded: Buffer, context: string): Buffer | Promise<Buffer>;
  requiresMigration(encoded: Buffer, context: string): boolean | Promise<boolean>;
  // Whether an update must rewrite this value even when its object is unchanged. Defaults to requiresMigration.
  isStale?(encoded: Buffer, context: string): boolean | Promise<boolean>;
  close?(): void | Promise<void>;
}

interface EncryptionEnvelope {
  format: typeof envelopeFormat;
  keyId: string;
  iv: string;
  ciphertext: string;
  tag: string;
}

function encryptionEnvelope(value: Buffer): EncryptionEnvelope | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value.toString("utf8")) as unknown;
  } catch {
    return undefined;
  }
  if (
    typeof parsed !== "object" ||
    parsed === null ||
    (parsed as Record<string, unknown>).format !== envelopeFormat
  ) return undefined;
  const record = parsed as Record<string, unknown>;
  if (
    typeof record.keyId !== "string" ||
    typeof record.iv !== "string" ||
    typeof record.ciphertext !== "string" ||
    typeof record.tag !== "string"
  ) {
    throw new Error("encrypted storage envelope is incomplete");
  }
  return record as unknown as EncryptionEnvelope;
}

export class AesGcmStorageTransformer implements StorageValueTransformer {
  private readonly keys = new Map<string, Buffer>();
  readonly activeKeyId: string;

  constructor(keys: StorageEncryptionKey[]) {
    if (keys.length === 0) throw new Error("at least one storage encryption key is required");
    const activeKey = keys[0];
    if (activeKey === undefined) throw new Error("an active storage encryption key is required");
    this.activeKeyId = activeKey.id;
    for (const entry of keys) {
      if (!/^[A-Za-z0-9._-]{1,64}$/.test(entry.id)) {
        throw new Error("storage encryption key IDs must contain 1 to 64 letters, digits, dots, underscores, or dashes");
      }
      if (this.keys.has(entry.id)) throw new Error("storage encryption key IDs must be unique");
      const key = Buffer.from(entry.key);
      if (key.byteLength !== 32) throw new Error("AES-256-GCM storage encryption keys must be exactly 32 bytes");
      this.keys.set(entry.id, key);
    }
  }

  encode(plaintext: Buffer, context: string): Buffer {
    const key = this.keys.get(this.activeKeyId);
    if (key === undefined) throw new Error("active storage encryption key is unavailable");
    const iv = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", key, iv);
    cipher.setAAD(Buffer.from(context, "utf8"));
    const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
    const envelope: EncryptionEnvelope = {
      format: envelopeFormat,
      keyId: this.activeKeyId,
      iv: iv.toString("base64"),
      ciphertext: ciphertext.toString("base64"),
      tag: cipher.getAuthTag().toString("base64"),
    };
    return Buffer.from(JSON.stringify(envelope), "utf8");
  }

  decode(encoded: Buffer, context: string): Buffer {
    const envelope = encryptionEnvelope(encoded);
    if (envelope === undefined) return encoded;
    const key = this.keys.get(envelope.keyId);
    if (key === undefined) throw new Error("storage encryption key " + envelope.keyId + " is not configured");
    const iv = Buffer.from(envelope.iv, "base64");
    const ciphertext = Buffer.from(envelope.ciphertext, "base64");
    const tag = Buffer.from(envelope.tag, "base64");
    if (iv.byteLength !== 12 || tag.byteLength !== 16) {
      throw new Error("encrypted storage envelope has invalid AES-GCM parameters");
    }
    const decipher = createDecipheriv("aes-256-gcm", key, iv);
    decipher.setAAD(Buffer.from(context, "utf8"));
    decipher.setAuthTag(tag);
    return Buffer.concat([decipher.update(ciphertext), decipher.final()]);
  }

  recognizes(encoded: Buffer): boolean {
    return encryptionEnvelope(encoded) !== undefined;
  }

  requiresMigration(encoded: Buffer, _context: string): boolean {
    const envelope = encryptionEnvelope(encoded);
    return envelope === undefined || envelope.keyId !== this.activeKeyId;
  }
}
