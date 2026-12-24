import { createCipheriv, createDecipheriv, randomBytes, type CipherGCMTypes } from "node:crypto";
import { KmsV2StorageTransformer } from "./kms-v2-transformer.js";
import type { StorageValueTransformer } from "./storage-encryption.js";
import { parseGoYamlConfiguration } from "../util/go-yaml.js";

const encryptedMarker = Buffer.from("k8s:enc:", "utf8");
const aesGcmPrefix = "k8s:enc:aesgcm:v1:";

interface EncryptionProvider extends StorageValueTransformer {
  readonly kind: "identity" | "aesgcm" | "kms" | "legacy";
  recognizes(encoded: Buffer): boolean;
}

interface ResourceSelector {
  source: string;
  resource: string;
  group: string;
}

interface ResourceProviderChain {
  selectors: ResourceSelector[];
  providers: EncryptionProvider[];
}

interface ResourcePath {
  resource: string;
  group: string;
}

function record(value: unknown, message: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error(message);
  return value as Record<string, unknown>;
}

function isEncryptedMarker(value: Buffer): boolean {
  return value.subarray(0, encryptedMarker.byteLength).equals(encryptedMarker);
}

function selector(value: string): ResourceSelector {
  if (value === "*" || value === "*.*") return { source: value, resource: "*", group: "*" };
  if (value === "*.") return { source: value, resource: "*", group: "" };
  const separator = value.indexOf(".");
  if (separator < 0) return { source: value, resource: value, group: "" };
  const resource = value.slice(0, separator);
  const group = value.slice(separator + 1);
  if (group === "") throw new Error("encryption resource selectors must use resource.group or *.group form");
  return { source: value, resource: resource || "*", group };
}

function resourceFromContext(context: string): ResourcePath | undefined {
  const segments = context.split("/").filter((part) => part !== "");
  if (segments.length < 5) return undefined;
  const [groupSegment, , resourceSegment] = segments.slice(-5);
  if (groupSegment === undefined || resourceSegment === undefined) return undefined;
  try {
    const group = decodeURIComponent(groupSegment);
    return {
      group: group === "core" ? "" : group,
      resource: decodeURIComponent(resourceSegment),
    };
  } catch {
    return undefined;
  }
}

function selectorMatches(value: ResourceSelector, resource: ResourcePath): boolean {
  return (value.resource === "*" || value.resource === resource.resource) &&
    (value.group === "*" || value.group === resource.group);
}

class IdentityProvider implements EncryptionProvider {
  readonly kind = "identity" as const;

  recognizes(encoded: Buffer): boolean {
    return !isEncryptedMarker(encoded);
  }

  encode(plaintext: Buffer): Buffer {
    return plaintext;
  }

  decode(encoded: Buffer): Buffer {
    if (isEncryptedMarker(encoded)) throw new Error("identity provider cannot decode an encrypted storage value");
    return encoded;
  }

  requiresMigration(encoded: Buffer): boolean {
    return isEncryptedMarker(encoded);
  }
}

class LegacyProviderAdapter implements EncryptionProvider {
  readonly kind = "legacy" as const;

  constructor(private readonly transformer: StorageValueTransformer) {}

  recognizes(encoded: Buffer): boolean {
    const recognizer = this.transformer as StorageValueTransformer & { recognizes?: (value: Buffer) => boolean };
    if (typeof recognizer.recognizes !== "function") return false;
    try {
      return recognizer.recognizes(encoded);
    } catch {
      return false;
    }
  }

  encode(plaintext: Buffer, context: string): Buffer | Promise<Buffer> {
    return this.transformer.encode(plaintext, context);
  }

  decode(encoded: Buffer, context: string): Buffer | Promise<Buffer> {
    return this.transformer.decode(encoded, context);
  }

  requiresMigration(encoded: Buffer, context: string): boolean | Promise<boolean> {
    return this.transformer.requiresMigration(encoded, context);
  }

  initialize(): Promise<void> {
    return this.transformer.initialize?.() ?? Promise.resolve();
  }

  close(): void | Promise<void> {
    return this.transformer.close?.();
  }
}

interface AesGcmKey {
  name: string;
  key: Buffer;
}

class AesGcmProvider implements EncryptionProvider {
  readonly kind = "aesgcm" as const;
  readonly activeKey: AesGcmKey;
  private readonly keys = new Map<string, Buffer>();

  constructor(keys: AesGcmKey[]) {
    const activeKey = keys[0];
    if (activeKey === undefined) throw new Error("AES-GCM encryption requires at least one key");
    this.activeKey = activeKey;
    for (const entry of keys) {
      if (entry.name.length === 0) throw new Error("AES-GCM key names must not be empty");
      if (entry.key.byteLength !== 16 && entry.key.byteLength !== 24 && entry.key.byteLength !== 32) {
        throw new Error("AES-GCM encryption keys must be 16, 24, or 32 bytes");
      }
      if (this.keys.has(entry.name)) throw new Error("AES-GCM key names must be unique within a provider");
      this.keys.set(entry.name, Buffer.from(entry.key));
    }
  }

  recognizes(encoded: Buffer): boolean {
    const text = encoded.subarray(0, Math.min(encoded.byteLength, Buffer.byteLength(aesGcmPrefix))).toString("utf8");
    return text.startsWith(aesGcmPrefix);
  }

  encode(plaintext: Buffer, context: string): Buffer {
    const key = this.keys.get(this.activeKey.name);
    if (key === undefined) throw new Error("active AES-GCM encryption key is unavailable");
    const nonce = randomBytes(12);
    const algorithm = (key.byteLength === 16 ? "aes-128-gcm" : key.byteLength === 24 ? "aes-192-gcm" : "aes-256-gcm") as CipherGCMTypes;
    const cipher = createCipheriv(algorithm, key, nonce);
    cipher.setAAD(Buffer.from(context, "utf8"));
    const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final(), cipher.getAuthTag()]);
    return Buffer.concat([Buffer.from(aesGcmPrefix + this.activeKey.name + ":", "utf8"), nonce, ciphertext]);
  }

  decode(encoded: Buffer, context: string): Buffer {
    const matched = this.matchingKey(encoded);
    if (matched === undefined) throw new Error("AES-GCM storage key " + this.keyName(encoded) + " is not configured");
    const [keyName, key] = matched;
    const prefixSize = Buffer.byteLength(aesGcmPrefix + keyName + ":", "utf8");
    const value = encoded.subarray(prefixSize);
    if (value.byteLength < 28) throw new Error("AES-GCM encrypted storage value is truncated");
    const nonce = value.subarray(0, 12);
    const tag = value.subarray(value.byteLength - 16);
    const ciphertext = value.subarray(12, value.byteLength - 16);
    const algorithm = (key.byteLength === 16 ? "aes-128-gcm" : key.byteLength === 24 ? "aes-192-gcm" : "aes-256-gcm") as CipherGCMTypes;
    const decipher = createDecipheriv(algorithm, key, nonce);
    decipher.setAAD(Buffer.from(context, "utf8"));
    decipher.setAuthTag(tag);
    return Buffer.concat([decipher.update(ciphertext), decipher.final()]);
  }

  requiresMigration(encoded: Buffer): boolean {
    const matched = this.recognizes(encoded) ? this.matchingKey(encoded) : undefined;
    return matched === undefined || matched[0] !== this.activeKey.name;
  }

  private keyName(encoded: Buffer): string {
    if (!this.recognizes(encoded)) throw new Error("stored value does not use AES-GCM encryption");
    const remainder = encoded.subarray(Buffer.byteLength(aesGcmPrefix)).toString("utf8");
    const separator = remainder.indexOf(":");
    if (separator < 0) throw new Error("AES-GCM encrypted storage value has no key name");
    return remainder.slice(0, separator);
  }

  private matchingKey(encoded: Buffer): [string, Buffer] | undefined {
    for (const [name, key] of this.keys) {
      const prefix = Buffer.from(aesGcmPrefix + name + ":", "utf8");
      if (encoded.subarray(0, prefix.byteLength).equals(prefix)) return [name, key];
    }
    return undefined;
  }
}

function kmsTimeout(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string") throw new Error("KMS timeout must be a duration string");
  const part = /(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|ms|s|m|h)/gy;
  const multipliers: Record<string, number> = {
    ns: 1,
    us: 1_000,
    "µs": 1_000,
    ms: 1_000_000,
    s: 1_000_000_000,
    m: 60_000_000_000,
    h: 3_600_000_000_000,
  };
  let offset = 0;
  let totalNanoseconds = 0;
  while (offset < value.length) {
    part.lastIndex = offset;
    const match = part.exec(value);
    if (match === null) throw new Error("KMS timeout must use a Go duration format");
    const amount = Number(match[1]);
    const unit = match[2];
    const multiplier = unit === undefined ? undefined : multipliers[unit];
    if (multiplier === undefined) throw new Error("KMS timeout uses an unsupported duration unit");
    totalNanoseconds += amount * multiplier;
    offset = part.lastIndex;
  }
  const timeoutMs = Math.ceil(totalNanoseconds / 1_000_000);
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1) throw new Error("KMS timeout must be a positive duration");
  return timeoutMs;
}

function encryptionProvider(value: unknown): EncryptionProvider {
  const providerRecord = record(value, "each encryption provider must be an object");
  const providerKeys = Object.keys(providerRecord);
  if (providerKeys.length !== 1) throw new Error("each encryption provider must select exactly one provider type");
  const kind = providerKeys[0];
  if (kind === "identity") return new IdentityProvider();
  if (kind === "aesgcm") {
    const config = record(providerRecord.aesgcm, "AES-GCM provider configuration must be an object");
    if (!Array.isArray(config.keys) || config.keys.length === 0) throw new Error("AES-GCM provider requires at least one key");
    const keys = config.keys.map((item) => {
      const keyConfig = record(item, "AES-GCM key configuration must be an object");
      if (typeof keyConfig.name !== "string" || typeof keyConfig.secret !== "string") {
        throw new Error("AES-GCM keys require string name and secret fields");
      }
      const key = Buffer.from(keyConfig.secret, "base64");
      if ((key.byteLength !== 16 && key.byteLength !== 24 && key.byteLength !== 32) ||
        key.toString("base64").replace(/=+$/, "") !== keyConfig.secret.replace(/=+$/, "")) {
        throw new Error("AES-GCM key secrets must be base64 encoded 16, 24, or 32-byte values");
      }
      return { name: keyConfig.name, key };
    });
    return new AesGcmProvider(keys);
  }
  if (kind === "kms") {
    const config = record(providerRecord.kms, "KMS provider configuration must be an object");
    if (config.apiVersion !== "v2" && config.apiVersion !== "v2beta1") {
      throw new Error("KMS apiVersion must be v2 or v2beta1");
    }
    if (typeof config.name !== "string" || typeof config.endpoint !== "string") {
      throw new Error("KMS providers require string name and endpoint fields");
    }
    if (config.cachesize !== undefined) throw new Error("KMS v2 providers do not support cachesize");
    const timeoutMs = kmsTimeout(config.timeout);
    return new KmsV2StorageTransformer({
      name: config.name,
      endpoint: config.endpoint,
      ...(timeoutMs === undefined ? {} : { timeoutMs }),
    });
  }
  throw new Error("unsupported encryption provider " + String(kind));
}

export class EncryptionConfigurationTransformer implements StorageValueTransformer {
  private readonly chains: ResourceProviderChain[];
  private readonly legacy: EncryptionProvider | undefined;
  private readonly fallbackIdentity = new IdentityProvider();
  private initialized = false;

  constructor(configuration: unknown, legacy?: StorageValueTransformer) {
    const root = record(configuration, "encryption configuration must be an object");
    if (root.apiVersion !== "apiserver.config.k8s.io/v1" || root.kind !== "EncryptionConfiguration") {
      throw new Error("encryption configuration must use apiserver.config.k8s.io/v1 EncryptionConfiguration");
    }
    if (!Array.isArray(root.resources) || root.resources.length === 0) {
      throw new Error("encryption configuration requires at least one resource entry");
    }
    this.chains = root.resources.map((item) => {
      const entry = record(item, "encryption resource entry must be an object");
      if (!Array.isArray(entry.resources) || entry.resources.length === 0) {
        throw new Error("encryption resource entries require at least one resource selector");
      }
      if (!Array.isArray(entry.providers) || entry.providers.length === 0) {
        throw new Error("encryption resource entries require at least one provider");
      }
      const selectors = entry.resources.map((resource) => {
        if (typeof resource !== "string" || resource === "") throw new Error("encryption resource selectors must be strings");
        return selector(resource);
      });
      return { selectors, providers: entry.providers.map(encryptionProvider) };
    });
    this.legacy = legacy === undefined ? undefined : new LegacyProviderAdapter(legacy);
  }

  static fromYaml(text: string, legacy?: StorageValueTransformer): EncryptionConfigurationTransformer {
    let value: unknown;
    try {
      value = parseGoYamlConfiguration(text);
    } catch (error) {
      const detail = error instanceof Error ? ": " + error.message : "";
      throw new Error("could not parse encryption provider configuration" + detail, { cause: error });
    }
    return new EncryptionConfigurationTransformer(value, legacy);
  }

  async initialize(): Promise<void> {
    if (this.initialized) return;
    const providers = new Set<StorageValueTransformer>();
    for (const chain of this.chains) for (const provider of chain.providers) providers.add(provider);
    if (this.legacy !== undefined) providers.add(this.legacy);
    for (const provider of providers) await provider.initialize?.();
    this.initialized = true;
  }

  async close(): Promise<void> {
    const providers = new Set<StorageValueTransformer>();
    for (const chain of this.chains) for (const provider of chain.providers) providers.add(provider);
    if (this.legacy !== undefined) providers.add(this.legacy);
    await Promise.all([...providers].map((provider) => provider.close?.()));
  }

  async encode(plaintext: Buffer, context: string): Promise<Buffer> {
    const provider = this.writeProvider(context);
    return provider.encode(plaintext, context);
  }

  async decode(encoded: Buffer, context: string): Promise<Buffer> {
    const chain = this.chainFor(context);
    for (const provider of chain?.providers ?? []) {
      if (provider.kind === "identity") continue;
      if (this.providerRecognizes(provider, encoded)) return provider.decode(encoded, context);
    }
    if (this.legacy !== undefined && this.providerRecognizes(this.legacy, encoded)) {
      return this.legacy.decode(encoded, context);
    }
    if (isEncryptedMarker(encoded)) {
      throw new Error("stored value uses an encryption provider that is not configured for this resource");
    }
    const identity = chain?.providers.find((provider) => provider.kind === "identity");
    if (identity !== undefined) return identity.decode(encoded, context);
    if (chain !== undefined) throw new Error("resource encryption providers do not include identity for unencrypted data");
    if (this.legacy !== undefined) return this.legacy.decode(encoded, context);
    return encoded;
  }

  async requiresMigration(encoded: Buffer, context: string): Promise<boolean> {
    const current = this.writeProvider(context);
    if (current instanceof KmsV2StorageTransformer && !current.isReady) return false;
    if (current.kind !== "identity" && this.providerRecognizes(current, encoded)) {
      return current.requiresMigration(encoded, context);
    }
    if (this.legacy !== undefined && this.providerRecognizes(this.legacy, encoded)) {
      if (current === this.legacy) return this.legacy.requiresMigration(encoded, context);
      return true;
    }
    if (isEncryptedMarker(encoded)) return true;
    return current.kind !== "identity";
  }

  // Startup migration skips values while KMS is unavailable. An update must not report them as current.
  async isStale(encoded: Buffer, context: string): Promise<boolean> {
    const current = this.writeProvider(context);
    return current instanceof KmsV2StorageTransformer && !current.isReady || this.requiresMigration(encoded, context);
  }

  private chainFor(context: string): ResourceProviderChain | undefined {
    const resource = resourceFromContext(context);
    if (resource === undefined) return undefined;
    return this.chains.find((chain) => chain.selectors.some((entry) => selectorMatches(entry, resource)));
  }

  private writeProvider(context: string): EncryptionProvider {
    const chain = this.chainFor(context);
    return chain?.providers[0] ?? this.legacy ?? this.fallbackIdentity;
  }

  private providerRecognizes(provider: StorageValueTransformer, encoded: Buffer): boolean {
    const recognizer = provider as StorageValueTransformer & { recognizes?: (value: Buffer) => boolean };
    if (typeof recognizer.recognizes === "function") {
      try {
        return recognizer.recognizes(encoded);
      } catch {
        return false;
      }
    }
    return false;
  }
}
