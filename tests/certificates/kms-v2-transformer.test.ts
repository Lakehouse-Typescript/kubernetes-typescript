import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { EncryptionConfigurationTransformer } from "../../src/storage/encryption-configuration.js";
import { KmsV2StorageTransformer } from "../../src/storage/kms-v2-transformer.js";

type UnaryCall = grpc.ServerUnaryCall<Record<string, unknown>, unknown>;
type UnaryCallback = grpc.sendUnaryData<unknown>;

test("KMS v2 round trips, caches seeds and migrates after key rotation", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kms-v2-"));
  const endpoint = "unix://" + join(directory, "plugin.sock");
  const definition = protoLoader.loadSync(fileURLToPath(new URL("../../upstream/v1.37/kms-v2/service.proto", import.meta.url)), { keepCase: true });
  const service = (grpc.loadPackageDefinition(definition) as unknown as {
    v2: { KeyManagementService: { service: grpc.ServiceDefinition } };
  }).v2.KeyManagementService.service;
  const server = new grpc.Server();
  const sources = new Map<string, Buffer>();
  let keyId = "key-1", encryptions = 0, decryptions = 0, failStatus = false;
  const handlers: grpc.UntypedServiceImplementation = {
    status: (_call: UnaryCall, callback: UnaryCallback) => failStatus ? callback(new Error("status unavailable"))
      : callback(null, { version: "v2", healthz: "ok", key_id: keyId }),
    encrypt: (call: UnaryCall, callback: UnaryCallback) => {
      const ciphertext = Buffer.from(randomUUID());
      sources.set(ciphertext.toString(), Buffer.from(call.request.plaintext as Buffer));
      encryptions++;
      callback(null, { ciphertext, key_id: keyId, annotations: { "plugin.example.com": Buffer.from("version") } });
    },
    decrypt: (call: UnaryCall, callback: UnaryCallback) => {
      const request = call.request as { ciphertext: Buffer; annotations: Record<string, Buffer> };
      const plaintext = sources.get(request.ciphertext.toString()) ?? Buffer.alloc(32);
      if (sources.has(request.ciphertext.toString())) {
        assert.deepEqual(request.annotations["plugin.example.com"], Buffer.from("version"));
      }
      decryptions++;
      callback(null, { plaintext });
    },
  };
  server.addService(service, handlers);
  const transformers: KmsV2StorageTransformer[] = [];
  try {
    await new Promise<void>((resolve, reject) => server.bindAsync(endpoint, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    const original = new KmsV2StorageTransformer({ name: "plugin", endpoint, timeoutMs: 3000 });
    transformers.push(original);
    await original.initialize();
    assert.equal(original.isReady, true);
    const context = "/registry/core/v1/secrets/default/example", plain = Buffer.from("example");
    const first = await original.encode(plain, context), second = await original.encode(plain, context);
    assert.equal(original.recognizes(first), true);
    assert.equal(await original.requiresMigration(first, context), false);
    await original.initialize();
    assert.equal(await original.requiresMigration(Buffer.from("k8s:enc:kms:v2:another:"), context), true);
    await assert.rejects(original.decode(Buffer.from("k8s:enc:kms:v2:another:"), context), /does not use KMS provider/);
    assert.deepEqual(await original.decode(first, context), plain);
    assert.deepEqual(await original.decode(second, context), plain);
    assert.equal(encryptions, 1);
    assert.equal(decryptions, 1);
    assert.equal(original.recognizes(await original.encode(Buffer.alloc(200), context)), true);

    const unknownFields = Buffer.from([0x30, 0x01, 0x31, 0, 0, 0, 0, 0, 0, 0, 0,
      0x32, 0x01, 0x7f, 0x35, 0, 0, 0, 0]);
    assert.deepEqual(await original.decode(Buffer.concat([first, unknownFields]), context), plain);
    await assert.rejects(original.decode(Buffer.concat([first, Buffer.from([0x33])]), context), /unsupported protobuf field/);

    const encodeVarint = (input: number | bigint): Buffer => {
      const bytes: number[] = [];
      let value = BigInt(input);
      while (value >= 0x80n) {
        bytes.push(Number((value & 0x7fn) | 0x80n));
        value >>= 7n;
      }
      bytes.push(Number(value));
      return Buffer.from(bytes);
    };
    const bytesField = (field: number, value: Buffer): Buffer => Buffer.concat([
      encodeVarint((field << 3) | 2), encodeVarint(value.byteLength), value,
    ]);
    const stringField = (field: number, value: string): Buffer => bytesField(field, Buffer.from(value, "utf8"));
    const payload = (...fields: Buffer[]): Buffer => Buffer.concat(fields);
    const validObject = (): Buffer => payload(
      bytesField(1, Buffer.from("encrypted")),
      stringField(2, "key-1"),
      bytesField(3, Buffer.from("seed")),
    );
    const providerPrefix = Buffer.from("k8s:enc:kms:v2:plugin:", "utf8");
    const assertInvalidPayload = (value: Buffer, message: RegExp): Promise<void> =>
      assert.rejects(original.requiresMigration(Buffer.concat([providerPrefix, value]), context), message);

    assert.equal(await original.requiresMigration(Buffer.concat([providerPrefix, validObject()]), context), true);
    const annotatedObject = Buffer.concat([validObject(), bytesField(4, payload(
      stringField(1, "plugin.example.com"), bytesField(2, Buffer.from("annotation")),
    ))]);
    assert.equal(await original.requiresMigration(Buffer.concat([providerPrefix, annotatedObject]), context), true);
    await assertInvalidPayload(Buffer.from([0x80]), /truncated protobuf integer/);
    await assertInvalidPayload(Buffer.from(Array(10).fill(0x80)), /invalid protobuf integer/);
    await assertInvalidPayload(encodeVarint(1n << 53n), /protobuf integer is too large/);
    await assertInvalidPayload(Buffer.from([0x00]), /invalid protobuf field/);
    await assertInvalidPayload(Buffer.from([0x0b]), /unsupported protobuf field/);
    await assertInvalidPayload(Buffer.from([0x09, 0x00]), /truncated protobuf field/);
    await assertInvalidPayload(Buffer.from([0x0d, 0x00, 0x00]), /truncated protobuf field/);
    await assertInvalidPayload(Buffer.from([0x0a, 0x02, 0x01]), /truncated protobuf field/);
    await assertInvalidPayload(payload(stringField(2, "key-1"), bytesField(3, Buffer.from("seed"))), /no encrypted data/);
    await assertInvalidPayload(payload(bytesField(1, Buffer.from("encrypted")), bytesField(3, Buffer.from("seed"))), /invalid key ID/);
    await assertInvalidPayload(payload(bytesField(1, Buffer.from("encrypted")), stringField(2, "key-1")), /invalid encrypted DEK source/);
    await assertInvalidPayload(payload(bytesField(1, Buffer.from("encrypted")), stringField(2, "key-1"),
      bytesField(3, Buffer.alloc(1024))), /invalid encrypted DEK source/);
    await assertInvalidPayload(payload(bytesField(1, Buffer.from("encrypted")), stringField(2, "x".repeat(1024)),
      bytesField(3, Buffer.from("seed"))), /invalid key ID/);
    await assertInvalidPayload(Buffer.concat([validObject(), encodeVarint(5 << 3), encodeVarint(2)]), /unsupported DEK source type/);
    await assertInvalidPayload(Buffer.concat([validObject(), bytesField(4, payload(
      stringField(1, "invalid"), bytesField(2, Buffer.from("annotation")),
    ))]), /fully qualified DNS names/);
    await assertInvalidPayload(Buffer.concat([validObject(), bytesField(4, payload(
      stringField(1, "plugin.example.com"), bytesField(2, Buffer.alloc(32 * 1024)),
    ))]), /annotations exceed 32 KiB/);

    const legacyObjectWithShortCiphertext = payload(
      bytesField(1, Buffer.from([0x01])), stringField(2, "key-1"), bytesField(3, Buffer.from("legacy")),
    );
    await assert.rejects(original.decode(Buffer.concat([providerPrefix, legacyObjectWithShortCiphertext]), context),
      /invalid AES-GCM parameters/);
    const seedObjectWithoutFullInfo = payload(
      bytesField(1, Buffer.alloc(31)), stringField(2, "key-1"), bytesField(3, Buffer.from("seed")),
      encodeVarint(5 << 3), encodeVarint(1),
    );
    await assert.rejects(original.decode(Buffer.concat([providerPrefix, seedObjectWithoutFullInfo]), context), /seed material has an invalid size/);
    const seedObjectWithShortCiphertext = payload(
      bytesField(1, Buffer.alloc(32)), stringField(2, "key-1"), bytesField(3, Buffer.from("seed")),
      encodeVarint(5 << 3), encodeVarint(1),
    );
    await assert.rejects(original.decode(Buffer.concat([providerPrefix, seedObjectWithShortCiphertext]), context),
      /invalid AES-GCM parameters/);

    const pollStatus = (original as unknown as { pollStatus(): Promise<void> }).pollStatus.bind(original);
    await pollStatus();
    failStatus = true;
    await pollStatus();
    assert.equal(original.isReady, false);
    // Known keys keep stored values readable and writable during an outage. New keys need the plugin.
    assert.deepEqual(await original.decode(first, context), plain);
    assert.deepEqual(await original.decode(await original.encode(plain, context), context), plain);
    const restarted = new KmsV2StorageTransformer({ name: "plugin", endpoint });
    transformers.push(restarted);
    await assert.rejects(restarted.decode(first, context), /unhealthy/);
    await assert.rejects(restarted.encode(plain, context), /unhealthy/);
    failStatus = false;

    keyId = "key-2";
    const rotated = new KmsV2StorageTransformer({ name: "plugin", endpoint });
    transformers.push(rotated);
    await rotated.initialize();
    assert.equal(await rotated.requiresMigration(first, context), true);
    assert.deepEqual(await rotated.decode(first, context), plain);
    const migrated = await rotated.encode(plain, context);
    assert.equal(await rotated.requiresMigration(migrated, context), false);
    assert.deepEqual(await rotated.decode(migrated, context), plain);
    assert.equal(encryptions, 2);

    const configuration = new EncryptionConfigurationTransformer({ apiVersion: "apiserver.config.k8s.io/v1",
      kind: "EncryptionConfiguration", resources: [{ resources: ["secrets"], providers: [
        { kms: { apiVersion: "v2", name: "plugin", endpoint, timeout: "1s500ms" } }, { identity: {} },
      ] }] });
    try {
      await configuration.initialize();
      const encoded = await configuration.encode(plain, context);
      assert.deepEqual(await configuration.decode(encoded, context), plain);
      assert.equal(await configuration.requiresMigration(encoded, context), false);
    } finally { await configuration.close(); }
  } finally {
    for (const transformer of transformers) await transformer.close();
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("KMS v2 validates endpoint settings and reports unavailable plugins", async () => {
  for (const options of [{ name: "", endpoint: "unix:///tmp/plugin.sock" },
    { name: "plugin", endpoint: "http://localhost" },
    { name: "plugin", endpoint: "unix:///tmp/plugin.sock", timeoutMs: 0 }]) {
    assert.throws(() => new KmsV2StorageTransformer(options));
  }
  const directory = await mkdtemp(join(tmpdir(), "kms-unavailable-"));
  const transformer = new KmsV2StorageTransformer({ name: "plugin", endpoint: "unix://" + join(directory, "missing.sock"), timeoutMs: 100 });
  try {
    await assert.rejects(transformer.encode(Buffer.from("example"), "/registry/core/v1/secrets/default/example"), /unhealthy/);
    assert.equal(transformer.isReady, false);
  } finally { await transformer.close(); await rm(directory, { recursive: true, force: true }); }
});

test("KMS v2 validates plugin status and encrypt responses", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kms-responses-"));
  const endpoint = "unix://" + join(directory, "plugin.sock");
  const definition = protoLoader.loadSync(fileURLToPath(new URL("../../upstream/v1.37/kms-v2/service.proto", import.meta.url)), { keepCase: true });
  const service = (grpc.loadPackageDefinition(definition) as unknown as {
    v2: { KeyManagementService: { service: grpc.ServiceDefinition } };
  }).v2.KeyManagementService.service;
  const server = new grpc.Server();
  const transformers: KmsV2StorageTransformer[] = [];
  let version: unknown = "v2";
  let healthz: unknown = "ok";
  let statusKeyId: unknown = "key-1";
  let encryptKeyId: unknown = "key-1";
  let ciphertext = Buffer.from("encrypted-seed");
  let decryptPlaintext: unknown = Buffer.alloc(32);
  let rotateStatusKey = false;
  server.addService(service, {
    status: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { version, healthz, key_id: statusKeyId }),
    encrypt: (_call: UnaryCall, callback: UnaryCallback) => {
      if (rotateStatusKey) statusKeyId = encryptKeyId;
      callback(null, { ciphertext, key_id: encryptKeyId });
    },
    decrypt: (_call: UnaryCall, callback: UnaryCallback) => callback(null, { plaintext: decryptPlaintext }),
  });

  const createTransformer = (): KmsV2StorageTransformer => {
    const transformer = new KmsV2StorageTransformer({ name: "plugin", endpoint, timeoutMs: 500 });
    transformers.push(transformer);
    return transformer;
  };
  const assertUnhealthy = async (): Promise<void> => {
    const transformer = createTransformer();
    await transformer.initialize();
    assert.equal(transformer.isReady, false);
    await assert.rejects(transformer.encode(Buffer.from("value"), "/registry/secrets/default/value"), /unhealthy/);
  };

  try {
    await new Promise<void>((resolve, reject) => server.bindAsync(endpoint, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));

    version = "v1";
    await assertUnhealthy();
    version = "v2";
    healthz = undefined;
    await assertUnhealthy();
    healthz = "degraded";
    await assertUnhealthy();
    healthz = "ok";
    statusKeyId = "";
    await assertUnhealthy();
    statusKeyId = "x".repeat(1024);
    await assertUnhealthy();

    statusKeyId = "key-1";
    version = "v2beta1";
    const beta = createTransformer();
    await beta.initialize();
    assert.equal(beta.isReady, true);
    assert.equal(beta.recognizes(await beta.encode(Buffer.from("value"), "/registry/secrets/default/value")), true);
    version = "v2";

    ciphertext = Buffer.alloc(0);
    await assertUnhealthy();
    ciphertext = Buffer.alloc(1024);
    await assertUnhealthy();
    ciphertext = Buffer.from("encrypted-seed");
    encryptKeyId = "";
    await assertUnhealthy();
    encryptKeyId = "x".repeat(1024);
    await assertUnhealthy();

    encryptKeyId = "key-2";
    await assertUnhealthy();
    rotateStatusKey = true;
    const rotating = createTransformer();
    await rotating.initialize();
    assert.equal(rotating.isReady, true);
    for (let index = 0; index < 17; index += 1) {
      encryptKeyId = "rotation-" + index;
      assert.equal(rotating.recognizes(await rotating.encode(Buffer.from("value"), "/registry/secrets/default/value")), true);
    }

    const encodeVarint = (input: number): Buffer => {
      const bytes: number[] = [];
      let value = input;
      while (value >= 0x80) {
        bytes.push((value & 0x7f) | 0x80);
        value = Math.floor(value / 128);
      }
      bytes.push(value);
      return Buffer.from(bytes);
    };
    const bytesField = (field: number, value: Buffer): Buffer => Buffer.concat([
      encodeVarint((field << 3) | 2), encodeVarint(value.byteLength), value,
    ]);
    const legacyObject = (source: string): Buffer => Buffer.concat([
      Buffer.from("k8s:enc:kms:v2:plugin:", "utf8"),
      bytesField(1, Buffer.from([1])),
      bytesField(2, Buffer.from("key-2")),
      bytesField(3, Buffer.from(source)),
    ]);
    decryptPlaintext = undefined;
    await assert.rejects(rotating.decode(legacyObject("missing-plaintext"), "/registry/secrets/default/value"), /no plaintext/);
    decryptPlaintext = Buffer.alloc(16);
    await assert.rejects(rotating.decode(legacyObject("short-plaintext"), "/registry/secrets/default/value"), /not 32 bytes/);
  } finally {
    for (const transformer of transformers) await transformer.close();
    await new Promise<void>((resolve) => server.tryShutdown(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
