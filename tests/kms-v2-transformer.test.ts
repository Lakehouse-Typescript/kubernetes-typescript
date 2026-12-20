import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { EncryptionConfigurationTransformer } from "../src/storage/encryption-configuration.js";
import { KmsV2StorageTransformer } from "../src/storage/kms-v2-transformer.js";

test("KMS v2 round trips, caches seeds and migrates after key rotation", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kms-v2-"));
  const endpoint = "unix://" + join(directory, "plugin.sock");
  const definition = protoLoader.loadSync(fileURLToPath(new URL("../upstream/v1.37/kms-v2/service.proto", import.meta.url)), { keepCase: true });
  const service = (grpc.loadPackageDefinition(definition) as unknown as {
    v2: { KeyManagementService: { service: grpc.ServiceDefinition } };
  }).v2.KeyManagementService.service;
  const server = new grpc.Server();
  const sources = new Map<string, Buffer>();
  let keyId = "key-1", encryptions = 0, decryptions = 0, failStatus = false;
  const handlers: grpc.UntypedServiceImplementation = {
    status: (_call, callback) => failStatus ? callback(new Error("status unavailable"))
      : callback(null, { version: "v2", healthz: "ok", key_id: keyId }),
    encrypt: (call, callback) => {
      const ciphertext = Buffer.from(randomUUID());
      sources.set(ciphertext.toString(), Buffer.from(call.request.plaintext as Buffer));
      encryptions++;
      callback(null, { ciphertext, key_id: keyId, annotations: { "plugin.example.com": Buffer.from("version") } });
    },
    decrypt: (call, callback) => {
      const request = call.request as { ciphertext: Buffer; annotations: Record<string, Buffer> };
      const plaintext = sources.get(request.ciphertext.toString());
      assert.deepEqual(request.annotations["plugin.example.com"], Buffer.from("version"));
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
    assert.deepEqual(await original.decode(first, context), plain);
    assert.deepEqual(await original.decode(second, context), plain);
    assert.equal(encryptions, 1);
    assert.equal(decryptions, 1);

    const unknownFields = Buffer.from([0x30, 0x01, 0x31, 0, 0, 0, 0, 0, 0, 0, 0,
      0x32, 0x01, 0x7f, 0x35, 0, 0, 0, 0]);
    assert.deepEqual(await original.decode(Buffer.concat([first, unknownFields]), context), plain);
    await assert.rejects(original.decode(Buffer.concat([first, Buffer.from([0x33])]), context), /unsupported protobuf field/);

    const pollStatus = (original as unknown as { pollStatus(): Promise<void> }).pollStatus.bind(original);
    await pollStatus();
    failStatus = true;
    await pollStatus();
    assert.equal(original.isReady, false);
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
    await transformer.initialize();
    assert.equal(transformer.isReady, false);
    await assert.rejects(transformer.encode(Buffer.from("example"), "/registry/core/v1/secrets/default/example"), /unhealthy/);
  } finally { await transformer.close(); await rm(directory, { recursive: true, force: true }); }
});
