import assert from "node:assert/strict";
import test from "node:test";
import { EncryptionConfigurationTransformer } from "../../src/storage/encryption-configuration.js";
import { AesGcmStorageTransformer } from "../../src/storage/storage-encryption.js";

const secretContext = "/registry/core/v1/secrets/default/example";
const deploymentContext = "/registry/apps/v1/deployments/default/example";
const key = (byte: number, size = 32) => Buffer.alloc(size, byte).toString("base64");
const config = (resources: unknown[]) => ({ apiVersion: "apiserver.config.k8s.io/v1", kind: "EncryptionConfiguration", resources });

test("storage providers select resources and migrate rotated keys", async () => {
  const plaintext = Buffer.from("example object");
  const oldProvider = { aesgcm: { keys: [{ name: "old", secret: key(1, 16) }] } };
  const newProvider = { aesgcm: { keys: [{ name: "new", secret: key(2, 24) }, { name: "old", secret: key(1, 16) }] } };
  const old = new EncryptionConfigurationTransformer(config([{ resources: ["secrets"], providers: [oldProvider, { identity: {} }] }]));
  const current = new EncryptionConfigurationTransformer(config([
    { resources: ["secrets"], providers: [newProvider, { identity: {} }] },
    { resources: ["*.apps"], providers: [{ identity: {} }] },
  ]));
  try {
    await old.initialize();
    await current.initialize();
    const encoded = await old.encode(plaintext, secretContext);
    const prefix = "k8s:enc:aesgcm:v1:old:";
    assert.equal(encoded.subarray(0, Buffer.byteLength(prefix)).toString(), prefix);
    assert.deepEqual(await current.decode(encoded, secretContext), plaintext);
    assert.equal(await current.requiresMigration(encoded, secretContext), true);
    const migrated = await current.encode(await current.decode(encoded, secretContext), secretContext);
    assert.equal(await current.requiresMigration(migrated, secretContext), false);
    assert.deepEqual(await current.decode(migrated, secretContext), plaintext);
    await assert.rejects(current.decode(Buffer.from("k8s:enc:aesgcm:v1:missing"), secretContext), /no key name/);
    await assert.rejects(current.decode(Buffer.from("k8s:enc:aesgcm:v1:missing:"), secretContext), /missing is not configured/);
    assert.equal(await current.requiresMigration(plaintext, secretContext), true);
    assert.deepEqual(await current.decode(plaintext, secretContext), plaintext);
    assert.deepEqual(await current.encode(plaintext, deploymentContext), plaintext);
    assert.equal(await current.requiresMigration(plaintext, deploymentContext), false);
    assert.deepEqual(await current.encode(plaintext, "/registry/core/v1/configmaps/default/example"), plaintext);
  } finally { await old.close(); await current.close(); }
});

test("identity and legacy providers cover fallback migration decisions", async () => {
  const identity = new EncryptionConfigurationTransformer(config([{ resources: ["secrets"], providers: [{ identity: {} }] }]));
  const identityProvider = (identity as unknown as {
    chains: Array<{ providers: Array<{ recognizes(encoded: Buffer): boolean; requiresMigration(encoded: Buffer): boolean }> }>;
  }).chains[0]?.providers[0];
  assert.ok(identityProvider);
  assert.equal(identityProvider.recognizes(Buffer.from("plain")), true);
  assert.equal(identityProvider.recognizes(Buffer.from("k8s:enc:unknown")), false);
  assert.equal(identityProvider.requiresMigration(Buffer.from("plain")), false);
  assert.equal(identityProvider.requiresMigration(Buffer.from("k8s:enc:unknown")), true);

  const legacy = new AesGcmStorageTransformer([{ id: "legacy", key: Buffer.alloc(32, 7) }]);
  const fallback = new EncryptionConfigurationTransformer(
    config([{ resources: ["secrets"], providers: [{ identity: {} }] }]),
    legacy,
  );
  const plain = Buffer.from("fallback object");
  try {
    await fallback.initialize();
    const encoded = await fallback.encode(plain, deploymentContext);
    assert.deepEqual(await fallback.decode(encoded, deploymentContext), plain);
    assert.equal(await fallback.requiresMigration(encoded, deploymentContext), false);
  } finally { await fallback.close(); }
});

test("storage configuration supports YAML, resource wildcards and legacy migration", async () => {
  const legacy = new AesGcmStorageTransformer([{ id: "legacy", key: Buffer.alloc(32, 3) }]);
  const current = EncryptionConfigurationTransformer.fromYaml(`
apiVersion: apiserver.config.k8s.io/v1
kind: EncryptionConfiguration
resources:
  - resources: ["*."]
    providers:
      - aesgcm:
          keys:
            - name: current
              secret: ${key(4)}
      - identity: {}
  - resources: ["*.*"]
    providers:
      - identity: {}
`, legacy);
  const plain = Buffer.from("object");
  try {
    await current.initialize();
    await current.initialize();
    const stored = legacy.encode(plain, secretContext);
    assert.deepEqual(await current.decode(stored, secretContext), plain);
    assert.equal(await current.requiresMigration(stored, secretContext), true);
    assert.deepEqual(await current.encode(plain, deploymentContext), plain);
    const encoded = await current.encode(plain, secretContext);
    assert.deepEqual(await current.decode(encoded, secretContext), plain);
    assert.equal(await current.requiresMigration(encoded, secretContext), false);
  } finally { await current.close(); }
});

test("storage configuration validates provider and resource settings", async () => {
  const provider = (value: unknown) => new EncryptionConfigurationTransformer(config([{ resources: ["secrets"], providers: [value] }]));
  for (const value of [null, {}, { identity: {}, aesgcm: {} }, { unknown: {} },
    { aesgcm: { keys: [] } }, { aesgcm: { keys: [{ name: "", secret: key(1) }] } },
    { aesgcm: { keys: [{ name: "bad", secret: "invalid" }] } },
    { aesgcm: { keys: [{ name: "same", secret: key(1) }, { name: "same", secret: key(2) }] } },
    { kms: { apiVersion: "v1", name: "plugin", endpoint: "unix:///tmp/plugin.sock" } },
    { kms: { apiVersion: "v2", name: "plugin", endpoint: "unix:///tmp/plugin.sock", timeout: "0s" } },
    { kms: { apiVersion: "v2", name: "plugin", endpoint: "unix:///tmp/plugin.sock", timeout: "bad" } }]) {
    assert.throws(() => provider(value));
  }
  assert.throws(() => EncryptionConfigurationTransformer.fromYaml("["), /parse encryption/);
  assert.throws(() => new EncryptionConfigurationTransformer(config([])), /resource entry/);
  assert.throws(() => new EncryptionConfigurationTransformer(config([{ resources: ["secrets."], providers: [{ identity: {} }] }])), /selectors/);
  const strict = provider({ aesgcm: { keys: [{ name: "active", secret: key(1) }] } });
  try { await assert.rejects(strict.decode(Buffer.from("plain"), secretContext), /identity/); }
  finally { await strict.close(); }
});

test("legacy storage encryption validates keys and retains readable rotations", () => {
  const oldKey = { id: "old", key: Buffer.alloc(32, 1) }, newKey = { id: "new", key: Buffer.alloc(32, 2) };
  for (const keys of [[], [{ id: "bad id", key: Buffer.alloc(32) }], [{ id: "short", key: Buffer.alloc(16) }], [oldKey, oldKey]]) {
    assert.throws(() => new AesGcmStorageTransformer(keys));
  }
  const original = new AesGcmStorageTransformer([oldKey]), rotated = new AesGcmStorageTransformer([newKey, oldKey]);
  const plain = Buffer.from("object"), encoded = original.encode(plain, secretContext);
  assert.equal(rotated.recognizes(encoded), true);
  assert.equal(rotated.requiresMigration(encoded, secretContext), true);
  assert.deepEqual(rotated.decode(encoded, secretContext), plain);
  const current = rotated.encode(plain, secretContext);
  assert.equal(rotated.requiresMigration(current, secretContext), false);
  assert.deepEqual(rotated.decode(plain, secretContext), plain);
});

test("legacy storage encryption rejects malformed AES-GCM parameters", () => {
  const transformer = new AesGcmStorageTransformer([{ id: "active", key: Buffer.alloc(32, 9) }]);
  const envelope = {
    format: "kubernetes-typescript-storage/v1", keyId: "active", iv: Buffer.alloc(11).toString("base64"),
    ciphertext: "", tag: Buffer.alloc(16).toString("base64"),
  };
  assert.throws(() => transformer.decode(Buffer.from(JSON.stringify(envelope)), secretContext), /invalid AES-GCM parameters/);
});
