import assert from "node:assert/strict";
import { generateKeyPairSync, sign } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceAccountTokenService } from "../../src/auth/service-account-tokens.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const issuer = "https://issuer.example.test/service-accounts///";
const audiences = ["api"];

function encode(value: unknown): string {
  return Buffer.from(JSON.stringify(value)).toString("base64url");
}

function signToken(header: Record<string, unknown>, claims: Record<string, unknown>, key: ReturnType<typeof generateKeyPairSync>["privateKey"]): string {
  const input = encode(header) + "." + encode(claims);
  return input + "." + sign("sha256", Buffer.from(input), key).toString("base64url");
}

async function rejectsField(request: Promise<unknown>, field: string): Promise<void> {
  await assert.rejects(request, (error: unknown) => error instanceof ApiError &&
    error.details.causes?.some((cause) => cause.field === field) === true);
}

test("service-account token configuration exposes discovery keys and validates key sources", async () => {
  const directory = await mkdtemp(join(tmpdir(), "service-account-token-config-"));
  const keyFile = join(directory, "signing.pem");
  const publicKeyFile = join(directory, "verification.pem");
  const weakKeyFile = join(directory, "weak.pem");
  const unsupportedKeyFile = join(directory, "unsupported.pem");
  const pair = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const weakPair = generateKeyPairSync("rsa", { modulusLength: 1024 });
  const unsupportedPair = generateKeyPairSync("ed25519");
  await Promise.all([
    writeFile(keyFile, pair.privateKey.export({ type: "pkcs8", format: "pem" })),
    writeFile(publicKeyFile, pair.publicKey.export({ type: "spki", format: "pem" })),
    writeFile(weakKeyFile, weakPair.privateKey.export({ type: "pkcs8", format: "pem" })),
    writeFile(unsupportedKeyFile, unsupportedPair.privateKey.export({ type: "pkcs8", format: "pem" })),
  ]);
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const options = { signingKeyFile: keyFile, issuer, audiences, verificationKeyFiles: [publicKeyFile, keyFile], jwksUri: "https://keys.example.test/jwks" };
  try {
    const service = new ServiceAccountTokenService(store, registry, options);
    assert.equal(service.openIdDiscoveryEnabled, true);
    assert.deepEqual(service.audiences, ["api"]);
    const keys = service.jsonWebKeySet().keys;
    assert.equal(keys.length, 1);
    assert.equal(keys[0]?.alg, "RS256");
    assert.equal(keys[0]?.use, "sig");
    (keys[0] as Record<string, unknown>).kid = "mutated";
    assert.notEqual(service.jsonWebKeySet().keys[0]?.kid, "mutated");
    assert.deepEqual(service.openIdConfiguration(), {
      issuer,
      jwks_uri: "https://keys.example.test/jwks",
      response_types_supported: ["id_token"],
      subject_types_supported: ["public"],
      id_token_signing_alg_values_supported: ["RS256"],
      claims_supported: ["iss", "sub", "aud", "iat", "nbf", "exp", "jti", "kubernetes.io"],
    });

    const relativeIssuer = new ServiceAccountTokenService(store, registry, { signingKeyFile: keyFile, issuer: "relative", audiences });
    assert.equal(relativeIssuer.openIdDiscoveryEnabled, false);
    assert.throws(() => relativeIssuer.openIdConfiguration(), /requires an HTTP or HTTPS issuer URL/);
    const defaultJwks = new ServiceAccountTokenService(store, registry, { signingKeyFile: keyFile, issuer: "https://issuer.example.test/base///", audiences });
    assert.equal(defaultJwks.openIdConfiguration().jwks_uri, "https://issuer.example.test/base/openid/v1/jwks");

    assert.throws(() => new ServiceAccountTokenService(store, registry, { ...options, issuer: " " }), /issuer must not be empty/);
    assert.throws(() => new ServiceAccountTokenService(store, registry, { ...options, audiences: ["", ""] }), /audiences must not be empty/);
    assert.throws(() => new ServiceAccountTokenService(store, registry, { ...options, maxExpirationSeconds: 599 }), /at least 600/);
    assert.throws(() => new ServiceAccountTokenService(store, registry, { ...options, maxExpirationSeconds: 600.5 }), /at least 600/);
    assert.throws(() => new ServiceAccountTokenService(store, registry, { ...options, jwksUri: "/relative" }), /absolute URL/);
    assert.throws(() => new ServiceAccountTokenService(store, registry, { ...options, jwksUri: "file:///keys" }), /HTTP or HTTPS/);
    assert.throws(() => new ServiceAccountTokenService(store, registry, { ...options, signingKeyFile: weakKeyFile }), /at least 2048 bits/);
    assert.throws(() => new ServiceAccountTokenService(store, registry, { ...options, signingKeyFile: unsupportedKeyFile }), /RSA or a supported/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("TokenRequests validate metadata and claims and bind Secret and Node identities", async () => {
  const directory = await mkdtemp(join(tmpdir(), "service-account-token-request-"));
  const keyFile = join(directory, "key.pem");
  const key = generateKeyPairSync("rsa", { modulusLength: 2048 });
  await writeFile(keyFile, key.privateKey.export({ type: "pkcs8", format: "pem" }));
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const accounts = registry.getByPlural("serviceaccounts")!;
  const secrets = registry.getByPlural("secrets")!;
  const nodes = registry.getByPlural("nodes")!;
  const pods = registry.getByPlural("pods")!;
  const service = new ServiceAccountTokenService(store, registry, { signingKeyFile: keyFile, issuer, audiences, maxExpirationSeconds: 600 });
  const request = (spec?: unknown, metadata: unknown = {}) => ({
    apiVersion: "authentication.k8s.io/v1", kind: "TokenRequest", metadata, ...(spec === undefined ? {} : { spec }),
  });
  try {
    await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount", metadata: { namespace: "ns", name: "app", uid: "account-uid" } });
    await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount", metadata: { namespace: "ns", name: "broken-time", uid: "broken-time-uid", deletionTimestamp: "invalid" } });
    await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount", metadata: {
      namespace: "ns", name: "deleting", uid: "deleting-uid", deletionTimestamp: new Date(Date.now() - 61_000).toISOString(),
    } });
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", metadata: { namespace: "ns", name: "credential", uid: "secret-uid" } });
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "worker", uid: "node-uid" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "wrong-account", uid: "wrong-account-uid" },
      spec: { serviceAccountName: "other" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "terminating", uid: "terminating-uid",
      deletionTimestamp: new Date(Date.now() - 61_000).toISOString() }, spec: { serviceAccountName: "app" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { namespace: "ns", name: "wrong-uid", uid: "actual-uid" },
      spec: { serviceAccountName: "app" } });

    const defaults = await service.createTokenRequest("ns", "app", request({ audiences: [], expirationSeconds: null }));
    assert.deepEqual((defaults.spec as Record<string, unknown>).audiences, audiences);
    assert.equal((defaults.spec as Record<string, unknown>).expirationSeconds, 600);
    const brokenTime = await service.createTokenRequest("ns", "broken-time", request({}));
    assert.equal((brokenTime.metadata as Record<string, unknown>).name, "broken-time");
    await assert.rejects(service.createTokenRequest("ns", "deleting", request({})), /being deleted/);

    await assert.rejects(service.createTokenRequest("ns", "app", null), /request body must be/);
    await assert.rejects(service.createTokenRequest("ns", "app", { apiVersion: "v1", kind: "TokenRequest" }), /request body must be/);
    await assert.rejects(service.createTokenRequest("ns", "missing", request({})), /not found/);
    await assert.rejects(service.createTokenRequest("ns", "app", request({}, [])), /metadata must be an object/);
    await rejectsField(service.createTokenRequest("ns", "app", request({}, { name: "other" })), "metadata.name");
    await rejectsField(service.createTokenRequest("ns", "app", request({}, { namespace: "other" })), "metadata.namespace");
    await assert.rejects(service.createTokenRequest("ns", "app", request({}, { uid: "other" })), /metadata.uid/);
    await assert.rejects(service.createTokenRequest("ns", "app", { apiVersion: "authentication.k8s.io/v1", kind: "TokenRequest" }), /spec is required/);
    await rejectsField(service.createTokenRequest("ns", "app", request({ attestations: "invalid" })), "spec.attestations");
    await assert.doesNotReject(service.createTokenRequest("ns", "app", request({ attestations: {} })));
    await rejectsField(service.createTokenRequest("ns", "app", request({ audiences: "api" })), "spec.audiences");
    await rejectsField(service.createTokenRequest("ns", "app", request({ audiences: ["", 2] })), "spec.audiences");
    await rejectsField(service.createTokenRequest("ns", "app", request({ expirationSeconds: 599 })), "spec.expirationSeconds");
    await rejectsField(service.createTokenRequest("ns", "app", request({ expirationSeconds: 2 ** 32 + 1 })), "spec.expirationSeconds");
    await rejectsField(service.createTokenRequest("ns", "app", request({ expirationSeconds: 600.5 })), "spec.expirationSeconds");
    await rejectsField(service.createTokenRequest("ns", "app", request({ expirationSeconds: "600" })), "spec.expirationSeconds");

    const boundSecret = await service.createTokenRequest("ns", "app", request({
      boundObjectRef: { apiVersion: "v1", kind: "Secret", name: "credential", uid: "secret-uid" },
    }));
    const secretToken = (boundSecret.status as Record<string, unknown>).token as string;
    assert.ok(await service.authenticate(secretToken));
    const boundNode = await service.createTokenRequest("ns", "app", request({
      boundObjectRef: { apiVersion: "v1", kind: "Node", name: "worker", uid: "node-uid" },
    }));
    const nodeToken = (boundNode.status as Record<string, unknown>).token as string;
    assert.ok(await service.authenticate(nodeToken));

    await assert.rejects(service.createTokenRequest("ns", "app", request({
      boundObjectRef: { apiVersion: "v1", kind: "Pod", name: "wrong-account", uid: "wrong-account-uid" },
    })), /different ServiceAccount/);
    await assert.rejects(service.createTokenRequest("ns", "app", request({
      boundObjectRef: { apiVersion: "v1", kind: "Pod", name: "terminating", uid: "terminating-uid" },
    })), /being deleted/);
    await assert.rejects(service.createTokenRequest("ns", "app", request({
      boundObjectRef: { apiVersion: "v1", kind: "Pod", name: "wrong-uid", uid: "expected-uid" },
    })), /UID does not match/);

    const invalidReferences = [
      "invalid",
      {},
      { apiVersion: "v2", kind: "Pod", name: "pod" },
      { apiVersion: "v1", kind: "ConfigMap", name: "config" },
      { apiVersion: "v1", kind: "Secret" },
      { apiVersion: "v1", kind: "Secret", name: "missing" },
      { apiVersion: "v1", kind: "Secret", name: "credential", uid: "wrong" },
      { apiVersion: "v1", kind: "Pod", name: "pod", uid: "wrong" },
    ];
    for (const boundObjectRef of invalidReferences) {
      await assert.rejects(service.createTokenRequest("ns", "app", request({ boundObjectRef })));
    }
    const account: KubernetesObject = { apiVersion: "v1", kind: "ServiceAccount", metadata: { namespace: "ns", name: "app", uid: "account-uid" } };
    const legacySecret: KubernetesObject = { apiVersion: "v1", kind: "Secret", metadata: { namespace: "ns", name: "legacy" } };
    assert.equal(typeof service.issueLegacyToken(account, legacySecret), "string");
    assert.throws(() => service.issueLegacyToken(account, { ...legacySecret, metadata: { ...legacySecret.metadata, namespace: "other" } }), /matching account and secret identities/);
    assert.throws(() => service.issueLegacyToken(account, { apiVersion: "v1", kind: "Secret", metadata: { name: "legacy" } }), /matching account and secret identities/);

    await store.delete(secrets, "ns", "credential");
    await store.delete(nodes, undefined, "worker");
    assert.equal(await service.authenticate(secretToken), undefined);
    assert.equal(await service.authenticate(nodeToken), undefined);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("service-account authentication rejects malformed and altered claims", async () => {
  const directory = await mkdtemp(join(tmpdir(), "service-account-token-auth-"));
  const keyFile = join(directory, "key.pem");
  const key = generateKeyPairSync("rsa", { modulusLength: 2048 });
  await writeFile(keyFile, key.privateKey.export({ type: "pkcs8", format: "pem" }));
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const accounts = registry.getByPlural("serviceaccounts")!;
  const service = new ServiceAccountTokenService(store, registry, { signingKeyFile: keyFile, issuer, audiences });
  try {
    await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount", metadata: { namespace: "ns", name: "app", uid: "account-uid" } });
    const issued = await service.createTokenRequest("ns", "app", {
      apiVersion: "authentication.k8s.io/v1", kind: "TokenRequest", spec: {},
    });
    const original = (issued.status as Record<string, unknown>).token as string;
    const parts = original.split(".");
    const header = JSON.parse(Buffer.from(parts[0]!, "base64url").toString()) as Record<string, unknown>;
    const claims = JSON.parse(Buffer.from(parts[1]!, "base64url").toString()) as Record<string, unknown>;
    const forge = (claimChanges: Record<string, unknown> = {}, headerChanges: Record<string, unknown> = {}) =>
      signToken({ ...header, ...headerChanges }, { ...claims, ...claimChanges }, key.privateKey);

    for (const malformed of ["one.two", "!!!!.e30.signature", "e30.YWJj.signature"]) {
      assert.equal(await service.authenticate(malformed), undefined);
    }
    assert.equal(await service.authenticate(forge({}, { alg: "none" })), undefined);
    assert.equal(await service.authenticate(forge({}, { kid: "unknown" })), undefined);
    assert.equal(await service.authenticate(original.slice(0, -4) + "xxxx"), undefined);
    assert.ok(await service.authenticate(forge({}, { kid: undefined })));
    assert.equal(await service.authenticate(forge({ iss: "https://other.example.test" })), undefined);
    assert.equal(await service.authenticate(original, ["other"]), undefined);
    assert.equal(await service.authenticate(forge({ aud: ["other"] })), undefined);
    assert.equal(await service.authenticate(forge({ iat: Math.floor(Date.now() / 1000) + 120 })), undefined);
    assert.equal(await service.authenticate(forge({ nbf: Math.floor(Date.now() / 1000) + 120 })), undefined);
    assert.equal(await service.authenticate(forge({ exp: Math.floor(Date.now() / 1000) - 1 })), undefined);
    assert.equal(await service.authenticate(forge({ exp: claims.iat })), undefined);
    assert.equal(await service.authenticate(forge({ iat: "invalid" })), undefined);
    assert.equal(await service.authenticate(forge({ sub: "other" })), undefined);
    assert.equal(await service.authenticate(forge({ "kubernetes.io": { namespace: "ns", serviceaccount: "invalid" } })), undefined);
    assert.equal(await service.authenticate(forge({ "kubernetes.io": { namespace: "ns", serviceaccount: { name: "app" } } })), undefined);
    assert.equal(await service.authenticate(forge({ jti: undefined }))?.then((result) => result?.user.extra), undefined);

    await store.delete(accounts, "ns", "app");
    assert.equal(await service.authenticate(original), undefined);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("legacy token usage tracking ignores storage conflicts and reports other failures", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "service-account-legacy-auth-"));
  const keyFile = join(directory, "key.pem");
  const key = generateKeyPairSync("rsa", { modulusLength: 2048 });
  await writeFile(keyFile, key.privateKey.export({ type: "pkcs8", format: "pem" }));
  const store = new MemoryObjectStore();
  const registry = new ResourceRegistry();
  const accounts = registry.getByPlural("serviceaccounts")!;
  const secrets = registry.getByPlural("secrets")!;
  const service = new ServiceAccountTokenService(store, registry, { signingKeyFile: keyFile, issuer, audiences });
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  try {
    const account = await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount",
      metadata: { namespace: "ns", name: "app", uid: "account-uid" } });
    const secret: KubernetesObject = {
      apiVersion: "v1", kind: "Secret", type: "kubernetes.io/service-account-token",
      metadata: { namespace: "ns", name: "legacy", uid: "secret-uid", annotations: {
        "kubernetes.io/service-account.name": "app", "kubernetes.io/service-account.uid": "account-uid",
      } }, data: {},
    };
    const token = service.issueLegacyToken(account, secret);
    secret.data = { token: Buffer.from(token).toString("base64") };
    await store.create(secrets, secret);

    let failure: Error = new ApiError("Conflict", "concurrent update");
    Object.defineProperty(store, "update", {
      configurable: true,
      value: async () => { throw failure; },
    });
    assert.ok(await service.authenticate(token));
    assert.deepEqual(errors, []);
    failure = new ApiError("NotFound", "secret was deleted");
    assert.ok(await service.authenticate(token));
    assert.deepEqual(errors, []);
    failure = new Error("storage unavailable");
    assert.ok(await service.authenticate(token));
    assert.equal(errors.length, 1);
    assert.equal(errors[0]?.[0], "legacy token usage tracking failed");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
