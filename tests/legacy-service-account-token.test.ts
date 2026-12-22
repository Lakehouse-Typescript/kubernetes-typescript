import assert from "node:assert/strict";
import { generateKeyPairSync } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import {
  legacyTokenInvalidSinceLabel, legacyTokenLastUsedLabel, serviceAccountNameAnnotation,
  serviceAccountTokenSecretType, serviceAccountUidAnnotation,
} from "../src/auth/service-account-tokens.js";
import { records } from "../src/api/json.js";
import type { KubernetesObject } from "../src/api/types.js";
import { LegacyTokenCleaner } from "../src/cluster/legacy-token-cleaner.js";
import { legacyTokenTrackingConfigMap, parseUtcDate } from "../src/cluster/legacy-token-tracking.js";
import { ServiceAccountTokenController } from "../src/cluster/service-account-token-controller.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { ResourceRegistry } from "../src/api/resources.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

async function eventually(check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 6_000;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail("legacy token reconciliation did not converge");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

test("explicit legacy token secrets are populated, authenticated and revoked", { timeout: 20_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "legacy-service-account-"));
  const keyFile = join(directory, "key.pem");
  const key = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey;
  await writeFile(keyFile, key.export({ type: "pkcs8", format: "pem" }));
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test",
    serviceAccountSigningKeyFile: keyFile, serviceAccountIssuer: "https://api.example.test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port;
  const stop = new AbortController(), errors: unknown[] = [];
  const controller = new ServiceAccountTokenController(server.controllerStore, server.registry,
    server.serviceAccountTokens!, rootCertificates[0]!,
    (resource, object) => server.deleteObjectFromGarbageCollector(resource, object, "Background", true),
    (error) => errors.push(error));
  const running = controller.run(stop.signal);
  const request = async (path: string, method: string, body: unknown, expected: number): Promise<KubernetesObject> => {
    const response = await fetch(base + path, { method, headers: {
      authorization: "Bearer test", "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
    }, body: JSON.stringify(body) });
    const result = await response.json() as KubernetesObject;
    assert.equal(response.status, expected, JSON.stringify(result));
    return result;
  };
  const secrets = server.registry.getByPlural("secrets")!;
  const accounts = server.registry.getByPlural("serviceaccounts")!;
  const secretPath = "/api/v1/namespaces/ns/secrets";
  try {
    await request("/api/v1/namespaces", "POST", { apiVersion: "v1", kind: "Namespace", metadata: { name: "ns" } }, 201);
    const account = await request("/api/v1/namespaces/ns/serviceaccounts", "POST",
      { apiVersion: "v1", kind: "ServiceAccount", metadata: { name: "custom" } }, 201);
    assert.equal((await server.controllerStore.list(secrets, "ns")).items.length, 0);
    await request(secretPath, "POST", { apiVersion: "v1", kind: "Secret", type: serviceAccountTokenSecretType,
      metadata: { name: "manual", annotations: { [serviceAccountNameAnnotation]: "custom" } } }, 201);
    await eventually(async () => typeof (await server.controllerStore.get(secrets, "ns", "manual"))?.data?.token === "string");
    const secret = (await server.controllerStore.get(secrets, "ns", "manual"))!;
    assert.equal(secret.metadata.annotations?.[serviceAccountUidAnnotation], account.metadata.uid);
    assert.equal(Buffer.from(String(secret.data?.["ca.crt"]), "base64").toString(), rootCertificates[0]);
    assert.equal(Buffer.from(String(secret.data?.namespace), "base64").toString(), "ns");
    const token = Buffer.from(String(secret.data?.token), "base64").toString();
    const review = async (value: string, audiences?: string[]) => {
      const result = await request("/apis/authentication.k8s.io/v1/tokenreviews", "POST", {
        apiVersion: "authentication.k8s.io/v1", kind: "TokenReview", spec: { token: value, audiences },
      }, 201);
      return result.status;
    };
    assert.equal((await review(token))?.authenticated, true);
    assert.equal((await review(token, ["other"]))?.authenticated, false);
    const used = (await server.controllerStore.get(secrets, "ns", "manual"))!;
    assert.match(used.metadata.labels?.[legacyTokenLastUsedLabel] ?? "", /^\d{4}-\d{2}-\d{2}$/);
    await request(secretPath + "/manual", "PATCH", { metadata: { labels: { [legacyTokenInvalidSinceLabel]: "2020-01-01" } } }, 200);
    assert.equal((await review(token))?.authenticated, false);
    await request(secretPath + "/manual", "PATCH", { metadata: { labels: { [legacyTokenInvalidSinceLabel]: null } } }, 200);
    assert.equal((await review(token))?.authenticated, true);
    await request("/api/v1/namespaces/ns/serviceaccounts/custom", "PATCH", { secrets: [{ name: "manual" }] }, 200);
    await request(secretPath + "/manual", "DELETE", {}, 200);
    await eventually(async () => records((await server.controllerStore.get(accounts, "ns", "custom"))?.secrets).length === 0);
    assert.equal((await review(token))?.authenticated, false);
    await request(secretPath, "POST", { apiVersion: "v1", kind: "Secret", type: serviceAccountTokenSecretType,
      metadata: { name: "orphan", annotations: { [serviceAccountNameAnnotation]: "custom",
        [serviceAccountUidAnnotation]: account.metadata.uid! } } }, 201);
    await eventually(async () => (await server.controllerStore.get(secrets, "ns", "orphan"))?.data?.token !== undefined);
    await request("/api/v1/namespaces/ns/serviceaccounts/custom", "DELETE", {}, 200);
    await eventually(async () => await server.controllerStore.get(secrets, "ns", "orphan") === undefined);
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await running;
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("legacy token cleanup preserves manual, mounted, recently used and untracked secrets", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const maps = registry.getByPlural("configmaps")!, secrets = registry.getByPlural("secrets")!;
  const accounts = registry.getByPlural("serviceaccounts")!, pods = registry.getByPlural("pods")!;
  const now = Date.parse("2026-12-15T12:00:00Z"), period = 30 * 86_400_000;
  await store.create(maps, { apiVersion: "v1", kind: "ConfigMap",
    metadata: { name: legacyTokenTrackingConfigMap, namespace: "kube-system" }, data: { since: "2026-01-01" } });
  const names = ["mark", "delete", "mounted", "recent", "invalid-date", "manual"];
  await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount",
    metadata: { name: "default", namespace: "ns", uid: "account" },
    secrets: names.filter((name) => name !== "manual").map((name) => ({ name })) });
  for (const name of names) {
    await store.create(secrets, { apiVersion: "v1", kind: "Secret", type: serviceAccountTokenSecretType,
      metadata: { name, namespace: "ns", uid: name, creationTimestamp: "2026-01-01T00:00:00Z",
        annotations: { [serviceAccountNameAnnotation]: "default", [serviceAccountUidAnnotation]: "account" },
        labels: { ...(name === "mark" ? {} : { [legacyTokenInvalidSinceLabel]: "2026-01-02" }),
          ...(name === "recent" ? { [legacyTokenLastUsedLabel]: "2026-12-14" } : {}),
          ...(name === "invalid-date" ? { [legacyTokenLastUsedLabel]: "bad" } : {}) } } });
  }
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "ns" },
    spec: { containers: [{ name: "app", envFrom: [{ secretRef: { name: "mounted" } }] }] } });
  const cleaner = new LegacyTokenCleaner(store, registry,
    async (resource, secret) => { await store.delete(resource, "ns", secret.metadata.name!, secret.metadata.resourceVersion); },
    period, 1000, () => now);
  await cleaner.evaluate();
  assert.equal((await store.get(secrets, "ns", "mark"))?.metadata.labels?.[legacyTokenInvalidSinceLabel], "2026-12-15");
  assert.equal(await store.get(secrets, "ns", "delete"), undefined);
  for (const name of ["mounted", "recent", "invalid-date", "manual"]) assert.ok(await store.get(secrets, "ns", name));
  const tracking = (await store.get(maps, "kube-system", legacyTokenTrackingConfigMap))!;
  tracking.data = { since: "2026-12-14" };
  await store.update(maps, tracking, tracking.metadata.resourceVersion);
  const marked = (await store.get(secrets, "ns", "mark")) as KubernetesObject;
  marked.metadata.labels = { [legacyTokenInvalidSinceLabel]: "2026-01-02" };
  await store.update(secrets, marked, marked.metadata.resourceVersion);
  await cleaner.evaluate();
  assert.ok(await store.get(secrets, "ns", "mark"));
  assert.equal(parseUtcDate("2026-02-31"), undefined);
});

test("legacy token cleanup validates intervals, skips incomplete candidates, and tolerates write races", async () => {
  const registry = new ResourceRegistry();
  assert.throws(() => new LegacyTokenCleaner(new MemoryObjectStore(), registry, async () => {}, 0), /cleanup interval/);
  assert.throws(() => new LegacyTokenCleaner(new MemoryObjectStore(), registry, async () => {}, 1000, 0), /cleanup interval/);
  await new LegacyTokenCleaner(new MemoryObjectStore(), new ResourceRegistry([]), async () => {}).evaluate();

  const now = Date.parse("2026-12-15T12:00:00Z"), period = 30 * 86_400_000;
  for (const failure of [new ApiError("Conflict", "concurrent token cleanup"),
    new ApiError("NotFound", "token disappeared"), new Error("token write failed")]) {
    const store = new MemoryObjectStore();
    const maps = registry.getByPlural("configmaps")!, secrets = registry.getByPlural("secrets")!;
    const accounts = registry.getByPlural("serviceaccounts")!;
    await store.create(maps, { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: legacyTokenTrackingConfigMap, namespace: "kube-system" }, data: { since: "2026-01-01" } });
    await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount", metadata: { name: "default", namespace: "ns", uid: "account" },
      secrets: [{ name: "candidate" }] });
    const makeSecret = (name: string, creationTimestamp?: string, annotate = true): KubernetesObject => ({
      apiVersion: "v1", kind: "Secret", type: serviceAccountTokenSecretType,
      metadata: { name, namespace: "ns", ...(creationTimestamp === undefined ? {} : { creationTimestamp }),
        ...(annotate ? { annotations: { [serviceAccountNameAnnotation]: "default", [serviceAccountUidAnnotation]: "account" } } : {}) },
    });
    await store.create(secrets, makeSecret("no-timestamp"));
    await store.create(secrets, makeSecret("recent", "2026-12-01T00:00:00Z"));
    await store.create(secrets, makeSecret("no-account", "2026-01-01T00:00:00Z", false));
    await store.create(secrets, makeSecret("candidate", "2026-01-01T00:00:00Z"));
    store.update = async () => { throw failure; };
    const cleaner = new LegacyTokenCleaner(store, registry, async () => {}, period, 1000, () => now);
    if (failure instanceof ApiError) await cleaner.evaluate();
    else await assert.rejects(cleaner.evaluate(), /token write failed/);
    await store.close();
  }
});

test("legacy token cleanup runner reports failures and stops when cancelled", async () => {
  const store = new MemoryObjectStore();
  store.get = async () => { throw new Error("tracking store unavailable"); };
  const stop = new AbortController();
  const originalError = console.error;
  const logged: unknown[][] = [];
  console.error = (...values: unknown[]) => { logged.push(values); };
  try {
    const cleaner = new LegacyTokenCleaner(store, new ResourceRegistry(), async () => {}, 1000, 60_000);
    const running = cleaner.run(stop.signal);
    setImmediate(() => stop.abort());
    await running;
  } finally {
    console.error = originalError;
    await store.close();
  }
  assert.equal(logged.length, 1);
  assert.match(String(logged[0]?.[0]), /legacy token cleanup failed/);
});
