import assert from "node:assert/strict";
import { generateKeyPairSync } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { record } from "../../src/api/json.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import { ServiceAccountTokenService } from "../../src/auth/service-account-tokens.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("bound service account tokens expose their credential, Pod and node identity", async () => {
  const directory = await mkdtemp(join(tmpdir(), "service-account-identity-"));
  const keyFile = join(directory, "key.pem");
  const key = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey;
  await writeFile(keyFile, key.export({ type: "pkcs8", format: "pem" }));
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const accounts = registry.getByPlural("serviceaccounts")!, pods = registry.getByPlural("pods")!;
  const nodes = registry.getByPlural("nodes")!;
  const tokens = new ServiceAccountTokenService(store, registry, {
    signingKeyFile: keyFile, issuer: "https://api.example.test", audiences: ["api"],
  });
  try {
    await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount",
      metadata: { namespace: "ns", name: "app", uid: "account-uid" } });
    const defaultRequest = await tokens.createTokenRequest("ns", "app", {
      apiVersion: "authentication.k8s.io/v1", kind: "TokenRequest",
      spec: { audiences: null, expirationSeconds: null },
    });
    assert.deepEqual(record(defaultRequest.spec)?.audiences, ["api"]);
    assert.equal(record(defaultRequest.spec)?.expirationSeconds, 3600);
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node", uid: "node-uid" } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod",
      metadata: { namespace: "ns", name: "pod", uid: "pod-uid" },
      spec: { serviceAccountName: "app", nodeName: "node" } });
    const request = await tokens.createTokenRequest("ns", "app", {
      apiVersion: "authentication.k8s.io/v1", kind: "TokenRequest",
      spec: { boundObjectRef: { apiVersion: "v1", kind: "Pod", name: "pod", uid: "pod-uid" } },
    });
    const token = record(request.status)?.token;
    assert.equal(typeof token, "string");
    const claims = JSON.parse(Buffer.from((token as string).split(".")[1]!, "base64url").toString()) as { jti: string };
    const result = await tokens.authenticate(token as string);
    assert.deepEqual(result?.user.extra, {
      "authentication.kubernetes.io/credential-id": ["JTI=" + claims.jti],
      "authentication.kubernetes.io/pod-name": ["pod"],
      "authentication.kubernetes.io/pod-uid": ["pod-uid"],
      "authentication.kubernetes.io/node-name": ["node"],
      "authentication.kubernetes.io/node-uid": ["node-uid"],
    });
    await store.delete(nodes, undefined, "node");
    assert.ok(await tokens.authenticate(token as string));
    await store.delete(pods, "ns", "pod");
    assert.equal(await tokens.authenticate(token as string), undefined);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
