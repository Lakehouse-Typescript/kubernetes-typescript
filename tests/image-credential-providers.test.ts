import assert from "node:assert/strict";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { ImageCredentialProviders } from "../src/node/image-credential-providers.js";
import type { KubernetesApiClient } from "../src/node/kubernetes-api-client.js";

test("credential providers use repository references and match cached credentials per image", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "image-provider-"));
  const executable = join(directory, "provider");
  const config = join(directory, "config.json");
  const requests = join(directory, "requests");
  await writeFile(executable, `#!/usr/bin/env node
const fs = require("node:fs");
const request = JSON.parse(fs.readFileSync(0, "utf8"));
fs.appendFileSync(process.env.REQUESTS, JSON.stringify(request) + "\\n");
const password = process.env.ECHO ? request.serviceAccountToken : "value";
process.stdout.write(JSON.stringify({
  apiVersion: "credentialprovider.kubelet.k8s.io/v1", kind: "CredentialProviderResponse",
  cacheKeyType: process.env.CACHE_TYPE,
  auth: {
    "a.example.test/team": { username: "a", password },
    "b.example.test": { username: "b", password }
  }
}));
`);
  await chmod(executable, 0o755);
  const configure = async (cacheType: string, attributes?: Record<string, unknown>, echo = false) => {
    await writeFile(config, JSON.stringify({ apiVersion: "kubelet.config.k8s.io/v1", kind: "CredentialProviderConfig",
      providers: [{ name: "provider", apiVersion: "credentialprovider.kubelet.k8s.io/v1",
        matchImages: ["a.example.test", "b.example.test"], defaultCacheDuration: "1h",
        env: [{ name: "REQUESTS", value: requests }, { name: "CACHE_TYPE", value: cacheType },
          ...(echo ? [{ name: "ECHO", value: "1" }] : [])],
        ...(attributes === undefined ? {} : { tokenAttributes: attributes }),
      }] }));
    return new ImageCredentialProviders(config, directory);
  };
  const api = {} as KubernetesApiClient;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns", uid: "uid" },
    spec: { serviceAccountName: "default" } };
  const readRequests = async () => (await readFile(requests, "utf8")).trim().split("\n").map((line) => JSON.parse(line) as Record<string, unknown>);
  try {
    const global = await configure("Global");
    assert.equal((await global.credentialsForImage(api, pod, "a.example.test/team/app:v1"))[0]?.username, "a");
    assert.equal((await global.credentialsForImage(api, pod, "b.example.test/app:v2"))[0]?.username, "b");
    assert.deepEqual((await readRequests()).map((request) => request.image), ["a.example.test/team/app"]);
    const images = await configure("Image");
    await images.credentialsForImage(api, pod, "a.example.test/team/app:v1");
    await images.credentialsForImage(api, pod, "a.example.test/team/app:v2");
    await images.credentialsForImage(api, pod, "a.example.test/team/app:v2");
    await images.credentialsForImage(api, pod, "a.example.test/team/other");
    assert.deepEqual((await readRequests()).map((request) => request.image), [
      "a.example.test/team/app", "a.example.test/team/app", "a.example.test/team/other",
    ]);
    const withoutAccount = await configure("Global", { serviceAccountTokenAudience: "audience", cacheType: "ServiceAccount",
      requireServiceAccount: false });
    const staticPod = { ...pod, spec: {} };
    assert.equal((await withoutAccount.credentialsForImage(api, staticPod, "b.example.test/app"))[0]?.username, "b");
    assert.equal((await readRequests()).at(-1)?.serviceAccountToken, undefined);
    const accountApi = {
      get: async () => ({ metadata: { uid: "account-uid", annotations: {} } }),
      create: async (_path: string, request: { spec: { boundObjectRef: { uid: string } } }) => ({
        status: { token: "token-" + request.spec.boundObjectRef.uid, expirationTimestamp: new Date(Date.now() + 3_600_000).toISOString() },
      }),
    } as unknown as KubernetesApiClient;
    const shared = await configure("Global", { serviceAccountTokenAudience: "audience", cacheType: "ServiceAccount",
      requireServiceAccount: true }, true);
    context.mock.method(console, "error", () => undefined);
    assert.deepEqual(await shared.credentialsForImage(accountApi, pod, "a.example.test/team/app:v1"), []);
    const perToken = await configure("Global", { serviceAccountTokenAudience: "audience", cacheType: "Token",
      requireServiceAccount: true }, true);
    assert.equal((await perToken.credentialsForImage(accountApi, pod, "a.example.test/team/app:v1"))[0]?.password, "token-uid");
    const anotherPod = { ...pod, metadata: { ...pod.metadata, uid: "other" } };
    assert.equal((await perToken.credentialsForImage(accountApi, anotherPod, "a.example.test/team/app:v1"))[0]?.password, "token-other");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
