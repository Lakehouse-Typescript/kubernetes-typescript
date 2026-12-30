import assert from "node:assert/strict";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ImageCredentialProviders } from "../../../src/node/image-credential-providers.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";

const providerApiVersion = "credentialprovider.kubelet.k8s.io/v1";
const configApiVersion = "kubelet.config.k8s.io/v1";
const image = "registry.example.test/team/app";

async function createProviderSandbox() {
  const directory = await mkdtemp(join(tmpdir(), "image-provider-cases-"));
  const executable = join(directory, "provider");
  const config = join(directory, "config.yaml");
  await writeFile(executable, `#!/usr/bin/env node
const fs = require("node:fs");
const mode = process.env.MODE || "ok";
const request = JSON.parse(fs.readFileSync(0, "utf8"));
if (process.env.REQUESTS) fs.appendFileSync(process.env.REQUESTS, JSON.stringify(request) + "\\n");
const response = {
  apiVersion: "${providerApiVersion}", kind: "CredentialProviderResponse", cacheKeyType: "Global",
  auth: { "registry.example.test/team": { username: "provider", password: mode === "echo-token" ? request.serviceAccountToken : "secret" } }
};
if (mode === "invalid-json") process.stdout.write("{");
else if (mode === "not-object") process.stdout.write("null");
else if (mode === "wrong-version") { response.apiVersion = "wrong/v1"; process.stdout.write(JSON.stringify(response)); }
else if (mode === "bad-cache-key") { response.cacheKeyType = "Other"; process.stdout.write(JSON.stringify(response)); }
else if (mode === "bad-auth-entry") { response.auth = { "registry.example.test/team": "bad" }; process.stdout.write(JSON.stringify(response)); }
else if (mode === "bad-auth-field") { response.auth = { "registry.example.test/team": { username: 3 } }; process.stdout.write(JSON.stringify(response)); }
else if (mode === "bad-cache-duration") { response.cacheDuration = "later"; process.stdout.write(JSON.stringify(response)); }
else if (mode === "registry-key") { response.cacheKeyType = "Registry"; process.stdout.write(JSON.stringify(response)); }
else if (mode === "zero-cache") { response.cacheDuration = "0"; process.stdout.write(JSON.stringify(response)); }
else if (mode === "short-cache") { response.cacheDuration = "1ms"; process.stdout.write(JSON.stringify(response)); }
else if (mode === "empty-auth") { response.auth = null; process.stdout.write(JSON.stringify(response)); }
else if (mode === "multiple-auth") { response.auth = { "registry.example.test/team": { username: "team", password: "team-secret" }, "registry.example.test": { username: "registry", password: "registry-secret" } }; process.stdout.write(JSON.stringify(response)); }
else if (mode === "multiple-auth-reverse") { response.auth = { "registry.example.test": { username: "registry", password: "registry-secret" }, "registry.example.test/team": { username: "team", password: "team-secret" } }; process.stdout.write(JSON.stringify(response)); }
else if (mode === "missing-username") { response.auth = { "registry.example.test/team": { password: "secret" } }; process.stdout.write(JSON.stringify(response)); }
else if (mode === "shared-token") { response.auth["registry.example.test/team"].password = request.serviceAccountToken; process.stdout.write(JSON.stringify(response)); }
else if (mode === "nonzero") process.exitCode = 7;
else if (mode === "large") process.stdout.write("x".repeat(10 * 1024 * 1024 + 1));
else if (mode === "delay") setTimeout(() => process.stdout.write(JSON.stringify(response)), 10_000);
else process.stdout.write(JSON.stringify(response));
`);
  await chmod(executable, 0o755);
  const provider = (overrides: Record<string, unknown> = {}) => ({
    name: "provider",
    apiVersion: providerApiVersion,
    matchImages: ["registry.example.test"],
    defaultCacheDuration: "1h",
    ...overrides,
  });
  const configValue = (providers: unknown[] = [provider()], overrides: Record<string, unknown> = {}) => ({
    apiVersion: configApiVersion,
    kind: "CredentialProviderConfig",
    providers,
    ...overrides,
  });
  const writeConfig = async (value: unknown) => writeFile(config, typeof value === "string" ? value : JSON.stringify(value));
  const load = async (value: unknown = configValue(), binaryDirectory = directory) => {
    await writeConfig(value);
    return new ImageCredentialProviders(config, binaryDirectory);
  };
  const cleanup = () => rm(directory, { recursive: true, force: true });
  return { directory, executable, config, provider, configValue, writeConfig, load, cleanup };
}

function podWithServiceAccount(overrides: { name?: string; uid?: string; serviceAccountName?: string } = {}): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: overrides.name ?? "pod", namespace: "team/ns", uid: overrides.uid ?? "pod-uid" },
    spec: { serviceAccountName: overrides.serviceAccountName ?? "builder" },
  };
}

function providerTokenAttributes(overrides: Record<string, unknown> = {}) {
  return {
    serviceAccountTokenAudience: "registry",
    cacheType: "Token",
    requireServiceAccount: true,
    ...overrides,
  };
}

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

test("credential provider configuration rejects malformed versions, patterns, durations and fields", async () => {
  const sandbox = await createProviderSandbox();
  try {
    assert.deepEqual(await new ImageCredentialProviders().credentialsForImage({} as KubernetesApiClient, {} as KubernetesObject, image), []);
    await sandbox.writeConfig(sandbox.configValue());
    assert.throws(() => new ImageCredentialProviders(sandbox.config), /BIN_DIR is required/);
    assert.throws(() => new ImageCredentialProviders(sandbox.config, join(sandbox.directory, "missing")), /does not exist/);
    assert.throws(() => new ImageCredentialProviders(sandbox.config, sandbox.executable), /does not exist/);

    const invalidConfigs: Array<{ value: unknown; error: RegExp }> = [
      { value: "kind: [unclosed", error: /invalid YAML/ },
      { value: null, error: /supported CredentialProviderConfig version/ },
      { value: sandbox.configValue([], { apiVersion: "unsupported/v1" }), error: /supported CredentialProviderConfig version/ },
      { value: sandbox.configValue([], { kind: "Other" }), error: /supported CredentialProviderConfig version/ },
      { value: sandbox.configValue([], { providers: "invalid" }), error: /providers must be an array/ },
      { value: sandbox.configValue([null]), error: /providers\[0\] must be an object/ },
      { value: sandbox.configValue([sandbox.provider({ name: "" })]), error: /name must be a non-empty string/ },
      { value: sandbox.configValue([sandbox.provider({ name: "." })]), error: /plugin executable name/ },
      { value: sandbox.configValue([sandbox.provider({ name: ".." })]), error: /plugin executable name/ },
      { value: sandbox.configValue([sandbox.provider({ name: "nested/provider" })]), error: /plugin executable name/ },
      { value: sandbox.configValue([sandbox.provider({ name: "nested\\provider" })]), error: /plugin executable name/ },
      { value: sandbox.configValue([sandbox.provider(), sandbox.provider()]), error: /configured more than once/ },
      { value: sandbox.configValue([sandbox.provider({ name: "missing" })]), error: /executable .* is unavailable/ },
      { value: sandbox.configValue([sandbox.provider({ apiVersion: "unsupported/v1" })]), error: /apiVersion is unsupported/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: undefined })]), error: /matchImages must be an array/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: [] })]), error: /must contain at least one image pattern/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: ["registry.example.test", ""] })]), error: /non-empty strings/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: ["/team"] })]), error: /invalid image pattern/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: ["registry .example.test/team"] })]), error: /invalid image pattern/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: ["registry.example.test/team?tag=x"] })]), error: /invalid image pattern/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: ["registry.example.test/team/*"] })]), error: /invalid image pattern/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: ["registry.example.test:*/team"] })]), error: /wildcards in registry ports/ },
      { value: sandbox.configValue([sandbox.provider({ matchImages: ["[2001:db8::1]:*/team"] })]), error: /wildcards in registry ports/ },
      { value: sandbox.configValue([sandbox.provider({ defaultCacheDuration: "" })]), error: /must be a duration string/ },
      { value: sandbox.configValue([sandbox.provider({ defaultCacheDuration: "1fortnight" })]), error: /valid duration string/ },
      { value: sandbox.configValue([sandbox.provider({ defaultCacheDuration: "9007199254740992ms" })]), error: /non-negative duration/ },
      { value: sandbox.configValue([sandbox.provider({ args: ["--ok", 2] })]), error: /args must be an array of non-empty strings/ },
      { value: sandbox.configValue([sandbox.provider({ env: "invalid" })]), error: /env must be an array/ },
      { value: sandbox.configValue([sandbox.provider({ env: [null] })]), error: /env\[0\] must be an object/ },
      { value: sandbox.configValue([sandbox.provider({ env: [{ value: "x" }] })]), error: /env\[0\]\.name must be a non-empty string/ },
      { value: sandbox.configValue([sandbox.provider({ env: [{ name: "MODE", value: 1 }] })]), error: /env\[0\]\.value must be a string/ },
      { value: sandbox.configValue([sandbox.provider({ tokenAttributes: [] })]), error: /tokenAttributes must be an object/ },
      { value: sandbox.configValue([sandbox.provider({ apiVersion: "credentialprovider.kubelet.k8s.io/v1beta1", tokenAttributes: {} })]), error: /requires apiVersion credentialprovider.kubelet.k8s.io\/v1/ },
      { value: sandbox.configValue([sandbox.provider({ tokenAttributes: { cacheType: "Token", requireServiceAccount: true } })]), error: /serviceAccountTokenAudience must be a non-empty string/ },
      { value: sandbox.configValue([sandbox.provider({ tokenAttributes: providerTokenAttributes({ cacheType: "Shared" }) })]), error: /cacheType must be Token or ServiceAccount/ },
      { value: sandbox.configValue([sandbox.provider({ tokenAttributes: providerTokenAttributes({ requireServiceAccount: "yes" }) })]), error: /requireServiceAccount must be a boolean/ },
      { value: sandbox.configValue([sandbox.provider({ tokenAttributes: providerTokenAttributes({ requiredServiceAccountAnnotationKeys: ["team", "team"] }) })]), error: /annotation key lists must be unique and disjoint/ },
      { value: sandbox.configValue([sandbox.provider({ tokenAttributes: providerTokenAttributes({ requiredServiceAccountAnnotationKeys: ["team"], optionalServiceAccountAnnotationKeys: ["team"] }) })]), error: /annotation key lists must be unique and disjoint/ },
      { value: sandbox.configValue([sandbox.provider({ tokenAttributes: providerTokenAttributes({ optionalServiceAccountAnnotationKeys: ["team", "team"] }) })]), error: /annotation key lists must be unique and disjoint/ },
      { value: sandbox.configValue([sandbox.provider({ tokenAttributes: providerTokenAttributes({ requireServiceAccount: false, requiredServiceAccountAnnotationKeys: ["team"] }) })]), error: /must be true when required annotation keys are configured/ },
    ];
    for (const { value, error } of invalidConfigs) {
      await sandbox.writeConfig(value);
      assert.throws(() => new ImageCredentialProviders(sandbox.config, sandbox.directory), error);
    }

    await writeFile(join(sandbox.directory, "not-executable"), "#!/bin/sh\n");
    await chmod(join(sandbox.directory, "not-executable"), 0o644);
    await sandbox.writeConfig(sandbox.configValue([sandbox.provider({ name: "not-executable" })]));
    assert.throws(() => new ImageCredentialProviders(sandbox.config, sandbox.directory), /executable .* is unavailable/);
    await mkdir(join(sandbox.directory, "provider-directory"));
    await sandbox.writeConfig(sandbox.configValue([sandbox.provider({ name: "provider-directory" })]));
    assert.throws(() => new ImageCredentialProviders(sandbox.config, sandbox.directory), /executable .* is unavailable/);

    await sandbox.writeConfig(sandbox.configValue([sandbox.provider({
      matchImages: ["https://registry.example.test:443/team", "[2001:db8::1]:5000/team"],
      defaultCacheDuration: "1h20m5.5s500us1µs2ns",
      args: [],
      env: [],
      tokenAttributes: providerTokenAttributes({ requireServiceAccount: false }),
    })]));
    assert.ok(new ImageCredentialProviders(sandbox.config, sandbox.directory));
  } finally {
    await sandbox.cleanup();
  }
});

test("credential provider plugin errors are isolated while aborts propagate", async (context) => {
  const sandbox = await createProviderSandbox();
  context.mock.method(console, "error", () => undefined);
  try {
    const api = {} as KubernetesApiClient;
    const pod = podWithServiceAccount();
    for (const mode of ["invalid-json", "not-object", "wrong-version", "bad-cache-key", "bad-auth-entry", "bad-auth-field", "bad-cache-duration", "nonzero", "large"]) {
      const plugin = await sandbox.load(sandbox.configValue([sandbox.provider({ env: [{ name: "MODE", value: mode }] })]));
      assert.deepEqual(await plugin.credentialsForImage(api, pod, image), [], mode);
    }

    const missingAfterLoad = await sandbox.load();
    await rm(sandbox.executable);
    assert.deepEqual(await missingAfterLoad.credentialsForImage(api, pod, image), []);

    await writeFile(sandbox.executable, "#!/usr/bin/env node\n");
    await chmod(sandbox.executable, 0o755);
    const preAborted = await sandbox.load();
    const abortedController = new AbortController();
    abortedController.abort();
    await assert.rejects(preAborted.credentialsForImage(api, pod, image, abortedController.signal), /aborted/);

    let abortedReads = 0;
    const racingSignal = {
      get aborted() { return ++abortedReads >= 2; },
      addEventListener: () => undefined,
      removeEventListener: () => undefined,
    } as unknown as AbortSignal;
    await assert.rejects(preAborted.credentialsForImage(api, pod, image, racingSignal), /aborted/);

    const slow = await sandbox.load(sandbox.configValue([sandbox.provider({ env: [{ name: "MODE", value: "delay" }] })]));
    const inFlightAbort = new AbortController();
    const abortTimer = setTimeout(() => inFlightAbort.abort(), 20);
    try {
      await assert.rejects(slow.credentialsForImage(api, pod, image, inFlightAbort.signal), /aborted/);
    } finally {
      clearTimeout(abortTimer);
    }
  } finally {
    await sandbox.cleanup();
  }
});

test("credential provider responses support registry keys and empty cache durations", async () => {
  const sandbox = await createProviderSandbox();
  try {
    const api = {} as KubernetesApiClient;
    const pod = podWithServiceAccount();
    const requests = join(sandbox.directory, "response-requests.jsonl");
    const registryKey = await sandbox.load(sandbox.configValue([sandbox.provider({
      env: [{ name: "MODE", value: "registry-key" }, { name: "REQUESTS", value: requests }],
    })]));
    assert.equal((await registryKey.credentialsForImage(api, pod, image))[0]?.password, "secret");

    const noCache = await sandbox.load(sandbox.configValue([sandbox.provider({
      env: [{ name: "MODE", value: "zero-cache" }, { name: "REQUESTS", value: requests }],
    })]));
    await noCache.credentialsForImage(api, pod, image);
    await noCache.credentialsForImage(api, pod, image);
    assert.equal((await readFile(requests, "utf8")).trim().split("\n").length, 3);

    const emptyAuth = await sandbox.load(sandbox.configValue([sandbox.provider({ env: [{ name: "MODE", value: "empty-auth" }] })]));
    assert.deepEqual(await emptyAuth.credentialsForImage(api, pod, image), []);

    const multipleAuth = await sandbox.load(sandbox.configValue([sandbox.provider({ env: [{ name: "MODE", value: "multiple-auth" }] })]));
    const authEntries = await multipleAuth.credentialsForImage(api, pod, image);
    assert.equal(authEntries.length, 2);

    const reverseMultipleAuth = await sandbox.load(sandbox.configValue([sandbox.provider({ env: [{ name: "MODE", value: "multiple-auth-reverse" }] })]));
    assert.equal((await reverseMultipleAuth.credentialsForImage(api, pod, image)).length, 2);

    const missingUsername = await sandbox.load(sandbox.configValue([sandbox.provider({ env: [{ name: "MODE", value: "missing-username" }] })]));
    assert.equal((await missingUsername.credentialsForImage(api, pod, image))[0]?.username, "");

    const unmatched = await sandbox.load(sandbox.configValue([sandbox.provider({
      matchImages: ["other.example.test"],
      env: [{ name: "REQUESTS", value: requests }],
    })]));
    assert.deepEqual(await unmatched.credentialsForImage(api, pod, image), []);
    assert.equal((await readFile(requests, "utf8")).trim().split("\n").length, 3);
  } finally {
    await sandbox.cleanup();
  }
});

test("credential provider cache coalesces calls and purges expired entries", async (context) => {
  const sandbox = await createProviderSandbox();
  try {
    let now = 1_000_000;
    context.mock.method(Date, "now", () => now);
    const requests = join(sandbox.directory, "requests.jsonl");
    const plugin = await sandbox.load(sandbox.configValue([sandbox.provider({
      defaultCacheDuration: "1m",
      env: [{ name: "REQUESTS", value: requests }],
    })]));
    const api = {} as KubernetesApiClient;
    const pod = podWithServiceAccount();
    const concurrent = await Promise.all(Array.from({ length: 8 }, () => plugin.credentialsForImage(api, pod, image)));
    assert.ok(concurrent.every((credentials) => credentials[0]?.password === "secret"));
    assert.equal((await readFile(requests, "utf8")).trim().split("\n").length, 1);

    now += 2 * 60_000;
    await plugin.credentialsForImage(api, pod, image);
    assert.equal((await readFile(requests, "utf8")).trim().split("\n").length, 2);

    now += 16 * 60_000;
    await plugin.credentialsForImage(api, pod, "registry.example.test/other");
    assert.equal((await readFile(requests, "utf8")).trim().split("\n").length, 3);
  } finally {
    await sandbox.cleanup();
  }
});

test("credential provider cache cleanup removes entries that expire during a response", async (context) => {
  const sandbox = await createProviderSandbox();
  try {
    let now = 1_000;
    context.mock.method(Date, "now", () => now++);
    const requests = join(sandbox.directory, "short-cache-requests.jsonl");
    const plugin = await sandbox.load(sandbox.configValue([sandbox.provider({
      env: [{ name: "MODE", value: "short-cache" }, { name: "REQUESTS", value: requests }],
    })]));
    const api = {} as KubernetesApiClient;
    const pod = podWithServiceAccount();
    await plugin.credentialsForImage(api, pod, image);
    await plugin.credentialsForImage(api, pod, image);
    assert.equal((await readFile(requests, "utf8")).trim().split("\n").length, 2);
  } finally {
    await sandbox.cleanup();
  }
});

test("bound credential provider tokens validate service accounts and pass selected annotations", async (context) => {
  const sandbox = await createProviderSandbox();
  context.mock.method(console, "error", () => undefined);
  try {
    const requests = join(sandbox.directory, "token-requests.jsonl");
    const api = {
      get: async () => ({ metadata: { uid: "account-uid", annotations: { team: "payments", zone: "west" } } }),
      create: async (_path: string, _request: KubernetesObject) => ({
        status: { token: "bound-token" },
      }),
    } as unknown as KubernetesApiClient;
    const pod = podWithServiceAccount();
    const provider = await sandbox.load(sandbox.configValue([sandbox.provider({
      env: [{ name: "MODE", value: "echo-token" }, { name: "REQUESTS", value: requests }],
      tokenAttributes: providerTokenAttributes({
        requiredServiceAccountAnnotationKeys: ["team"],
        optionalServiceAccountAnnotationKeys: ["zone", "missing"],
      }),
    })]));
    const tracked = await provider.trackedCredentialsForImage(api, pod, image);
    assert.equal(tracked[0]?.auth.password, "bound-token");
    assert.equal(tracked[0]?.source.kind, "ServiceAccount");
    assert.deepEqual(JSON.parse((await readFile(requests, "utf8")).trim()).serviceAccountAnnotations, { team: "payments", zone: "west" });

    const noAccount = await sandbox.load(sandbox.configValue([sandbox.provider({
      tokenAttributes: providerTokenAttributes(),
    })]));
    assert.deepEqual(await noAccount.credentialsForImage({} as KubernetesApiClient, podWithServiceAccount({ serviceAccountName: "" }), image), []);
    assert.deepEqual(await noAccount.credentialsForImage({} as KubernetesApiClient, {} as KubernetesObject, image), []);

    for (const incompletePod of [podWithServiceAccount({ name: "" }), podWithServiceAccount({ uid: "" })]) {
      assert.deepEqual(await provider.credentialsForImage(api, incompletePod, image), []);
    }

    const missingUidApi = {
      get: async () => ({ metadata: { annotations: { team: "payments" } } }),
    } as unknown as KubernetesApiClient;
    assert.deepEqual(await provider.credentialsForImage(missingUidApi, pod, image), []);

    const missingMetadataApi = { get: async () => ({}) } as unknown as KubernetesApiClient;
    assert.deepEqual(await provider.credentialsForImage(missingMetadataApi, pod, image), []);

    const missingRequiredAnnotationApi = {
      get: async () => ({ metadata: { uid: "account-uid", annotations: { zone: "west" } } }),
    } as unknown as KubernetesApiClient;
    assert.deepEqual(await provider.credentialsForImage(missingRequiredAnnotationApi, pod, image), []);

    const missingAnnotationsApi = { get: async () => ({ metadata: { uid: "account-uid" } }) } as unknown as KubernetesApiClient;
    assert.deepEqual(await provider.credentialsForImage(missingAnnotationsApi, pod, image), []);

    const emptyTokenApi = {
      get: async () => ({ metadata: { uid: "account-uid", annotations: { team: "payments" } } }),
      create: async () => ({ status: { token: "" } }),
    } as unknown as KubernetesApiClient;
    assert.deepEqual(await provider.credentialsForImage(emptyTokenApi, podWithServiceAccount({ uid: "empty-token-pod" }), image), []);

    const invalidExpirationApi = {
      get: async () => ({ metadata: { uid: "account-uid", annotations: { team: "payments" } } }),
      create: async () => ({ status: { token: "bound-token", expirationTimestamp: "not-a-time" } }),
    } as unknown as KubernetesApiClient;
    assert.deepEqual(await provider.credentialsForImage(invalidExpirationApi, podWithServiceAccount({ uid: "bad-expiration-pod" }), image), []);

    const missingStatusApi = {
      get: async () => ({ metadata: { uid: "account-uid", annotations: { team: "payments" } } }),
      create: async () => ({}),
    } as unknown as KubernetesApiClient;
    assert.deepEqual(await provider.credentialsForImage(missingStatusApi, podWithServiceAccount({ uid: "missing-status-pod" }), image), []);

    const reverseAnnotationOrder = await sandbox.load(sandbox.configValue([sandbox.provider({
      tokenAttributes: providerTokenAttributes({
        requiredServiceAccountAnnotationKeys: ["zone"],
        optionalServiceAccountAnnotationKeys: ["team"],
      }),
    })]));
    assert.equal((await reverseAnnotationOrder.credentialsForImage(api, podWithServiceAccount({ uid: "reverse-order-pod" }), image))[0]?.password, "secret");

    const sharedCache = await sandbox.load(sandbox.configValue([sandbox.provider({
      env: [{ name: "MODE", value: "shared-token" }],
      tokenAttributes: providerTokenAttributes({ cacheType: "ServiceAccount" }),
    })]));
    assert.deepEqual(await sharedCache.credentialsForImage(api, pod, image), []);
  } finally {
    await sandbox.cleanup();
  }
});

test("bound service account tokens are reused, refreshed and removed after expiry", async (context) => {
  const sandbox = await createProviderSandbox();
  try {
    let now = 1_000_000;
    context.mock.method(Date, "now", () => now);
    let tokenRequests = 0;
    const api = {
      get: async () => ({ metadata: { uid: "account-uid", annotations: {} } }),
      create: async () => {
        tokenRequests += 1;
        return { status: { token: `token-${tokenRequests}`, expirationTimestamp: new Date(now + 100_000).toISOString() } };
      },
    } as unknown as KubernetesApiClient;
    const plugin = await sandbox.load(sandbox.configValue([sandbox.provider({
      env: [{ name: "MODE", value: "echo-token" }],
      tokenAttributes: providerTokenAttributes(),
    })]));
    const pod = podWithServiceAccount();

    assert.equal((await plugin.credentialsForImage(api, pod, image))[0]?.password, "token-1");
    assert.equal((await plugin.credentialsForImage(api, pod, image))[0]?.password, "token-1");
    assert.equal(tokenRequests, 1);

    now += 81_000;
    assert.equal((await plugin.credentialsForImage(api, pod, image))[0]?.password, "token-2");
    assert.equal(tokenRequests, 2);

    now += 120_000;
    assert.equal((await plugin.credentialsForImage(api, pod, image))[0]?.password, "token-3");
    assert.equal(tokenRequests, 3);
  } finally {
    await sandbox.cleanup();
  }
});
