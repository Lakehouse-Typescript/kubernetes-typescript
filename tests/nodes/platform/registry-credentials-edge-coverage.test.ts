import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import {
  imagePullAuthConfigs,
  imagePullCredentials,
  imageRepositoryReference,
  matchingRegistryEntries,
  registryKeyMatchesImage,
} from "../../../src/node/registry-credentials.js";

type Secret = { value?: KubernetesObject; error?: unknown };

function client(secrets: Record<string, Secret>, requests: string[] = []): KubernetesApiClient {
  return {
    async get(path: string) {
      requests.push(path);
      const name = path.split("/").at(-1) ?? "";
      const secret = secrets[name];
      if (secret?.error !== undefined) throw secret.error;
      if (secret?.value === undefined) throw new KubernetesApiError(404, "NotFound", "missing Secret");
      return secret.value;
    },
  } as unknown as KubernetesApiClient;
}

function dockerSecret(name: string, config: string, metadata: KubernetesObject["metadata"] = {}): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Secret",
    metadata: { name, ...metadata },
    type: "kubernetes.io/dockerconfigjson",
    data: { ".dockerconfigjson": Buffer.from(config).toString("base64") },
  };
}

const bare = (value: object) => value as unknown as KubernetesObject;

function unlabelledSecret(value: string, encoded = true): KubernetesObject {
  return {
    apiVersion: "v1", kind: "Secret", type: "kubernetes.io/dockerconfigjson",
    data: { ".dockerconfigjson": encoded ? Buffer.from(value).toString("base64") : value },
  } as unknown as KubernetesObject;
}

function pod(secretNames: unknown[] = [], namespace?: string): KubernetesObject {
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "work", ...(namespace === undefined ? {} : { namespace }) },
    spec: { imagePullSecrets: secretNames },
  };
}

test("image pull Secret lookup deduplicates references and distinguishes missing from failed reads", async () => {
  const requests: string[] = [];
  const api = client({ denied: { error: new KubernetesApiError(403, "Forbidden", "denied") } }, requests);
  const value = await imagePullCredentials(api, pod([null, {}, { name: "" }, { name: "gone" }, { name: "gone" }]), "nginx:latest");
  assert.deepEqual(value, []);
  assert.deepEqual(requests, ["/api/v1/namespaces/default/secrets/gone"]);

  await assert.rejects(imagePullCredentials(api, pod([{ name: "denied" }], "team space"), "nginx:latest"),
    (error: unknown) => error instanceof KubernetesApiError && error.statusCode === 403);
  assert.equal(requests.at(-1), "/api/v1/namespaces/team%20space/secrets/denied");

  assert.deepEqual(await imagePullCredentials(api, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "work", namespace: "test" }, spec: {},
  }, "nginx:latest"), []);
  assert.deepEqual(await imagePullCredentials(api, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "work", namespace: "test" },
  }, "nginx:latest"), []);
});

test("tracked image credentials retain Secret identity and Docker Hub ordering ties", async () => {
  const secret = dockerSecret("tracked", JSON.stringify({ auths: {
    "registry.example.test": { username: "builder", password: "token" },
    "registry.example.test/team": { auth: Buffer.from("robot:secret").toString("base64") },
    "https://registry.example.test/v1/team": { username: "alias", password: "secret" },
    "user@registry.example.test/other": { username: "other", password: "secret" },
    "registry.example.test/user-only": { username: "user" },
    "registry.example.test/pass-only": { password: "pass" },
    "registry.example.test/empty": { username: "", password: "", auth: "" },
  } }), { namespace: "team", uid: "secret-uid" });
  const credentials = await imagePullCredentials(client({ tracked: { value: secret } }),
    pod([{ name: "tracked" }], "team"), "registry.example.test/app:1");
  assert.equal(credentials.length, 1);
  const source = credentials[0]?.source;
  assert.equal(source?.kind, "Secret");
  if (source?.kind === "Secret") {
    assert.deepEqual({ namespace: source.namespace, name: source.name, uid: source.uid },
      { namespace: "team", name: "tracked", uid: "secret-uid" });
    assert.ok(source.hash.length > 0);
  }
  const teamCredentials = await imagePullCredentials(client({ tracked: { value: secret } }),
    pod([{ name: "tracked" }], "team"), "registry.example.test/team/app:1");
  assert.deepEqual(teamCredentials.map((entry) => entry.auth.username), ["robot", "alias", "builder"]);

  const legacySecret: KubernetesObject = {
    apiVersion: "v1", kind: "Secret", metadata: { name: "legacy", namespace: "team", uid: "legacy-uid" },
    type: "kubernetes.io/dockercfg",
    data: { ".dockercfg": Buffer.from(JSON.stringify({ "registry.example.test": { username: "legacy", password: "token" } })).toString("base64") },
  };
  const legacy = await imagePullCredentials(client({ legacy: { value: legacySecret } }),
    pod([{ name: "legacy" }], "team"), "registry.example.test/app:1");
  assert.deepEqual(legacy.map((entry) => entry.auth.username), ["legacy"]);

  const sortedSecret = dockerSecret("sorted", JSON.stringify({ auths: {
    "registry.example.test/team": { username: "team", password: "secret" },
    "registry.example.test": { username: "root", password: "secret" },
  } }));
  const sorted = await imagePullCredentials(client({ sorted: { value: sortedSecret } }),
    pod([{ name: "sorted" }]), "registry.example.test/team/app:1");
  assert.deepEqual(sorted.map((entry) => entry.auth.username), ["team", "root"]);

  const tied = matchingRegistryEntries("nginx:latest", [
    { registry: "https://index.docker.io/v1/", id: "first" },
    { registry: "index.docker.io", id: "second" },
  ]);
  assert.deepEqual(tied.map((entry) => entry.id), ["first", "second"]);
  assert.deepEqual(matchingRegistryEntries("registry.example.test/team/app", [
    { registry: "registry.example.test", id: "root" },
    { registry: "registry.example.test/team", id: "team" },
    { registry: "registry.example.test/t", id: "short" },
  ]).map((entry) => entry.id), ["team", "short", "root"]);
});

test("registry Secret shapes validate base64, JSON and authentication fields", async () => {
  const values: Record<string, Secret> = {
    unsupported: { value: bare({ type: "Opaque", data: { ".dockerconfigjson": Buffer.from("{}").toString("base64") } }) },
    noData: { value: bare({ type: "kubernetes.io/dockerconfigjson" }) },
    noKey: { value: bare({ type: "kubernetes.io/dockerconfigjson", data: {} }) },
    empty: { value: bare({ type: "kubernetes.io/dockerconfigjson", data: { ".dockerconfigjson": "" } }) },
    noAuths: { value: dockerSecret("noAuths", "{}") },
    emptyAuths: { value: dockerSecret("emptyAuths", JSON.stringify({ auths: {} })) },
    emptyCredential: { value: dockerSecret("emptyCredential", JSON.stringify({ auths: { "registry.example.test": {} } })) },
    malformedJson: { value: dockerSecret("malformedJson", "not-json") },
    nonObjectJson: { value: dockerSecret("nonObjectJson", "[]") },
    malformedAuths: { value: dockerSecret("malformedAuths", JSON.stringify({ auths: [] })) },
    invalidEntry: { value: dockerSecret("invalidEntry", JSON.stringify({ auths: { "registry.example.test": null } })) },
    invalidUsername: { value: dockerSecret("invalidUsername", JSON.stringify({ auths: { "registry.example.test": { username: 1 } } })) },
    invalidPassword: { value: dockerSecret("invalidPassword", JSON.stringify({ auths: { "registry.example.test": { password: false } } })) },
    invalidAuthType: { value: dockerSecret("invalidAuthType", JSON.stringify({ auths: { "registry.example.test": { auth: 7 } } })) },
    invalidAuthBase64: { value: dockerSecret("invalidAuthBase64", JSON.stringify({ auths: { "registry.example.test": { auth: "%%%" } } })) },
    authWithoutSeparator: { value: dockerSecret("authWithoutSeparator", JSON.stringify({ auths: { "registry.example.test": {
      auth: Buffer.from("username-only").toString("base64"),
    } } })) },
    incompletePadding: { value: dockerSecret("incompletePadding", JSON.stringify({ auths: { "registry.example.test": { auth: "A" } } })) },
    nonCanonicalBase64: { value: dockerSecret("nonCanonicalBase64", JSON.stringify({ auths: { "registry.example.test": { auth: "AB==" } } })) },
    missingMetadataBadBase64: { value: unlabelledSecret("%%%", false) },
    missingMetadataBadJson: { value: unlabelledSecret("not-json") },
    missingMetadataBadAuths: { value: unlabelledSecret(JSON.stringify({ auths: [] })) },
    missingMetadataBadCredential: { value: unlabelledSecret(JSON.stringify({ auths: { "registry.example.test": null } })) },
  };
  const api = client(values);
  const pull = (name: string) => imagePullCredentials(api, pod([{ name }], "team"), "registry.example.test/app:1");

  for (const name of ["unsupported", "noData", "noKey", "empty", "noAuths", "emptyAuths", "emptyCredential"]) {
    assert.deepEqual(await pull(name), [], name);
  }
  for (const name of ["malformedJson", "nonObjectJson", "malformedAuths", "invalidEntry", "invalidUsername", "invalidPassword",
    "invalidAuthType", "invalidAuthBase64", "authWithoutSeparator", "incompletePadding", "nonCanonicalBase64",
    "missingMetadataBadBase64", "missingMetadataBadJson", "missingMetadataBadAuths", "missingMetadataBadCredential"]) {
    await assert.rejects(pull(name), Error, name);
  }
});

test("registry matching handles legacy Docker hosts, path boundaries, ports and incomplete references", async () => {
  const entries = [
    { registry: "https://index.docker.io/v1/", id: "legacy" },
    { registry: "docker.io", id: "non-canonical" },
    { registry: "*.example.test:5000/team", id: "wildcard" },
    { registry: "bad?host", id: "invalid" },
  ];
  assert.deepEqual(matchingRegistryEntries("localhost:5000/image", entries), []);
  assert.deepEqual(matchingRegistryEntries("nginx:latest", entries).map((entry) => entry.id), ["legacy"]);
  assert.deepEqual(matchingRegistryEntries("a.example.test:5000/team/app", entries).map((entry) => entry.id), ["wildcard"]);
  assert.deepEqual(matchingRegistryEntries("a.example.test:5001/team/app", entries), []);
  assert.equal(registryKeyMatchesImage("[::1]:5000/team/app", "[::1]:5000/team"), true);
  assert.equal(registryKeyMatchesImage("[::1/team/app", "[::1]:5000/team"), false);
  assert.equal(registryKeyMatchesImage("[::1]bad/team", "[::1]:5000/team"), false);
  assert.equal(registryKeyMatchesImage("", "registry.example.test"), false);
  assert.equal(registryKeyMatchesImage("registry.example.test:bad/team", "registry.example.test/team"), false);
  assert.equal(registryKeyMatchesImage("registry.example.test?tag=one/team", "registry.example.test/team"), false);
  assert.equal(registryKeyMatchesImage("registry.example.test/team", "registry.example.test?query"), false);
  assert.equal(registryKeyMatchesImage("registry.example.test", "other.example.test"), false);
  assert.equal(registryKeyMatchesImage("other.example.test/app", "registry.example.test"), false);
  assert.equal(registryKeyMatchesImage("nginx", "docker.io/library"), false);
  assert.equal(registryKeyMatchesImage("/image", "docker.io"), false);
  assert.deepEqual(await imagePullCredentials(client({ tracked: { value: dockerSecret("tracked", JSON.stringify({ auths: {
    "registry.example.test": { username: "user", password: "secret" },
  } })) } }), pod([{ name: "tracked" }]), "registry.example.test?bad/app"), []);
  assert.equal(imageRepositoryReference("not an image"), "docker.io/library/not an image");
  assert.equal(imageRepositoryReference("https://"), "docker.io/library/");
  assert.equal(imageRepositoryReference("bad host.example/team/app:tag"), "bad host.example/team/app");
  assert.equal(imageRepositoryReference("bad host:port/team/app"), "bad host:port/team/app");
  assert.equal(imageRepositoryReference("bad host.example/team/app@sha256:abc"), "bad host.example/team/app");
  assert.deepEqual(matchingRegistryEntries("/image", entries), []);
});

test("image pull auth config helper returns only the resolved auth configs", async () => {
  const secret = dockerSecret("auth", JSON.stringify({ auths: {
    "registry.example.test": { username: "builder", password: "token" },
  } }));
  const result = await imagePullAuthConfigs(
    client({ auth: { value: secret } }),
    pod([{ name: "auth" }], "build"),
    "registry.example.test/team/app:1",
  );

  assert.deepEqual(result, [{ username: "builder", password: "token" }]);
});

