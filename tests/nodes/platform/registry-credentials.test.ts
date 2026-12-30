import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { imagePullAuthConfigs, imageRepositoryReference, registryKeyMatchesImage } from "../../../src/node/registry-credentials.js";

test("image pull credentials follow registry keyring matching and Docker Hub fallback", async () => {
  const configs: Record<string, Record<string, unknown>> = {
    first: {
      "https://index.docker.io/v1/": { username: "hub", password: "value" },
      "registry.example.test": { username: "base", password: "value" },
      "registry.example.test/team": { username: "team", password: "value" },
      "*.example.test:5000": { username: "wildcard", password: "value" },
      "[::1]:5000": { username: "ipv6", password: "value" },
    },
    second: {
      "docker.io/library": { username: "explicit", password: "value" },
      "registry.example.test/team": { auth: Buffer.from("rotated:value").toString("base64") },
    },
  };
  const api = { get: async (path: string): Promise<KubernetesObject> => {
    const name = path.split("/").at(-1)!;
    return { apiVersion: "v1", kind: "Secret", metadata: { name }, type: "kubernetes.io/dockerconfigjson",
      data: { ".dockerconfigjson": Buffer.from(JSON.stringify({ auths: configs[name] })).toString("base64") } };
  } } as unknown as KubernetesApiClient;
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "ns" },
    spec: { imagePullSecrets: [{ name: "first" }, { name: "second" }] } };
  const usernames = async (image: string) => (await imagePullAuthConfigs(api, pod, image)).map((auth) => auth.username);
  assert.deepEqual(await usernames("nginx:latest"), ["explicit"]);
  assert.deepEqual(await usernames("library/nginx:1"), ["explicit"]);
  assert.deepEqual(await usernames("other/image:1"), ["hub"]);
  assert.deepEqual(await usernames("docker.io/library/nginx:1"), ["explicit"]);
  assert.deepEqual(await usernames("registry.example.test/team/app:1"), ["team", "rotated", "base"]);
  assert.deepEqual(await usernames("registry.example.test/teammate/app"), ["team", "rotated", "base"]);
  assert.deepEqual(await usernames("registry.example.test:5000/team/app"), ["wildcard"]);
  assert.deepEqual(await usernames("[::1]:5000/team/app"), ["ipv6"]);
  assert.deepEqual(await usernames("other.example.org/app"), []);
  assert.deepEqual(await usernames("localhost/app"), []);
  assert.equal(imageRepositoryReference("nginx:latest"), "docker.io/library/nginx");
  assert.equal(imageRepositoryReference("nginx@sha256:abc"), "docker.io/library/nginx");
  assert.equal(imageRepositoryReference("example.test:5000/team/app:tag"), "example.test:5000/team/app");
  assert.equal(registryKeyMatchesImage("docker.io/library/nginx:latest", "docker.io/library"), true);
  assert.equal(registryKeyMatchesImage("nginx:latest", "docker.io/library"), false);
});

test("registry keys with many wildcards match in linear time", () => {
  const label = "a".repeat(63);
  const start = performance.now();
  assert.equal(registryKeyMatchesImage(`${label}.example.com/app`, `${"*a".repeat(20)}*b.example.com`), false);
  assert.equal(registryKeyMatchesImage(`${label}.example.com/app`, `${"*a".repeat(20)}*.example.com`), true);
  assert.ok(performance.now() - start < 1_000);
  // The parts around a wildcard must not share characters.
  assert.equal(registryKeyMatchesImage("ab.example.com/app", "ab*b.example.com"), false);
  assert.equal(registryKeyMatchesImage("abab.example.com/app", "a*ba*b.example.com"), true);
});
