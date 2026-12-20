import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import test from "node:test";
import { normalizeTrustBundles, validateClusterTrustBundle } from "../src/api/cluster-trust-bundle.js";
import { ApiError } from "../src/api/errors.js";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { RbacAuthorizer } from "../src/auth/rbac-authorizer.js";
import type { CsiNodePluginManager } from "../src/node/csi-node-plugins.js";
import { KubernetesApiError, type KubernetesApiClient } from "../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../src/node/pod-volume-manager.js";
import { withoutMemoryMounts } from "./helpers/volume-mounts.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

const certificate = rootCertificates[0]!;

test("trust bundle API versions share storage and relocate legacy beta objects", async () => {
  const store = new MemoryObjectStore(), registry = new ResourceRegistry();
  const beta = registry.getByPlural("clustertrustbundles", "certificates.k8s.io", "v1beta1")!;
  const legacy = { ...beta, storageVersion: "v1beta1" };
  await store.create(legacy, {
    apiVersion: beta.apiVersion, kind: beta.kind, metadata: { name: "legacy", uid: "legacy-uid" },
    spec: { trustBundle: certificate },
  });
  const server = new KubeApiServer({ runtimeConfig: "certificates.k8s.io/v1beta1=true", host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/apis/certificates.k8s.io/";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const stable = await fetch(base + "v1/clustertrustbundles/legacy", { headers });
    const object = await stable.json() as KubernetesObject;
    assert.equal(stable.status, 200);
    assert.equal(object.apiVersion, "certificates.k8s.io/v1");
    assert.equal(object.metadata.uid, "legacy-uid");
    assert.equal(await store.get(legacy, undefined, "legacy"), undefined);
    const created = await fetch(base + "v1beta1/clustertrustbundles", {
      method: "POST", headers, body: JSON.stringify({ ...bundle("new"), apiVersion: beta.apiVersion }),
    });
    assert.equal(created.status, 201);
    const read = await fetch(base + "v1/clustertrustbundles/new", { headers });
    assert.equal(read.status, 200);
    assert.equal((await read.json() as KubernetesObject).apiVersion, "certificates.k8s.io/v1");
  } finally {
    await server.close();
    await server.store.close?.();
  }
});

function bundle(name: string, signerName?: string, labels?: Record<string, string>): KubernetesObject {
  return {
    apiVersion: "certificates.k8s.io/v1", kind: "ClusterTrustBundle",
    metadata: { name, ...(labels === undefined ? {} : { labels }) },
    spec: { ...(signerName === undefined ? {} : { signerName }), trustBundle: certificate },
  };
}

test("trust bundle validation checks signer prefixes and unique CA certificates", () => {
  validateClusterTrustBundle(bundle("roots"));
  validateClusterTrustBundle(bundle("example.com:signer:roots", "example.com/signer"));
  assert.throws(() => validateClusterTrustBundle(bundle("wrong", "example.com/signer")), ApiError);
  assert.throws(() => validateClusterTrustBundle(bundle("invalid:roots", "invalid")), (error) =>
    error instanceof ApiError && error.details.causes?.some((cause) => cause.field === "spec.signerName") === true);
  assert.throws(() => validateClusterTrustBundle({ ...bundle("roots"), spec: { trustBundle: certificate + certificate } }), ApiError);
  assert.throws(() => validateClusterTrustBundle({ ...bundle("roots"), spec: { trustBundle: "invalid" } }), ApiError);
  assert.throws(() => validateClusterTrustBundle({ ...bundle("roots"), spec: {
    trustBundle: "-----BEGIN CERTIFICATE-----\nYWJj\n-----END CERTIFICATE-----\n",
  } }), (error) => error instanceof ApiError && error.details.causes?.some((cause) =>
    cause.field === "spec.trustBundle" && cause.message === "certificate does not parse as X.509") === true);
  assert.equal(normalizeTrustBundles([certificate, certificate]), normalizeTrustBundles([certificate]));
});

test("projected trust bundles select, deduplicate and refresh certificates", async () => {
  const directory = await mkdtemp(join(tmpdir(), "cluster-trust-projection-"));
  let bundles = [
    bundle("example.com:signer:first", "example.com/signer", { version: "live" }),
    bundle("example.com:signer:second", "example.com/signer", { version: "live" }),
    bundle("other", undefined, { version: "old" }),
  ];
  const api = {
    list: async () => ({ items: bundles }),
    get: async () => { throw new KubernetesApiError(404, "NotFound", "missing"); },
  } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "default", uid: "uid" },
    spec: { volumes: [{ name: "trust", projected: { sources: [
      { clusterTrustBundle: { signerName: "example.com/signer", labelSelector: { matchLabels: { version: "live" } }, path: "roots.pem" } },
      { clusterTrustBundle: { name: "missing", optional: true, path: "empty.pem" } },
    ] } }] },
  };
  try {
    await manager.prepare(pod);
    const path = join(directory, "uid", "volumes", "trust");
    assert.equal(await readFile(join(path, "roots.pem"), "utf8"), normalizeTrustBundles([certificate]));
    assert.equal(await readFile(join(path, "empty.pem"), "utf8"), "");
    bundles[0]!.spec = { signerName: "example.com/signer", trustBundle: rootCertificates[1]! };
    await manager.prepare(pod);
    assert.equal(await readFile(join(path, "roots.pem"), "utf8"), normalizeTrustBundles([certificate, rootCertificates[1]!]));
    bundles = [];
    await assert.rejects(manager.prepare(pod), /matched no bundles/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("trust bundles are served with signer selectors and immutable signer names", async () => {
  const server = new KubeApiServer({ runtimeConfig: "certificates.k8s.io/v1beta1=true", host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const nativeServer = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = nativeServer.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = `http://127.0.0.1:${address.port}/apis/certificates.k8s.io/v1/clustertrustbundles`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const created = await fetch(base, { method: "POST", headers, body: JSON.stringify(bundle("example.com:signer:roots", "example.com/signer")) });
    assert.equal(created.status, 201, await created.text());
    const listed = await fetch(base + "?fieldSelector=" + encodeURIComponent("spec.signerName=example.com/signer"), { headers });
    const result = await listed.json() as { items: KubernetesObject[] };
    assert.equal(result.items.length, 1);
    const changed = await fetch(base + "/example.com%3Asigner%3Aroots", {
      method: "PATCH", headers: { ...headers, "content-type": "application/merge-patch+json" },
      body: JSON.stringify({ spec: { signerName: "example.com/other" } }),
    });
    assert.equal(changed.status, 422);
  } finally {
    await server.close();
  }
});

test("signer-linked bundles require signer or domain attest permission", async () => {
  const registry = new ResourceRegistry();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io", "v1");
  const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1");
  const resources = registry.getByPlural("clustertrustbundles", "certificates.k8s.io", "v1");
  assert.ok(roles && bindings && resources);
  const store = new MemoryObjectStore();
  await store.create(roles, { apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name: "attest" },
    rules: [{ apiGroups: ["certificates.k8s.io"], resources: ["signers"], verbs: ["attest"], resourceNames: ["example.com/*"] }] });
  await store.create(bindings, { apiVersion: bindings.apiVersion, kind: bindings.kind, metadata: { name: "attest" },
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "attest" }, subjects: [{ kind: "User", name: "writer" }] });
  const authorizer = new RbacAuthorizer(store, registry);
  await authorizer.start();
  try {
    const user = { username: "writer", groups: [] };
    await authorizer.authorizeObjectWrite(user, resources, bundle("example.com:signer:roots", "example.com/signer"), undefined);
    await authorizer.authorizeObjectWrite(user, resources, bundle("roots"), undefined);
    const previous = bundle("example.com:signer:roots", "example.com/signer");
    await authorizer.authorizeObjectWrite({ username: "gc-controller", groups: [] }, resources, {
      ...previous, metadata: { ...previous.metadata, finalizers: ["foregroundDeletion"] },
    }, undefined, previous);
    await assert.rejects(authorizer.authorizeObjectWrite({ username: "gc-controller", groups: [] }, resources, {
      ...previous, metadata: { ...previous.metadata, labels: { owner: "gc-controller" } },
    }, undefined, previous), (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
    await assert.rejects(authorizer.authorizeObjectWrite(user, resources, bundle("other.com:signer:roots", "other.com/signer"), undefined),
      (error: unknown) => error instanceof ApiError && error.reason === "Forbidden");
  } finally {
    authorizer.close();
  }
});
