import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import test from "node:test";
import { normalizeTrustBundles, validateClusterTrustBundle } from "../../src/api/cluster-trust-bundle.js";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { RbacAuthorizer } from "../../src/auth/rbac-authorizer.js";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import { matchesTrustBundleSelector } from "../../src/node/cluster-trust-bundle.js";
import { KubernetesApiError, type KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";
import { withoutMemoryMounts } from "../helpers/volume-mounts.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

const certificate = rootCertificates[0]!;
const nonCaCertificate = `-----BEGIN CERTIFICATE-----
MIIBhTCCASqgAwIBAgIUdJbK7BOd136seQoTT9GNtZTfgK0wCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwObm9uLWNhLmV4YW1wbGUwHhcNMjYxMjIxMTYwMzEyWhcNMzYx
MjE4MTYwMzEyWjAZMRcwFQYDVQQDDA5ub24tY2EuZXhhbXBsZTBZMBMGByqGSM49
AgEGCCqGSM49AwEHA0IABIQay+zfL8WjbbYOaDUl4LMu1G0FborsMUHdhnFhGSJE
HchelOcajOfZNeGUHqcadpwqi/pprLdtIhjW+6dhd7SjUDBOMB0GA1UdDgQWBBQP
iuXf8qwF0NasoUxLczqLg470QTAfBgNVHSMEGDAWgBQPiuXf8qwF0NasoUxLczqL
g470QTAMBgNVHRMBAf8EAjAAMAoGCCqGSM49BAMCA0kAMEYCIQDV6nryxTCGr2yn
S6mrMaZMgIEwmgNm4hvzG3AZurAYYQIhAKTb4oqi8C3OKeK8/ennJlkVQt+rYs+5
8TXqcPWKlTKT
-----END CERTIFICATE-----
`;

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

test("trust bundle selectors match labels and supported expressions", () => {
  const value: KubernetesObject = {
    apiVersion: "certificates.k8s.io/v1", kind: "ClusterTrustBundle",
    metadata: { name: "roots", labels: { team: "platform", visibility: "public" } },
  };
  assert.equal(matchesTrustBundleSelector(value, null), false);
  assert.equal(matchesTrustBundleSelector(value, {}), true);
  assert.equal(matchesTrustBundleSelector(value, { matchLabels: { team: "platform" } }), true);
  assert.equal(matchesTrustBundleSelector(value, { matchLabels: { team: "security" } }), false);
  assert.equal(matchesTrustBundleSelector(value, { matchLabels: "invalid" }), true);

  assert.equal(matchesTrustBundleSelector(value, { matchExpressions: [
    { key: "team", operator: "In", values: ["platform"] },
    { key: "environment", operator: "NotIn", values: ["development"] },
    { key: "visibility", operator: "Exists" },
    { key: "owner", operator: "DoesNotExist" },
  ] }), true);
  assert.equal(matchesTrustBundleSelector(value, { matchExpressions: [{ key: "team", operator: "In", values: ["security"] }] }), false);
  assert.equal(matchesTrustBundleSelector(value, { matchExpressions: [{ key: "team", operator: "In", values: "invalid" }] }), false);
  assert.equal(matchesTrustBundleSelector(value, { matchExpressions: [{ key: "team", operator: "NotIn", values: ["platform"] }] }), false);
  assert.equal(matchesTrustBundleSelector(value, { matchExpressions: [{ key: "owner", operator: "Exists" }] }), false);
  assert.equal(matchesTrustBundleSelector(value, { matchExpressions: [{ key: "visibility", operator: "DoesNotExist" }] }), false);
  assert.throws(() => matchesTrustBundleSelector(value, { matchExpressions: [null] }), /invalid trust bundle label selector/);
  assert.throws(() => matchesTrustBundleSelector(value, { matchExpressions: [{ key: 1, operator: "Exists" }] }), /invalid trust bundle label selector/);
  assert.throws(() => matchesTrustBundleSelector(value, { matchExpressions: [{ key: "team", operator: "Equals" }] }), /invalid trust bundle label selector operator/);
  assert.equal(matchesTrustBundleSelector({ ...value, metadata: { name: "unlabeled" } }, {
    matchExpressions: [{ key: "team", operator: "DoesNotExist" }],
  }), true);
});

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

test("trust bundle validation rejects malformed PEM and signer-name components", () => {
  const invalidBundle = (trustBundle: string) => validateClusterTrustBundle({
    ...bundle("roots"), spec: { trustBundle },
  });
  assert.throws(() => invalidBundle("-----BEGIN PRIVATE KEY-----\nYWJj\n-----END PRIVATE KEY-----\n"), /only CERTIFICATE blocks/);
  assert.throws(() => invalidBundle(certificate.replace("-----BEGIN CERTIFICATE-----\n", "-----BEGIN CERTIFICATE-----\nProc-Type: 4,ENCRYPTED\n")), /PEM block headers are forbidden/);
  assert.throws(() => invalidBundle("-----BEGIN CERTIFICATE-----\nYR==\n-----END CERTIFICATE-----\n"), /invalid PEM data/);

  for (const signerName of ["invalid/signer", "/signer", "example.com/"]) {
    assert.throws(() => validateClusterTrustBundle(bundle("roots", signerName)), ApiError);
  }
  assert.throws(() => validateClusterTrustBundle({ ...bundle("roots"), metadata: {} } as KubernetesObject), ApiError);
  assert.throws(() => validateClusterTrustBundle({ ...bundle("roots"), spec: null } as unknown as KubernetesObject), ApiError);
  assert.throws(() => validateClusterTrustBundle({ ...bundle("roots"), spec: { trustBundle: null } }), ApiError);
  assert.throws(() => validateClusterTrustBundle({ ...bundle("roots"), spec: { trustBundle: "x".repeat(1024 * 1024 + 1) } }), ApiError);
  assert.throws(() => validateClusterTrustBundle({ ...bundle("roots"), spec: { trustBundle: nonCaCertificate } }), /certificate must be a CA/);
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
      { clusterTrustBundle: { signerName: "example.com/signer", optional: true, path: "unselected.pem" } },
    ] } }] },
  };
  try {
    await manager.prepare(pod);
    const path = join(directory, "uid", "volumes", "trust");
    assert.equal(await readFile(join(path, "roots.pem"), "utf8"), normalizeTrustBundles([certificate]));
    assert.equal(await readFile(join(path, "empty.pem"), "utf8"), "");
    assert.equal(await readFile(join(path, "unselected.pem"), "utf8"), "");
    bundles[0]!.spec = { signerName: "example.com/signer", trustBundle: rootCertificates[1]! };
    await manager.prepare(pod);
    assert.equal(await readFile(join(path, "roots.pem"), "utf8"), normalizeTrustBundles([certificate, rootCertificates[1]!]));
    bundles = [];
    await assert.rejects(manager.prepare(pod), /matched no bundles/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("projected trust bundle sources require one valid selector", async () => {
  const directory = await mkdtemp(join(tmpdir(), "cluster-trust-selector-"));
  const api = { get: async () => bundle("roots"), list: async () => ({ items: [] }) } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  const cases: Array<{ name: string; source: Record<string, unknown> }> = [
    { name: "missing selector", source: { path: "roots.pem" } },
    { name: "both selectors", source: { name: "roots", signerName: "example.com/signer", path: "roots.pem" } },
    { name: "name and label selector", source: { name: "roots", labelSelector: { matchLabels: { version: "live" } }, path: "roots.pem" } },
  ];
  try {
    for (const [index, entry] of cases.entries()) {
      await assert.rejects(manager.prepare({ apiVersion: "v1", kind: "Pod", metadata: {
        name: entry.name, namespace: "default", uid: `pod-${index}`,
      }, spec: { volumes: [{ name: "trust", projected: { sources: [{ clusterTrustBundle: entry.source }] } }] } }),
      /requires either name or signerName with an optional labelSelector/);
    }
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
