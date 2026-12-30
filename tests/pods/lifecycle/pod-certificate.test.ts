import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { constants, createPrivateKey, createPublicKey, generateKeyPairSync, sign, X509Certificate } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { certificateChainBlocks, validPodCertificateSigner, validatePodCertificateProjections,
  validatePodCertificateRequest, validatePodCertificateStatus } from "../../../src/api/pod-certificate.js";
import { ApiError } from "../../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject, StatusCause } from "../../../src/api/types.js";
import { RbacAuthorizer } from "../../../src/auth/rbac-authorizer.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../../src/node/pod-volume-manager.js";
import { withoutMemoryMounts } from "../../helpers/volume-mounts.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import { createPodCertificateCSR, parsePodCertificateCSR, podCertificateKeyTypes } from "../../../src/util/pkcs10.js";

const execute = promisify(execFile);
const openssl = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

function request(csr: Buffer): KubernetesObject {
  return {
    apiVersion: "certificates.k8s.io/v1", kind: "PodCertificateRequest", metadata: { name: "request", namespace: "default" },
    spec: {
      signerName: "example.com/signer", podName: "pod", podUID: "pod-uid", serviceAccountName: "default",
      serviceAccountUID: "sa-uid", nodeName: "node", nodeUID: "node-uid", maxExpirationSeconds: 86400,
      stubPKCS10Request: csr.toString("base64"),
    },
  };
}

test("Pod certificate request normalization defaults the maximum expiration", async () => {
  const registry = new ResourceRegistry();
  const { request: csr } = await createPodCertificateCSR("ED25519");
  const object = request(csr);
  delete object.spec!.maxExpirationSeconds;
  const resource = registry.getByPlural("podcertificaterequests", "certificates.k8s.io", "v1")!;
  const normalized = normalizeObject(object, resource, "default");
  assert.equal(normalized.spec?.maxExpirationSeconds, 86_400);
});

test("Pod certificate requests verify all supported key types and signatures", async () => {
  for (const type of podCertificateKeyTypes) {
    const { request: csr, privateKey } = await createPodCertificateCSR(type);
    const parsed = parsePodCertificateCSR(csr);
    assert.equal(parsed.keyType, type);
    assert.ok(parsed.publicKey.equals(createPublicKey(createPrivateKey(privateKey))));
    validatePodCertificateRequest(request(csr));
    const damaged = Buffer.from(csr);
    damaged[damaged.length - 1] = (damaged[damaged.length - 1] ?? 0) ^ 1;
    assert.throws(() => validatePodCertificateRequest(request(damaged)), ApiError);
  }
});

test("Pod certificate requests accept supported legacy keys with matching proofs", () => {
  const pairs = [generateKeyPairSync("ed25519"), generateKeyPairSync("ec", { namedCurve: "secp384r1" }),
    generateKeyPairSync("rsa", { modulusLength: 3072 })];
  for (const { publicKey, privateKey } of pairs) {
    const object = request(Buffer.alloc(0));
    delete object.spec!.stubPKCS10Request;
    const algorithm = publicKey.asymmetricKeyType === "ed25519" ? null : "sha256";
    const key = publicKey.asymmetricKeyType === "rsa" ? { key: privateKey, padding: constants.RSA_PKCS1_PSS_PADDING } : privateKey;
    object.spec!.pkixPublicKey = publicKey.export({ format: "der", type: "spki" }).toString("base64");
    object.spec!.proofOfPossession = sign(algorithm, Buffer.from("pod-uid"), key).toString("base64");
    validatePodCertificateRequest(object);
    object.spec!.podUID = "another-pod";
    assert.throws(() => validatePodCertificateRequest(object), ApiError);
  }
});

test("Pod certificate projections validate signer lifetimes and output paths", () => {
  assert.equal(validPodCertificateSigner("example.com/signer"), true);
  for (const value of [undefined, "signer", "example.com/", "example.com/a/b", "EXAMPLE.com/signer"]) {
    assert.equal(validPodCertificateSigner(value), false);
  }
  const causes: StatusCause[] = [];
  validatePodCertificateProjections({ volumes: [{ name: "credentials", projected: { sources: [
    { podCertificate: { signerName: "example.com/signer", keyType: "ED25519", credentialBundlePath: "bundle.pem",
      maxExpirationSeconds: 3600, userAnnotations: { "example.com/team": "web" } } },
    { podCertificate: { signerName: "kubernetes.io/signer", keyType: "ED25519", keyPath: "../key.pem",
      certificateChainPath: "/chain.pem", maxExpirationSeconds: 86_401, userAnnotations: { invalid: "value" } } },
    { podCertificate: { signerName: "invalid", keyType: "unknown", maxExpirationSeconds: "long" } },
  ] } }] }, "spec", causes);
  const fields = causes.map((cause) => cause.field);
  const base = "spec.volumes[0].projected.sources";
  assert.deepEqual(fields, [
    `${base}[1].podCertificate.maxExpirationSeconds`, `${base}[1].podCertificate.userAnnotations`,
    `${base}[1].podCertificate.keyPath`, `${base}[1].podCertificate.certificateChainPath`,
    `${base}[2].podCertificate.signerName`, `${base}[2].podCertificate.keyType`,
    `${base}[2].podCertificate.maxExpirationSeconds`, `${base}[2].podCertificate`,
  ]);
});

test("Pod certificate status accepts terminal outcomes and rejects incomplete issuance", () => {
  const previous = request(Buffer.alloc(0));
  for (const type of ["Denied", "Failed"]) {
    const completed = { ...previous, status: { conditions: [{ type, status: "True" }] } };
    validatePodCertificateStatus(completed, previous);
    validatePodCertificateStatus(completed, completed);
    assert.throws(() => validatePodCertificateStatus({ ...completed, status: {} }, completed), ApiError);
    assert.throws(() => validatePodCertificateStatus({ ...completed, status: { ...completed.status, certificateChain: "unexpected" } }, previous), ApiError);
  }
  assert.throws(() => validatePodCertificateStatus({ ...previous, status: { conditions: [{ type: "Issued", status: "True" }] } }, previous), ApiError);
  assert.throws(() => certificateChainBlocks(""), /empty/);
  assert.throws(() => certificateChainBlocks("-----BEGIN PUBLIC KEY-----\nAA==\n-----END PUBLIC KEY-----"), /CERTIFICATE/);
});

test("node certificate requests are bound to the assigned Pod and signer", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!, accounts = registry.getByPlural("serviceaccounts")!;
  await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node", uid: "node-uid" } });
  await store.create(accounts, { apiVersion: "v1", kind: "ServiceAccount", metadata: { name: "default", namespace: "default", uid: "sa-uid" } });
  await store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "default", uid: "pod-uid" },
    spec: { nodeName: "node", serviceAccountName: "default", volumes: [{ name: "credentials", projected: {
      sources: [{ podCertificate: { signerName: "example.com/signer", keyType: "ED25519", credentialBundlePath: "bundle" } }],
    } }] },
  });
  const authorizer = new RbacAuthorizer(store, registry);
  const node = { username: "system:node:node", groups: ["system:nodes"] };
  const { request: csr } = await createPodCertificateCSR("ED25519");
  const object = request(csr), resource = registry.getByPlural("podcertificaterequests", "certificates.k8s.io")!;
  assert.equal(await authorizer.isAllowed(node, { verb: "create", group: "certificates.k8s.io", resource: resource.plural }), true);
  await authorizer.authorizeObjectWrite(node, resource, object, "default");
  await assert.rejects(authorizer.authorizeObjectWrite(node, resource, { ...object, spec: { ...object.spec, signerName: "example.com/other" } }, "default"), ApiError);
  await assert.rejects(authorizer.authorizeObjectWrite(node, resource, { ...object, spec: { ...object.spec, nodeName: "other" } }, "default"), ApiError);
  assert.equal(await authorizer.isAllowed(node, { verb: "list", group: "certificates.k8s.io", resource: resource.plural, fieldSelector: "spec.nodeName=node" }), true);
  assert.equal(await authorizer.isAllowed(node, { verb: "list", group: "certificates.k8s.io", resource: resource.plural }), false);
  const updated = { ...object, status: { conditions: [{ type: "Denied", status: "True" }] } };
  await assert.rejects(authorizer.authorizeObjectWrite({ username: "signer", groups: [] }, resource, updated, "default", object), ApiError);
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io")!;
  const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io")!;
  await store.create(roles, { apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name: "signer" },
    rules: [{ apiGroups: ["certificates.k8s.io"], resources: ["signers"], verbs: ["sign"], resourceNames: ["example.com/*"] }] });
  await store.create(bindings, { apiVersion: bindings.apiVersion, kind: bindings.kind, metadata: { name: "signer" },
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: "signer" }, subjects: [{ kind: "User", name: "signer" }] });
  await authorizer.authorizeObjectWrite({ username: "signer", groups: [] }, resource, updated, "default", object);
});

test("Pod certificate projection rotates an issued credential atomically", { skip: !openssl }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-certificate-"));
  const caKey = join(directory, "ca.key"), caCert = join(directory, "ca.pem");
  await execute("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", caKey, "-out", caCert, "-days", "2", "-subj", "/CN=test-ca"]);
  const requests: KubernetesObject[] = [];
  const api = {
    get: async (path: string) => {
      if (path.includes("/nodes/")) return { metadata: { uid: "node-uid" } };
      if (path.includes("/serviceaccounts/")) return { metadata: { uid: "sa-uid" } };
      return requests.find((entry) => path.endsWith("/" + entry.metadata.name));
    },
    create: async (_path: string, value: KubernetesObject) => {
      const object = structuredClone(value);
      object.metadata.name = "request-" + requests.length;
      requests.push(object);
      return object;
    },
  } as unknown as KubernetesApiClient;
  const manager = withoutMemoryMounts(new PodVolumeManager(api, directory, {} as CsiNodePluginManager, "node"));
  const pod: KubernetesObject = {
    apiVersion: "v1", kind: "Pod", metadata: { name: "pod", namespace: "default", uid: "pod-uid" },
    spec: { nodeName: "node", serviceAccountName: "default", volumes: [{ name: "credentials", projected: { sources: [
      { podCertificate: { signerName: "example.com/signer", keyType: "ECDSAP256", credentialBundlePath: "bundle.pem", keyPath: "key.pem", certificateChainPath: "chain.pem" } },
    ] } }] },
  };
  async function issue(index: number, refreshAt: number): Promise<void> {
    const object = requests[index]!;
    const csr = join(directory, "request.der"), chain = join(directory, "chain.pem");
    await writeFile(csr, Buffer.from(String(object.spec?.stubPKCS10Request), "base64"));
    await execute("openssl", ["x509", "-req", "-inform", "DER", "-in", csr, "-CA", caCert, "-CAkey", caKey,
      "-set_serial", String(index + 1), "-days", "1", "-out", chain]);
    const certificateChain = await readFile(chain, "utf8"), leaf = new X509Certificate(certificateChain);
    object.status = {
      conditions: [{ type: "Issued", status: "True", reason: "Issued", message: "", lastTransitionTime: new Date().toISOString() }],
      certificateChain, notBefore: new Date(leaf.validFrom).toISOString(), notAfter: new Date(leaf.validTo).toISOString(),
      beginRefreshAt: new Date(refreshAt).toISOString(),
    };
  }
  try {
    await assert.rejects(manager.prepare(pod), /awaiting issuance/);
    assert.equal(requests.length, 1);
    await assert.rejects(manager.prepare(pod), /awaiting issuance/);
    assert.equal(requests.length, 1);
    await issue(0, Date.now() - 301_000);
    await manager.prepare(pod);
    assert.equal(requests.length, 2);
    const root = join(directory, "pod-uid", "volumes", "credentials");
    const key = await readFile(join(root, "key.pem"), "utf8");
    const chain = await readFile(join(root, "chain.pem"), "utf8");
    assert.ok(new X509Certificate(chain).checkPrivateKey(createPrivateKey(key)));
    assert.equal(await readFile(join(root, "bundle.pem"), "utf8"), key + chain);
    await issue(1, Date.now() + 12 * 3600_000);
    validatePodCertificateStatus(requests[1]!, { ...requests[1]!, status: {} });
    await manager.prepare(pod);
    assert.notEqual(await readFile(join(root, "key.pem"), "utf8"), key);
    await manager.cleanupPod("pod-uid");
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("certificate API validates requests and protects status updates", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const base = `http://127.0.0.1:${address.port}/apis/certificates.k8s.io/v1/namespaces/default/podcertificaterequests`;
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const { request: csr } = await createPodCertificateCSR("ED25519");
    const object = request(csr);
    const created = await fetch(base, { method: "POST", headers, body: JSON.stringify(object) });
    assert.equal(created.status, 201, await created.clone().text());
    const stored = await created.json() as KubernetesObject;
    assert.deepEqual(stored.status, {});
    const updated = await fetch(base + "/request", { method: "PATCH", headers: { ...headers, "content-type": "application/merge-patch+json" },
      body: JSON.stringify({ spec: { signerName: "example.com/other" } }) });
    assert.equal(updated.status, 422, await updated.clone().text());
    const denied = { conditions: [{ type: "Denied", status: "True", reason: "Denied", message: "", lastTransitionTime: new Date().toISOString() }] };
    validatePodCertificateStatus({ ...stored, status: denied }, stored);
    const status = await fetch(base + "/request/status", { method: "PATCH", headers: { ...headers, "content-type": "application/json-patch+json" },
      body: JSON.stringify([{ op: "add", path: "/status/conditions", value: denied.conditions }]) });
    assert.equal(status.status, 200, await status.clone().text());
    const changed = await fetch(base + "/request/status", { method: "PATCH", headers: { ...headers, "content-type": "application/merge-patch+json" },
      body: JSON.stringify({ status: { conditions: [] } }) });
    assert.equal(changed.status, 422);
  } finally { await server.close(); }
});
