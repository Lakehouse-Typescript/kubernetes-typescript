import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { X509Certificate } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { ResourceRegistry } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { bootstrapSystemRbac } from "../src/auth/system-rbac-bootstrap.js";
import { CertificateController } from "../src/cluster/certificate-controller.js";
import {
  apiServerClientSigner, certificateRequestInfo, kubeletClientSigner, kubeletServingSigner,
  kubeletRequestValid, signCertificateRequest, signingRequestError,
} from "../src/cluster/certificate-signing.js";
import { readCertificateAuthorities } from "../src/config/certificate-signing.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

const execute = promisify(execFile);
const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

async function createCA(directory: string, name: string) {
  const certificateFile = join(directory, name + ".crt"), privateKeyFile = join(directory, name + ".key");
  await execute("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", privateKeyFile, "-out", certificateFile, "-days", "2", "-subj", "/CN=" + name,
    "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign"]);
  return { certificateFile, privateKeyFile, durationSeconds: 86400 };
}

async function createRequest(directory: string, name: string, subject: string, san?: string): Promise<string> {
  const key = join(directory, name + ".key"), request = join(directory, name + ".csr");
  await execute("openssl", ["req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
    "-keyout", key, "-out", request, "-subj", subject, ...(san === undefined ? [] : ["-addext", "subjectAltName=" + san])]);
  return (await readFile(request)).toString("base64");
}

async function waitForCertificate(store: MemoryObjectStore, registry: ResourceRegistry, name: string): Promise<KubernetesObject> {
  const resource = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1")!;
  for (let attempt = 0; attempt < 150; attempt++) {
    const object = await store.get(resource, undefined, name);
    if (object?.status?.certificate) return object;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error("certificate was not issued");
}

function csr(name: string, request: string, signer = kubeletClientSigner, username = "system:node:worker"): KubernetesObject {
  return {
    apiVersion: "certificates.k8s.io/v1", kind: "CertificateSigningRequest", metadata: { name },
    spec: { request, signerName: signer, username, groups: ["system:nodes"], usages: ["digital signature", "client auth"] },
    status: { conditions: [] },
  };
}

test("certificate authority configuration supports shared and per-signer keys", () => {
  assert.deepEqual(readCertificateAuthorities({}), {});
  assert.throws(() => readCertificateAuthorities({ KUBERNETES_CLUSTER_SIGNING_CERT_FILE: "ca" }), /together/);
  assert.throws(() => readCertificateAuthorities({ KUBERNETES_CLUSTER_SIGNING_DURATION_SECONDS: "599" }), /600/);
  const config = readCertificateAuthorities({
    KUBERNETES_CLUSTER_SIGNING_CERT_FILE: "ca", KUBERNETES_CLUSTER_SIGNING_KEY_FILE: "key",
    KUBERNETES_KUBELET_SERVING_SIGNING_CERT_FILE: "serving-ca", KUBERNETES_KUBELET_SERVING_SIGNING_KEY_FILE: "serving-key",
    KUBERNETES_CLUSTER_SIGNING_DURATION_SECONDS: "3600",
  });
  assert.equal(config[kubeletClientSigner]?.certificateFile, "ca");
  assert.equal(config[kubeletServingSigner]?.certificateFile, "serving-ca");
  assert.equal(config[apiServerClientSigner]?.durationSeconds, 3600);
});

test("kubelet approval checks requester permissions and signs only approved requests", { skip: !opensslAvailable }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "certificate-controller-"));
  try {
    const ca = await createCA(directory, "ca");
    const request = await createRequest(directory, "client", "/O=system:nodes/CN=system:node:worker");
    const withSAN = await createRequest(directory, "with-san", "/O=system:nodes/CN=system:node:worker", "DNS:worker");
    const other = await createRequest(directory, "other", "/O=other/CN=system:node:worker");
    const duplicateCN = await createRequest(directory, "duplicate-cn", "/O=system:nodes/CN=system:node:worker/CN=system:admin");
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    await bootstrapSystemRbac(store, registry);
    const resource = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1")!;
    const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1")!;
    const controller = new CertificateController(store, registry, { signers: { [kubeletClientSigner]: ca } });
    const pending = await store.create(resource, csr("self", request));
    await controller.reconcile(pending);
    assert.deepEqual((await store.get(resource, undefined, "self"))?.status?.conditions, []);
    await store.create(bindings, {
      apiVersion: bindings.apiVersion, kind: bindings.kind, metadata: { name: "self-node" },
      roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole",
        name: "system:certificates.k8s.io:certificatesigningrequests:selfnodeclient" },
      subjects: [{ kind: "Group", name: "system:nodes", apiGroup: "rbac.authorization.k8s.io" }],
    });
    await controller.reconcile(pending);
    const approved = (await store.get(resource, undefined, "self"))!;
    assert.ok(Array.isArray(approved.status?.conditions));
    assert.equal(approved.status.conditions[0].type, "Approved");
    await controller.reconcile(approved);
    const issued = (await store.get(resource, undefined, "self"))!;
    assert.equal(typeof issued.status?.certificate, "string");
    const cert = new X509Certificate(Buffer.from(String(issued.status?.certificate), "base64"));
    const root = new X509Certificate(await readFile(ca.certificateFile));
    assert.ok(cert.verify(root.publicKey));
    assert.match(cert.subject, /CN=system:node:worker/);
    assert.ok(cert.keyUsage?.includes("1.3.6.1.5.5.7.3.2"));
    assert.ok(cert.validToDate.getTime() <= root.validToDate.getTime());
    for (const [name, input] of [["san", withSAN], ["org", other], ["duplicate-cn", duplicateCN]]) {
      const object = await store.create(resource, csr(name!, input!));
      await controller.reconcile(object);
      assert.deepEqual((await store.get(resource, undefined, name!))?.status?.conditions, []);
    }
    const bootstrap = await store.create(resource, csr("bootstrap", request, kubeletClientSigner, "bootstrap-user"));
    await controller.reconcile(bootstrap);
    assert.deepEqual((await store.get(resource, undefined, "bootstrap"))?.status?.conditions, []);
    await store.create(bindings, {
      apiVersion: bindings.apiVersion, kind: bindings.kind, metadata: { name: "bootstrap-node" },
      roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole",
        name: "system:certificates.k8s.io:certificatesigningrequests:nodeclient" },
      subjects: [{ kind: "User", name: "bootstrap-user", apiGroup: "rbac.authorization.k8s.io" }],
    });
    await controller.reconcile(bootstrap);
    const bootstrapApproved = (await store.get(resource, undefined, "bootstrap"))!;
    assert.ok(Array.isArray(bootstrapApproved.status?.conditions) && bootstrapApproved.status.conditions.length === 1);
    const serving = csr("serving", withSAN, kubeletServingSigner);
    serving.spec = { ...serving.spec, usages: ["digital signature", "server auth"] };
    assert.equal(kubeletRequestValid(certificateRequestInfo(serving), serving, true), true);
    assert.equal(signingRequestError(certificateRequestInfo(serving), serving), undefined);
    await assert.rejects(signCertificateRequest(certificateRequestInfo(serving), serving,
      { ...ca, privateKeyFile: join(directory, "client.key") }), /CA pair/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("certificate controller resyncs requests after permission changes", { skip: !opensslAvailable }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "certificate-watch-"));
  const abort = new AbortController();
  let running: Promise<void> | undefined;
  try {
    const ca = await createCA(directory, "ca");
    const request = await createRequest(directory, "client", "/O=system:nodes/CN=system:node:worker");
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    await bootstrapSystemRbac(store, registry);
    const resource = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1")!;
    const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io", "v1")!;
    await store.create(resource, csr("rotation", request));
    const controller = new CertificateController(store, registry, { signers: { [kubeletClientSigner]: ca }, resyncMs: 30 });
    running = controller.run(abort.signal);
    await store.create(bindings, {
      apiVersion: bindings.apiVersion, kind: bindings.kind, metadata: { name: "self-node" },
      roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole",
        name: "system:certificates.k8s.io:certificatesigningrequests:selfnodeclient" },
      subjects: [{ kind: "Group", name: "system:nodes", apiGroup: "rbac.authorization.k8s.io" }],
    });
    const issued = await waitForCertificate(store, registry, "rotation");
    assert.ok(new X509Certificate(Buffer.from(String(issued.status?.certificate), "base64"))
      .verify(new X509Certificate(await readFile(ca.certificateFile)).publicKey));
  } finally {
    abort.abort();
    await running;
    await rm(directory, { recursive: true, force: true });
  }
});

test("signing supports RSA and Ed25519 authorities and reloads rotated keys", { skip: !opensslAvailable }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "certificate-ca-rotation-"));
  try {
    const request = await createRequest(directory, "client", "/CN=example");
    const object = csr("api-client", request, apiServerClientSigner);
    const info = certificateRequestInfo(object);
    const certificateFile = join(directory, "ca.crt"), privateKeyFile = join(directory, "ca.key");
    const config = { certificateFile, privateKeyFile, durationSeconds: 600 };
    let previous: X509Certificate | undefined;
    for (const algorithm of ["rsa:2048", "ed25519"]) {
      await execute("openssl", ["req", "-x509", "-newkey", algorithm, "-nodes", "-keyout", privateKeyFile,
        "-out", certificateFile, "-days", "2", "-subj", "/CN=" + algorithm,
        "-addext", "basicConstraints=critical,CA:TRUE"]);
      const issued = new X509Certificate(Buffer.from(await signCertificateRequest(info, object, config), "base64"));
      const root = new X509Certificate(await readFile(certificateFile));
      assert.ok(issued.verify(root.publicKey));
      if (previous !== undefined) assert.equal(issued.verify(previous.publicKey), false);
      assert.ok(issued.validToDate.getTime() - Date.now() <= 601_000);
      previous = root;
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("approved invalid requests receive a signer failure and serving certificates preserve SANs", { skip: !opensslAvailable }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "certificate-serving-"));
  try {
    const ca = await createCA(directory, "ca");
    const request = await createRequest(directory, "serving", "/O=system:nodes/CN=system:node:worker", "DNS:worker,IP:127.0.0.1");
    const registry = new ResourceRegistry(), store = new MemoryObjectStore();
    const resource = registry.getByPlural("certificatesigningrequests", "certificates.k8s.io", "v1")!;
    const controller = new CertificateController(store, registry, { signers: { [kubeletServingSigner]: ca } });
    const object = csr("serving", request, kubeletServingSigner);
    object.spec = { ...object.spec, usages: ["digital signature", "server auth"] };
    object.status = { conditions: [{ type: "Approved", status: "True", lastUpdateTime: "2026-01-01T00:00:00Z", lastTransitionTime: "2026-01-01T00:00:00Z" }] };
    const created = await store.create(resource, object);
    await controller.reconcile(created);
    const issued = (await store.get(resource, undefined, "serving"))!;
    const cert = new X509Certificate(Buffer.from(String(issued.status?.certificate), "base64"));
    assert.match(cert.subjectAltName ?? "", /DNS:worker/);
    assert.match(cert.subjectAltName ?? "", /IP Address:127.0.0.1/);
    assert.ok(cert.keyUsage?.includes("1.3.6.1.5.5.7.3.1"));
    const invalid = structuredClone(object);
    invalid.metadata = { name: "invalid" };
    invalid.spec = { ...invalid.spec, usages: ["client auth"] };
    await controller.reconcile(await store.create(resource, invalid));
    const failed = (await store.get(resource, undefined, "invalid"))!;
    assert.ok(Array.isArray(failed.status?.conditions) && failed.status.conditions.some((entry: { type?: string }) => entry.type === "Failed"));
    assert.equal(failed.status?.certificate, undefined);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
