import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { request as requestHttp } from "node:http";
import { createServer as createSecureServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import {
  certificateSigningRequestDER,
  prepareCertificateSigningRequestCreate,
  prepareCertificateSigningRequestUpdate,
  validateCertificateSigningRequest,
} from "../../src/api/certificate-signing-request.js";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry } from "../../src/api/resources.js";
import { isRecord, type KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";
import { createPodCertificateCSR } from "../../src/util/pkcs10.js";

const execute = promisify(execFile);
const kubectlAvailable = spawnSync("kubectl", ["version", "--client"], { stdio: "ignore" }).status === 0;
const opensslAvailable = spawnSync("openssl", ["version"], { stdio: "ignore" }).status === 0;

function requestPEM(der: Buffer): string {
  return Buffer.from("-----BEGIN CERTIFICATE REQUEST-----\n" +
    (der.toString("base64").match(/.{1,64}/g) ?? []).join("\n") +
    "\n-----END CERTIFICATE REQUEST-----\n").toString("base64");
}

function manifest(request: string): KubernetesObject {
  return { apiVersion: "certificates.k8s.io/v1", kind: "CertificateSigningRequest",
    metadata: { name: "example" }, spec: { request, signerName: "example.com/client", usages: ["digital signature", "client auth"] } };
}

test("certificate requests verify signatures, usages and signer names", async () => {
  for (const type of ["ECDSAP256", "ECDSAP384", "ECDSAP521", "ED25519", "RSA3072"] as const) {
    const { request } = await createPodCertificateCSR(type);
    const object = manifest(requestPEM(request));
    validateCertificateSigningRequest(object);
    const broken = Buffer.from(request);
    broken[broken.length - 1] = (broken[broken.length - 1] ?? 0) ^ 1;
    assert.throws(() => validateCertificateSigningRequest(manifest(requestPEM(broken))), ApiError);
  }
  const { request } = await createPodCertificateCSR("ED25519");
  const object = manifest(requestPEM(request));
  object.spec = { ...object.spec, signerName: "kubernetes.io/legacy-unknown", usages: ["client auth", "client auth"], expirationSeconds: 599 };
  assert.throws(() => validateCertificateSigningRequest(object), ApiError);
});

test("CSR preparation clears absent identity fields and preserves only the requested subresource data", async () => {
  const { request } = await createPodCertificateCSR("ED25519");
  const created = manifest(requestPEM(request));
  created.spec = { ...created.spec, uid: "old", extra: { old: ["value"] } };
  prepareCertificateSigningRequestCreate(created, { username: "requester", uid: "", groups: [], extra: {} });
  assert.equal(created.spec?.uid, undefined);
  assert.equal(created.spec?.extra, undefined);
  assert.deepEqual(created.status, { conditions: [] });

  const populated = manifest(requestPEM(request));
  prepareCertificateSigningRequestCreate(populated, { username: "requester", uid: "user-id", groups: ["users"], extra: { team: ["platform"] } });
  assert.equal(populated.spec?.uid, "user-id");
  assert.deepEqual(populated.spec?.extra, { team: ["platform"] });

  const previous = manifest(requestPEM(request));
  previous.spec = undefined;
  previous.status = undefined;
  const ordinary = manifest(requestPEM(request));
  prepareCertificateSigningRequestUpdate(ordinary, previous, undefined);
  assert.deepEqual(ordinary.spec, {});
  assert.deepEqual(ordinary.status, {});
  const approval = manifest(requestPEM(request));
  approval.status = {};
  prepareCertificateSigningRequestUpdate(approval, previous, "approval");
  assert.deepEqual(approval.status, {});
});

test("CSR validation reports malformed requests, usages, conditions and certificate PEM", async () => {
  const { request } = await createPodCertificateCSR("ED25519");
  const pem = requestPEM(request);
  const previous = manifest(pem);
  previous.status = { conditions: [
    { type: "Approved", status: "True" },
    { type: "Denied", status: "True" },
    { type: "Failed", status: "True" },
  ], certificate: "old certificate" };
  const candidate = manifest(pem);
  candidate.spec = { ...candidate.spec, signerName: 12, usages: ["unknown", "unknown"] };
  candidate.status = { conditions: [
    { type: "", status: "Unknown" },
    { type: "Approved", status: "False" },
    { type: "Approved", status: "True" },
    { type: "Denied", status: "Maybe" },
  ], certificate: Buffer.from("-----BEGIN CERTIFICATE-----\nProc-Type: 4,ENCRYPTED\n\n-----END CERTIFICATE-----\n").toString("base64") };
  assert.throws(() => validateCertificateSigningRequest(candidate, previous), ApiError);

  assert.throws(() => validateCertificateSigningRequest({
    apiVersion: "certificates.k8s.io/v1", kind: "CertificateSigningRequest", metadata: { name: "missing-spec" },
  }), ApiError);
  assert.throws(() => certificateSigningRequestDER(Buffer.from("-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----").toString("base64")),
    /expected CERTIFICATE REQUEST PEM block/);
  const emptyCertificate = manifest(pem);
  emptyCertificate.status = { certificate: Buffer.from("-----BEGIN CERTIFICATE-----\n\n-----END CERTIFICATE-----\n").toString("base64") };
  assert.throws(() => validateCertificateSigningRequest(emptyCertificate), ApiError);
});

test("RSA certificate requests support PKCS#1 and PSS signatures", { skip: !opensslAvailable }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "csr-signatures-"));
  try {
    for (const padding of ["pkcs1", "pss"]) {
      const key = join(directory, padding + ".key"), request = join(directory, padding + ".csr");
      await execute("openssl", ["req", "-new", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", request,
        "-subj", "/CN=example", "-sha384", ...(padding === "pss" ? ["-sigopt", "rsa_padding_mode:pss", "-sigopt", "rsa_pss_saltlen:digest"] : [])]);
      validateCertificateSigningRequest(manifest((await readFile(request)).toString("base64")));
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("CSR approval and signing use separate signer permissions and preserve protected fields", async () => {
  const directory = await mkdtemp(join(tmpdir(), "csr-api-"));
  const tokens = join(directory, "tokens.csv");
  await writeFile(tokens, "request-token,requester,request-uid,\napprove-token,approver,approve-uid,\nsign-token,signer,sign-uid,\nlimited-token,limited,limited-uid,\n");
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const roles = registry.getByPlural("clusterroles", "rbac.authorization.k8s.io")!;
  const bindings = registry.getByPlural("clusterrolebindings", "rbac.authorization.k8s.io")!;
  const csrRule = (resources: string[], verbs: string[], resourceNames?: string[]) => ({
    apiGroups: ["certificates.k8s.io"], resources, verbs, ...(resourceNames === undefined ? {} : { resourceNames }),
  });
  const users = [
    ["requester", [csrRule(["certificatesigningrequests"], ["create", "get", "update", "patch"]) ]],
    ["approver", [csrRule(["certificatesigningrequests"], ["get"]), csrRule(["certificatesigningrequests/approval"], ["get", "update", "patch"]), csrRule(["signers"], ["approve"], ["example.com/*"]) ]],
    ["signer", [csrRule(["certificatesigningrequests"], ["get"]), csrRule(["certificatesigningrequests/status"], ["get", "update", "patch"]), csrRule(["signers"], ["sign"], ["example.com/client"]) ]],
    ["limited", [csrRule(["certificatesigningrequests"], ["get"]), csrRule(["certificatesigningrequests/approval", "certificatesigningrequests/status"], ["update", "patch"]) ]],
  ] as const;
  for (const [username, rules] of users) {
    await store.create(roles, { apiVersion: roles.apiVersion, kind: roles.kind, metadata: { name: username }, rules });
    await store.create(bindings, { apiVersion: bindings.apiVersion, kind: bindings.kind, metadata: { name: username },
      roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: username }, subjects: [{ kind: "User", name: username }] });
  }
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, tokenAuthFile: tokens });
  await server.listen();
  const address = (server as unknown as { server: { address(): { port: number } } }).server.address();
  const base = "http://127.0.0.1:" + address.port;
  const collection = "/apis/certificates.k8s.io/v1/certificatesigningrequests";
  async function send(method: string, path: string, token: string, body?: unknown, contentType = "application/json") {
    const response = await fetch(base + path, { method, headers: { authorization: "Bearer " + token, "content-type": contentType },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const data: unknown = await response.json();
    return { status: response.status, data };
  }
  try {
    const { request } = await createPodCertificateCSR("ECDSAP256");
    const input = manifest(requestPEM(request));
    input.spec = { ...input.spec, username: "forged", groups: ["system:masters"] };
    input.status = { conditions: [{ type: "Approved", status: "True" }] };
    const created = await send("POST", collection, "request-token", input);
    assert.equal(created.status, 201, JSON.stringify(created.data));
    assert.ok(isRecord(created.data) && isRecord(created.data.spec) && isRecord(created.data.status));
    assert.equal(created.data.spec.username, "requester");
    assert.equal(created.data.spec.uid, "request-uid");
    assert.deepEqual(created.data.status.conditions, []);
    const path = collection + "/example";
    const patch = (suffix: string, token: string, body: unknown) => send("PATCH", path + suffix, token, body, "application/merge-patch+json");
    const approved = { type: "Approved", status: "True", reason: "Reviewed", message: "Approved" };
    assert.equal((await patch("", "request-token", { spec: { signerName: "other.example/client" }, status: { conditions: [approved] } })).status, 200);
    assert.equal((await patch("/approval", "limited-token", { status: { conditions: [approved] } })).status, 403);
    assert.equal((await patch("/approval", "sign-token", { status: { conditions: [approved] } })).status, 403);
    assert.equal((await patch("/approval", "approve-token", { metadata: { uid: "forged" }, status: { conditions: [approved] } })).status, 422);
    const approval = await patch("/approval", "approve-token", { metadata: { annotations: { reviewed: "yes" } }, spec: { signerName: "other.example/client" },
      status: { certificate: "Zm9yZ2Vk", conditions: [approved] } });
    assert.equal(approval.status, 200, JSON.stringify(approval.data));
    assert.ok(isRecord(approval.data) && isRecord(approval.data.spec) && isRecord(approval.data.status));
    assert.equal(approval.data.spec.signerName, "example.com/client");
    assert.ok(isRecord(approval.data.metadata) && isRecord(approval.data.metadata.annotations));
    assert.equal(approval.data.metadata.annotations.reviewed, "yes");
    assert.equal(approval.data.status.certificate, undefined);
    const storedConditions = approval.data.status.conditions;
    assert.ok(Array.isArray(storedConditions) && isRecord(storedConditions[0]));
    assert.equal(typeof storedConditions[0].lastTransitionTime, "string");
    assert.equal((await patch("/approval", "approve-token", { status: { conditions: [approved, { type: "Denied", status: "True" }] } })).status, 422);
    assert.equal((await patch("/status", "limited-token", { status: { conditions: [...storedConditions, { type: "Failed", status: "True" }] } })).status, 403);
    if (opensslAvailable) {
      const cert = join(directory, "issued.crt"), key = join(directory, "issued.key");
      await execute("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
        "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=example"]);
      const certificate = (await readFile(cert)).toString("base64");
      const issued = await patch("/status", "sign-token", { status: { certificate } });
      assert.equal(issued.status, 200, JSON.stringify(issued.data));
      assert.equal((await patch("/status", "sign-token", { status: { certificate: "" } })).status, 422);
      assert.equal((await patch("/status", "sign-token", { status: { certificate: "Zm9yZ2Vk" } })).status, 422);
    }
    const failed = await patch("/status", "sign-token", { status: { conditions: [...storedConditions, { type: "Failed", status: "True", reason: "Unavailable" }] } });
    assert.equal(failed.status, 200, JSON.stringify(failed.data));
    assert.equal((await patch("/status", "sign-token", { status: { conditions: [] } })).status, 422);
    const discovery = await send("GET", "/apis/certificates.k8s.io/v1", "request-token");
    assert.ok(isRecord(discovery.data) && Array.isArray(discovery.data.resources));
    assert.ok(discovery.data.resources.some((entry: unknown) => isRecord(entry) && entry.name === "certificatesigningrequests/approval"));
    if (kubectlAvailable && opensslAvailable) {
      const second = manifest(requestPEM(request));
      second.metadata.name = "kubectl-request";
      const added = await send("POST", collection, "request-token", second);
      assert.equal(added.status, 201, JSON.stringify(added.data));
      const cert = join(directory, "server.crt"), key = join(directory, "server.key");
      await execute("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
        "-keyout", key, "-out", cert, "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"]);
      const proxy = createSecureServer({ key: await readFile(key), cert: await readFile(cert) }, (request, response) => {
        const outgoing = requestHttp(base + request.url, { method: request.method, headers: request.headers }, (incoming) => {
          response.writeHead(incoming.statusCode ?? 502, incoming.headers);
          incoming.pipe(response);
        });
        outgoing.on("error", () => response.destroy());
        request.pipe(outgoing);
      });
      await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
      try {
        const address = proxy.address();
        assert.ok(address && typeof address !== "string");
        const result = await execute("kubectl", ["--server=https://127.0.0.1:" + address.port, "--token=approve-token",
          "--certificate-authority=" + cert, "--kubeconfig=/dev/null", "--cache-dir=" + directory,
          "certificate", "approve", "kubectl-request"]);
        assert.match(result.stdout, /approved/);
      } finally { await new Promise<void>((resolve, reject) => proxy.close((error) => error ? reject(error) : resolve())); }
    }
  } finally {
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});
