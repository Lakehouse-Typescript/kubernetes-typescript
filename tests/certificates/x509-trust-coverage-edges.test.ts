import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { X509Certificate } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { TLSSocket } from "node:tls";
import { rootCertificates } from "node:tls";
import test from "node:test";
import {
  certificateChainTrustedBy,
  parseCertificateAuthorityBundle,
} from "../../src/auth/x509-trust.js";

test("CA bundle parsing reports malformed certificate blocks", () => {
  assert.throws(() => parseCertificateAuthorityBundle(Buffer.from(""), "client CA"), /at least one PEM encoded certificate/);
  assert.throws(() => parseCertificateAuthorityBundle(
    Buffer.from("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"), "client CA"),
  (error: unknown) => error instanceof Error && error.message === "unable to parse client CA certificates" && error.cause instanceof Error);
});

test("certificate trust rejects unauthorized and incomplete peers, and caches chain decisions", () => {
  const certificates = rootCertificates.slice(0, 12).map((pem) => new X509Certificate(pem));
  const leaf = certificates[0];
  const unrelatedIssuer = certificates.find((candidate) => leaf !== undefined && !leaf.checkIssued(candidate));
  const authority = certificates.find((candidate) => candidate !== leaf && candidate !== unrelatedIssuer);
  assert.ok(leaf && unrelatedIssuer && authority);
  const bundle = parseCertificateAuthorityBundle(Buffer.from(authority.toString()), "client CA");

  const makeSocket = (authorized: boolean, certificate: unknown): TLSSocket => ({
    authorized,
    getPeerCertificate: () => certificate,
  } as unknown as TLSSocket);
  const unauthorized = makeSocket(true, {});
  Object.defineProperty(unauthorized, "authorized", { value: false });
  assert.equal(certificateChainTrustedBy(unauthorized, bundle), false);

  const missingCertificate = makeSocket(true, { raw: undefined });
  assert.equal(certificateChainTrustedBy(missingCertificate, bundle), false);
  assert.equal(certificateChainTrustedBy(missingCertificate, bundle), false);

  const trustedLoop = makeSocket(true, {
    raw: authority.raw,
    issuerCertificate: { raw: authority.raw },
  });
  assert.equal(certificateChainTrustedBy(trustedLoop, bundle), true);
  assert.equal(certificateChainTrustedBy(trustedLoop, bundle), true);

  const unrelatedChain = makeSocket(true, {
    raw: leaf.raw,
    issuerCertificate: { raw: unrelatedIssuer.raw },
  });
  assert.equal(certificateChainTrustedBy(unrelatedChain, bundle), false);
  assert.equal(certificateChainTrustedBy(unrelatedChain, bundle), false);

  const untrustedPeerWithoutIssuer = makeSocket(true, { raw: leaf.raw });
  assert.equal(certificateChainTrustedBy(untrustedPeerWithoutIssuer, bundle), false);
});

test("certificate trust verifies a peer through its issuing CA", () => {
  const directory = mkdtempSync(join(tmpdir(), "x509-trust-chain-"));
  const caKey = join(directory, "ca.key");
  const caFile = join(directory, "ca.pem");
  const peerKey = join(directory, "peer.key");
  const peerRequest = join(directory, "peer.csr");
  const peerFile = join(directory, "peer.pem");
  try {
    execFileSync("openssl", [
      "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", caKey, "-out", caFile, "-days", "1", "-subj", "/CN=coverage-ca",
      "-addext", "basicConstraints=critical,CA:TRUE",
    ], { stdio: "ignore" });
    execFileSync("openssl", [
      "req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", peerKey, "-out", peerRequest, "-subj", "/CN=coverage-peer",
    ], { stdio: "ignore" });
    execFileSync("openssl", [
      "x509", "-req", "-in", peerRequest, "-CA", caFile, "-CAkey", caKey, "-CAcreateserial",
      "-out", peerFile, "-days", "1",
    ], { stdio: "ignore" });

    const ca = new X509Certificate(readFileSync(caFile));
    const peer = new X509Certificate(readFileSync(peerFile));
    const bundle = parseCertificateAuthorityBundle(readFileSync(caFile), "client CA");
    const socket = {
      authorized: true,
      getPeerCertificate: () => ({ raw: peer.raw, issuerCertificate: { raw: ca.raw, issuerCertificate: { raw: ca.raw } } }),
    } as unknown as TLSSocket;
    assert.equal(certificateChainTrustedBy(socket, bundle), true);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("certificate trust contains issuer verification errors", () => {
  const [leafPem, authorityPem] = rootCertificates;
  assert.ok(leafPem && authorityPem);
  const leaf = new X509Certificate(leafPem), authority = new X509Certificate(authorityPem);
  assert.equal(authority.ca, true);
  const bundle = parseCertificateAuthorityBundle(Buffer.from(authority.toString()), "client CA");
  const socket = {
    authorized: true,
    getPeerCertificate: () => ({ raw: leaf.raw, issuerCertificate: { raw: authority.raw } }),
  } as unknown as TLSSocket;
  const descriptor = Object.getOwnPropertyDescriptor(X509Certificate.prototype, "checkIssued");
  assert.ok(descriptor);
  Object.defineProperty(X509Certificate.prototype, "checkIssued", {
    ...descriptor,
    value: () => { throw new Error("issuer check failed"); },
  });
  try {
    assert.equal(certificateChainTrustedBy(socket, bundle), false);
  } finally {
    Object.defineProperty(X509Certificate.prototype, "checkIssued", descriptor);
  }
});
