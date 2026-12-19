import { createHash, X509Certificate } from "node:crypto";
import { readFileSync } from "node:fs";
import type { DetailedPeerCertificate, TLSSocket } from "node:tls";

export interface CertificateAuthorityBundle {
  readonly pem: Buffer;
  readonly certificates: X509Certificate[];
  readonly fingerprint: string;
}

const peerTrustCache = new WeakMap<TLSSocket, Map<string, boolean>>();

export function readCertificateAuthorityBundle(filePath: string, label: string): CertificateAuthorityBundle {
  return parseCertificateAuthorityBundle(readFileSync(filePath), label);
}

export function parseCertificateAuthorityBundle(pem: Buffer, label: string): CertificateAuthorityBundle {
  const pemText = pem.toString("utf8");
  const certificateBlocks = [...pemText.matchAll(/-----BEGIN CERTIFICATE-----[\s\S]*?-----END CERTIFICATE-----/g)];
  if (certificateBlocks.length === 0) {
    throw new Error(label + " file must contain at least one PEM encoded certificate");
  }

  let certificates: X509Certificate[];
  try {
    certificates = certificateBlocks.map(([certificate]) => new X509Certificate(certificate));
  } catch (error) {
    throw new Error("unable to parse " + label + " certificates", { cause: error });
  }

  return {
    pem,
    certificates,
    fingerprint: createHash("sha256").update(pem).digest("hex"),
  };
}

export function certificateBundlesOverlap(
  left: CertificateAuthorityBundle,
  right: CertificateAuthorityBundle,
): boolean {
  const leftFingerprints = new Set(left.certificates.map((certificate) => certificate.raw.toString("base64")));
  return right.certificates.some((certificate) => leftFingerprints.has(certificate.raw.toString("base64")));
}

export function certificateChainTrustedBy(socket: TLSSocket, authorities: CertificateAuthorityBundle): boolean {
  if (!socket.authorized) return false;

  const cached = peerTrustCache.get(socket);
  const previous = cached?.get(authorities.fingerprint);
  if (previous !== undefined) return previous;

  const chain = peerCertificateChain(socket);
  const trustedCertificates = new Set(authorities.certificates.map((certificate) => certificate.raw.toString("base64")));
  let trusted = false;

  for (let index = 0; index < chain.length; index += 1) {
    const certificate = chain[index];
    if (certificate === undefined) continue;
    if (trustedCertificates.has(certificate.raw.toString("base64"))) {
      trusted = true;
      break;
    }

    const issuer = chain[index + 1];
    if (issuer !== undefined) {
      if (!certificateIssuedBy(certificate, issuer)) break;
      continue;
    }

    trusted = authorities.certificates.some((authority) => certificateIssuedBy(certificate, authority));
  }

  const resultCache = cached ?? new Map<string, boolean>();
  resultCache.set(authorities.fingerprint, trusted);
  if (cached === undefined) peerTrustCache.set(socket, resultCache);
  return trusted;
}

function peerCertificateChain(socket: TLSSocket): X509Certificate[] {
  const first = socket.getPeerCertificate(true);
  if (!Buffer.isBuffer(first.raw) || first.raw.length === 0) return [];

  const chain: X509Certificate[] = [];
  const visited = new Set<string>();
  let current: DetailedPeerCertificate | undefined = first;

  while (current !== undefined && Buffer.isBuffer(current.raw) && current.raw.length > 0) {
    const fingerprint = createHash("sha256").update(current.raw).digest("hex");
    if (visited.has(fingerprint)) break;
    visited.add(fingerprint);
    chain.push(new X509Certificate(current.raw));

    const issuer = current.issuerCertificate as DetailedPeerCertificate | undefined;
    if (issuer === undefined || !Buffer.isBuffer(issuer.raw) || issuer.raw.length === 0) break;
    current = issuer;
  }

  return chain;
}

function certificateIssuedBy(certificate: X509Certificate, issuer: X509Certificate): boolean {
  try {
    return issuer.ca && certificate.checkIssued(issuer) && certificate.verify(issuer.publicKey);
  } catch {
    return false;
  }
}
