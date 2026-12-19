import "reflect-metadata";
import {
  AuthorityKeyIdentifierExtension, BasicConstraintsExtension, ExtendedKeyUsage, ExtendedKeyUsageExtension,
  KeyUsageFlags, KeyUsagesExtension, Pkcs10CertificateRequest, SubjectAlternativeNameExtension,
  X509Certificate as ParsedCertificate, X509CertificateGenerator, type JsonGeneralNames,
} from "@peculiar/x509";
import { createPrivateKey, X509Certificate } from "node:crypto";
import { readFile } from "node:fs/promises";
import { certificateSigningRequestDER } from "../api/certificate-signing-request.js";
import { isRecord, type KubernetesObject } from "../api/types.js";

export const kubeletClientSigner = "kubernetes.io/kube-apiserver-client-kubelet";
export const kubeletServingSigner = "kubernetes.io/kubelet-serving";
export const apiServerClientSigner = "kubernetes.io/kube-apiserver-client";

export interface CertificateAuthorityConfig {
  certificateFile: string;
  privateKeyFile: string;
  durationSeconds: number;
}

export interface CertificateRequestInfo {
  request: Pkcs10CertificateRequest;
  commonName: string;
  organizations: string[];
  names: Array<{ type: string; value: string }>;
}

export function certificateRequestInfo(object: KubernetesObject): CertificateRequestInfo {
  const der = certificateSigningRequestDER(object.spec?.request);
  const request = new Pkcs10CertificateRequest(Uint8Array.from(der));
  if (request.getExtensions("2.5.29.17").length > 1) throw new Error("duplicate subject alternative names");
  const san = request.getExtension("2.5.29.17");
  const names = san instanceof SubjectAlternativeNameExtension ? san.names.toJSON() : [];
  const commonNames = request.subjectName.getField("2.5.4.3");
  return {
    request,
    commonName: commonNames.length === 1 ? commonNames[0]! : "",
    organizations: request.subjectName.getField("2.5.4.10"),
    names,
  };
}

function usages(object: KubernetesObject): Set<string> {
  return new Set(Array.isArray(object.spec?.usages) ? object.spec.usages.filter((entry): entry is string => typeof entry === "string") : []);
}

function exactUsages(actual: Set<string>, expected: string[]): boolean {
  return actual.size === expected.length && expected.every((usage) => actual.has(usage));
}

export function kubeletRequestValid(info: CertificateRequestInfo, object: KubernetesObject, serving: boolean): boolean {
  if (info.organizations.length !== 1 || info.organizations[0] !== "system:nodes" || !info.commonName.startsWith("system:node:")) return false;
  const names = info.names.filter((name) => ["dns", "ip", "email", "url"].includes(name.type));
  if (serving ? !names.some((name) => name.type === "dns" || name.type === "ip") ||
      names.some((name) => name.type === "email" || name.type === "url") : names.length !== 0) return false;
  const actual = usages(object);
  const purpose = serving ? "server auth" : "client auth";
  return exactUsages(actual, ["digital signature", purpose]) ||
    exactUsages(actual, ["digital signature", "key encipherment", purpose]);
}

export function signingRequestError(info: CertificateRequestInfo, object: KubernetesObject): string | undefined {
  const signer = object.spec?.signerName;
  if (signer === kubeletClientSigner || signer === kubeletServingSigner) {
    return kubeletRequestValid(info, object, signer === kubeletServingSigner) ? undefined : "invalid kubelet certificate request";
  }
  if (signer === apiServerClientSigner) {
    const actual = usages(object);
    if (!actual.has("client auth") || [...actual].some((usage) => !["digital signature", "key encipherment", "client auth"].includes(usage))) {
      return "invalid usage for client certificate";
    }
  }
  return undefined;
}

const keyUsageFlags: Record<string, number> = {
  signing: KeyUsageFlags.digitalSignature, "digital signature": KeyUsageFlags.digitalSignature,
  "content commitment": KeyUsageFlags.nonRepudiation, "key encipherment": KeyUsageFlags.keyEncipherment,
  "data encipherment": KeyUsageFlags.dataEncipherment, "key agreement": KeyUsageFlags.keyAgreement,
  "cert sign": KeyUsageFlags.keyCertSign, "crl sign": KeyUsageFlags.cRLSign,
  "encipher only": KeyUsageFlags.encipherOnly, "decipher only": KeyUsageFlags.decipherOnly,
};
const extendedUsages: Record<string, string> = {
  any: "2.5.29.37.0", "server auth": ExtendedKeyUsage.serverAuth, "client auth": ExtendedKeyUsage.clientAuth,
  "code signing": ExtendedKeyUsage.codeSigning, "email protection": ExtendedKeyUsage.emailProtection,
  "s/mime": ExtendedKeyUsage.emailProtection, "ipsec end system": "1.3.6.1.5.5.7.3.5",
  "ipsec tunnel": "1.3.6.1.5.5.7.3.6", "ipsec user": "1.3.6.1.5.5.7.3.7",
  timestamping: ExtendedKeyUsage.timeStamping, "ocsp signing": ExtendedKeyUsage.ocspSigning,
  "microsoft sgc": "1.3.6.1.4.1.311.10.3.3", "netscape sgc": "2.16.840.1.113730.4.1",
};

export async function signCertificateRequest(
  info: CertificateRequestInfo, object: KubernetesObject, config: CertificateAuthorityConfig, now = Date.now(),
): Promise<string> {
  if (!Number.isSafeInteger(config.durationSeconds) || config.durationSeconds < 600) throw new Error("invalid signing duration");
  const [certificatePEM, privateKeyPEM] = await Promise.all([readFile(config.certificateFile), readFile(config.privateKeyFile)]);
  const certificate = new X509Certificate(certificatePEM);
  const key = createPrivateKey(privateKeyPEM);
  if (!certificate.ca || !certificate.checkPrivateKey(key)) throw new Error("signing certificate and key must form a CA pair");
  const expires = certificate.validToDate.getTime();
  if (now >= expires || now < certificate.validFromDate.getTime()) throw new Error("signing CA is outside its validity period");
  const issuer = new ParsedCertificate(certificatePEM);
  let algorithm: RsaHashedImportParams | EcKeyImportParams | Algorithm;
  let signingAlgorithm: Algorithm | EcdsaParams;
  if (key.asymmetricKeyType === "rsa") {
    algorithm = { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" };
    signingAlgorithm = { name: "RSASSA-PKCS1-v1_5" };
  } else if (key.asymmetricKeyType === "ec") {
    const curve = key.asymmetricKeyDetails?.namedCurve;
    const parameters = curve === "prime256v1" ? ["P-256", "SHA-256"] as const :
      curve === "secp384r1" ? ["P-384", "SHA-384"] as const :
        curve === "secp521r1" ? ["P-521", "SHA-512"] as const : undefined;
    if (parameters === undefined) throw new Error("unsupported signing CA curve");
    algorithm = { name: "ECDSA", namedCurve: parameters[0] };
    signingAlgorithm = { name: "ECDSA", hash: parameters[1] };
  } else if (key.asymmetricKeyType === "ed25519") {
    algorithm = { name: "Ed25519" };
    signingAlgorithm = algorithm;
  } else throw new Error("unsupported signing CA key");
  const signingKey = await crypto.subtle.importKey("pkcs8",
    Uint8Array.from(key.export({ type: "pkcs8", format: "der" })), algorithm, false, ["sign"]);
  const requested = isRecord(object.spec) ? object.spec.expirationSeconds : undefined;
  const duration = Math.min(config.durationSeconds, typeof requested === "number" ? Math.max(600, requested) : config.durationSeconds);
  const backdate = 300_000;
  const notAfter = Math.min(expires, now + duration * 1000 - (duration >= 28_800 ? backdate : 0));
  const flags = [...usages(object)].reduce((value, usage) => value | (keyUsageFlags[usage] ?? 0), 0);
  const extended = [...new Set([...usages(object)].map((usage) => extendedUsages[usage]).filter((value): value is string => value !== undefined))];
  const names = info.names.filter((name) => name.type === "dns" || name.type === "ip" || name.type === "email" || name.type === "url");
  const extensions = [
    new BasicConstraintsExtension(false, undefined, true),
    ...(flags ? [new KeyUsagesExtension(flags, true)] : []),
    ...(extended.length ? [new ExtendedKeyUsageExtension(extended)] : []),
    ...(names.length ? [new SubjectAlternativeNameExtension(names as JsonGeneralNames)] : []),
    await AuthorityKeyIdentifierExtension.create(issuer),
  ];
  const result = await X509CertificateGenerator.create({
    subject: info.request.subjectName, issuer: issuer.subjectName, publicKey: info.request.publicKey,
    signingKey, signingAlgorithm, notBefore: new Date(now - backdate), notAfter: new Date(notAfter), extensions,
  });
  return Buffer.from(result.toString("pem")).toString("base64");
}
