import { constants, createPublicKey, verify, X509Certificate } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { parsePodCertificateCSR, podCertificateKeyTypes } from "../util/pkcs10.js";
import { invalid } from "./errors.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

function dnsName(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && value.length <= 253 &&
    value.split(".").every((part) => part.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part));
}

export function validPodCertificateSigner(value: unknown): value is string {
  if (typeof value !== "string") return false;
  const [domain, name, ...extra] = value.split("/");
  return extra.length === 0 && domain !== undefined && domain.includes(".") && dnsName(domain) && dnsName(name);
}

function expirationLimit(signer: unknown): number {
  return typeof signer === "string" && signer.startsWith("kubernetes.io/") ? 86_400 : 7_862_400;
}

function annotationsValid(value: unknown): boolean {
  if (value === undefined) return true;
  if (!isRecord(value)) return false;
  let size = 0;
  for (const [key, entry] of Object.entries(value)) {
    const [domain, name, ...extra] = key.toLowerCase().split("/");
    if (extra.length !== 0 || !dnsName(domain) || name === undefined ||
        !/^[a-z0-9](?:[-a-z0-9_.]*[a-z0-9])?$/.test(name) || name.length > 63 || typeof entry !== "string") return false;
    size += Buffer.byteLength(key) + Buffer.byteLength(entry);
  }
  return size <= 256 * 1024;
}

function expirationValid(value: unknown, signer: unknown): boolean {
  return typeof value === "number" && Number.isInteger(value) && value >= 3600 && value <= expirationLimit(signer);
}

function base64(value: unknown): Buffer {
  if (typeof value !== "string" || value.length > 14_000 || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)) {
    throw new Error("invalid base64");
  }
  return Buffer.from(value, "base64");
}

function cause(field: string, message: string): StatusCause {
  return { reason: "FieldValueInvalid", field, message };
}

export function validatePodCertificateRequest(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : {};
  const causes: StatusCause[] = [];
  if (!validPodCertificateSigner(spec.signerName)) causes.push(cause("spec.signerName", "must be a qualified signer name"));
  for (const field of ["podName", "serviceAccountName", "nodeName"] as const) {
    if (!dnsName(spec[field])) causes.push(cause("spec." + field, "must be a DNS subdomain"));
  }
  for (const field of ["podUID", "serviceAccountUID", "nodeUID"] as const) {
    if (typeof spec[field] !== "string" || spec[field].length === 0 || Buffer.byteLength(spec[field]) > 128) {
      causes.push(cause("spec." + field, "must be a nonempty UID of at most 128 bytes"));
    }
  }
  if (!expirationValid(spec.maxExpirationSeconds, spec.signerName)) causes.push(cause("spec.maxExpirationSeconds", "must be within the allowed signer lifetime"));
  if (!annotationsValid(spec.unverifiedUserAnnotations)) causes.push(cause("spec.unverifiedUserAnnotations", "must contain domain-prefixed annotation keys within the annotation size limit"));
  const stub = typeof spec.stubPKCS10Request === "string" && spec.stubPKCS10Request !== "";
  const legacy = typeof spec.pkixPublicKey === "string" && spec.pkixPublicKey !== "" && typeof spec.proofOfPossession === "string" && spec.proofOfPossession !== "";
  if (stub === legacy || (stub && (spec.pkixPublicKey || spec.proofOfPossession))) causes.push(cause("spec", "specify a PKCS#10 request or a public key and proof of possession"));
  else {
    try {
      if (stub) parsePodCertificateCSR(base64(spec.stubPKCS10Request));
      else {
        const bytes = base64(spec.pkixPublicKey), proof = base64(spec.proofOfPossession);
        const key = createPublicKey({ key: bytes, format: "der", type: "spki" });
        const details = key.asymmetricKeyDetails;
        const supported = key.asymmetricKeyType === "ed25519" ||
          (key.asymmetricKeyType === "ec" && ["prime256v1", "secp384r1", "secp521r1"].includes(details?.namedCurve ?? "")) ||
          (key.asymmetricKeyType === "rsa" && [3072, 4096].includes(details?.modulusLength ?? 0));
        if (!supported || typeof spec.podUID !== "string" || !verify(key.asymmetricKeyType === "ed25519" ? null : "sha256",
          Buffer.from(spec.podUID), key.asymmetricKeyType === "rsa" ? { key, padding: constants.RSA_PKCS1_PSS_PADDING } : key, proof)) {
          throw new Error("invalid proof");
        }
      }
    } catch { causes.push(cause(stub ? "spec.stubPKCS10Request" : "spec.proofOfPossession", "must contain a valid signed request")); }
  }
  if (causes.length > 0) throw invalid("PodCertificateRequest", object.metadata.name, causes);
}

export function certificateChainBlocks(chain: string): X509Certificate[] {
  if (Buffer.byteLength(chain) > 100 * 1024) throw new Error("certificate chain exceeds the size limit");
  const blocks: X509Certificate[] = [];
  for (const match of chain.matchAll(/-----BEGIN ([A-Z0-9 ]+)-----\r?\n([\s\S]*?)-----END \1-----/g)) {
    if (match[1] !== "CERTIFICATE") throw new Error("expected CERTIFICATE blocks");
    const encoded = (match[2] ?? "").split(/\r?\n/).filter((line) => !line.includes(":")).join("").trim();
    blocks.push(new X509Certificate(Buffer.from(encoded, "base64")));
  }
  if (blocks.length === 0) throw new Error("certificate chain is empty");
  return blocks;
}

export function validatePodCertificateStatus(next: KubernetesObject, previous: KubernetesObject, now = Date.now()): void {
  const status = isRecord(next.status) ? next.status : {};
  const old = isRecord(previous.status) ? previous.status : {};
  const fail = (message: string): never => { throw invalid("PodCertificateRequest", next.metadata.name, [cause("status", message)]); };
  if (isDeepStrictEqual(status, old)) return;
  const oldConditions = Array.isArray(old.conditions) ? old.conditions : [];
  if (oldConditions.some((entry) => isRecord(entry) && ["Issued", "Denied", "Failed"].includes(String(entry.type)))) fail("status is immutable after completion");
  const conditions = Array.isArray(status.conditions) ? status.conditions : [];
  if (conditions.length !== 1 || !isRecord(conditions[0]) || conditions[0].status !== "True" ||
      !["Issued", "Denied", "Failed"].includes(String(conditions[0].type))) fail("must have one terminal condition with status True");
  const type = (conditions[0] as Record<string, unknown>).type;
  if (type !== "Issued") {
    if (Object.keys(status).some((key) => key !== "conditions" && status[key] !== undefined && status[key] !== "")) fail("only conditions may be set");
    return;
  }
  try {
    const chain = typeof status.certificateChain === "string" ? status.certificateChain : "";
    const leaf = certificateChainBlocks(chain)[0]!;
    const spec = isRecord(previous.spec) ? previous.spec : {};
    const key = spec.stubPKCS10Request ? parsePodCertificateCSR(base64(spec.stubPKCS10Request)).publicKey :
      createPublicKey({ key: base64(spec.pkixPublicKey), format: "der", type: "spki" });
    if (!leaf.publicKey.export({ format: "der", type: "spki" }).equals(key.export({ format: "der", type: "spki" }))) fail("certificate must match the requested public key");
    const before = Date.parse(leaf.validFrom), after = Date.parse(leaf.validTo), refresh = Date.parse(String(status.beginRefreshAt));
    if (Date.parse(String(status.notBefore)) !== before || Date.parse(String(status.notAfter)) !== after ||
        Math.abs(before - now) > 300_000 || after - before < 3_600_000 ||
        after - before > Number(spec.maxExpirationSeconds ?? 86_400) * 1000 ||
        !Number.isFinite(refresh) || refresh < before + 600_000 || refresh > after - 600_000) fail("certificate times must match the request and refresh window");
  } catch (error) {
    if (error instanceof Error && error.name === "ApiError") throw error;
    fail("must contain a valid certificate chain for the requested key");
  }
}

export function validatePodCertificateProjections(spec: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  const volumes = Array.isArray(spec.volumes) ? spec.volumes : [];
  for (const [i, volume] of volumes.entries()) {
    if (!isRecord(volume) || !isRecord(volume.projected) || !Array.isArray(volume.projected.sources)) continue;
    for (const [j, source] of volume.projected.sources.entries()) {
      if (!isRecord(source) || !isRecord(source.podCertificate)) continue;
      const p = source.podCertificate, base = `${field}.volumes[${i}].projected.sources[${j}].podCertificate`;
      if (!validPodCertificateSigner(p.signerName)) causes.push(cause(base + ".signerName", "must be a qualified signer name"));
      if (!podCertificateKeyTypes.some((type) => type === p.keyType)) causes.push(cause(base + ".keyType", "must be a supported key type"));
      if (p.maxExpirationSeconds !== undefined) {
        if (typeof p.maxExpirationSeconds !== "number" || !Number.isInteger(p.maxExpirationSeconds)) {
          causes.push(cause(base + ".maxExpirationSeconds", "must be an integer"));
        } else {
          if (p.maxExpirationSeconds < 3600) causes.push(cause(base + ".maxExpirationSeconds", "if provided, maxExpirationSeconds must be >= 3600"));
          const limit = expirationLimit(p.signerName);
          if (p.maxExpirationSeconds > limit) causes.push(cause(base + ".maxExpirationSeconds", "if provided, maxExpirationSeconds must be <= " + limit));
        }
      }
      if (!annotationsValid(p.userAnnotations)) causes.push(cause(base + ".userAnnotations", "must contain domain-prefixed annotation keys"));
      const names = ["credentialBundlePath", "keyPath", "certificateChainPath"].filter((key) => typeof p[key] === "string" && p[key] !== "");
      if (names.length === 0) causes.push(cause(base, "at least one credential path is required"));
      for (const name of names) {
        const path = p[name] as string;
        if (path.startsWith("/") || path.startsWith("..") || path.split("/").some((part) => part === "..")) {
          causes.push(cause(base + "." + name, "must be a relative path"));
        }
      }
    }
  }
}
