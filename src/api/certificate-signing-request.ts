import { X509Certificate } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { UserInfo } from "../auth/authentication.js";
import { certificateRequestOrganizations, verifyCertificateSigningRequest } from "../util/pkcs10.js";
import { ApiError, invalid } from "./errors.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

const usages = new Set([
  "signing", "digital signature", "content commitment", "key encipherment", "key agreement",
  "data encipherment", "cert sign", "crl sign", "encipher only", "decipher only", "any",
  "server auth", "client auth", "code signing", "email protection", "s/mime",
  "ipsec end system", "ipsec tunnel", "ipsec user", "timestamping", "ocsp signing",
  "microsoft sgc", "netscape sgc",
]);

function bytes(value: unknown): Buffer {
  if (typeof value !== "string" || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)) {
    throw new Error("must be base64 encoded");
  }
  return Buffer.from(value, "base64");
}

function pemBlocks(input: Buffer, expected: string): Buffer[] {
  const result: Buffer[] = [];
  const pattern = /-----BEGIN ([A-Z0-9 ]+)-----\r?\n([\s\S]*?)-----END \1-----/g;
  for (const match of input.toString("utf8").matchAll(pattern)) {
    if (match[1] !== expected) throw new Error("expected " + expected + " PEM block");
    const lines = match[2]!.split(/\r?\n/);
    if (expected === "CERTIFICATE" && lines.some((line) => line.includes(":"))) throw new Error("PEM headers are forbidden");
    const data = lines.filter((line) => !line.includes(":"));
    result.push(bytes(data.join("").replace(/\s/g, "")));
  }
  if (result.length === 0) throw new Error("expected " + expected + " PEM block");
  return result;
}

function validSignerName(value: string): boolean {
  const [domain, path, ...extra] = value.split("/");
  const label = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/;
  return extra.length === 0 && domain !== undefined && domain.length <= 253 && domain.includes(".") &&
    domain.split(".").every((part) => part.length <= 63 && label.test(part)) &&
    path !== undefined && path.length <= 317 && path.split(".").every((part) => part.length <= 253 && label.test(part));
}

function conditions(object: KubernetesObject): Record<string, unknown>[] {
  return Array.isArray(object.status?.conditions) ? object.status.conditions.filter(isRecord) : [];
}

export function certificateSigningRequestDER(request: unknown): Buffer {
  const der = pemBlocks(bytes(request), "CERTIFICATE REQUEST")[0]!;
  verifyCertificateSigningRequest(der);
  return der;
}

export function prepareCertificateSigningRequestCreate(object: KubernetesObject, user: UserInfo): void {
  const spec = object.spec ??= {};
  spec.username = user.username;
  if (user.uid) spec.uid = user.uid;
  else delete spec.uid;
  spec.groups = [...user.groups];
  if (user.extra !== undefined && Object.keys(user.extra).length > 0) spec.extra = structuredClone(user.extra);
  else delete spec.extra;
  object.status = { conditions: [] };
}

export function prepareCertificateSigningRequestUpdate(
  object: KubernetesObject, previous: KubernetesObject, subresource: string | undefined,
): void {
  object.spec = structuredClone(previous.spec ?? {});
  if (subresource !== "status" && subresource !== "approval") {
    object.status = structuredClone(previous.status ?? {});
    return;
  }
  const status = object.status ??= {};
  if (subresource === "approval") {
    const nextConditions = status.conditions;
    object.status = structuredClone(previous.status ?? {});
    if (nextConditions === undefined) delete object.status.conditions;
    else object.status.conditions = nextConditions;
  } else {
    const next = conditions(object);
    const old = conditions(previous);
    for (const type of ["Approved", "Denied"]) {
      const oldEntries = old.filter((entry) => entry.type === type);
      const newIndices = next.flatMap((entry, index) => entry.type === type ? [index] : []);
      if (oldEntries.length === newIndices.length) {
        newIndices.forEach((index, offset) => { next[index] = structuredClone(oldEntries[offset]!); });
      }
    }
    if (Array.isArray(status.conditions)) status.conditions = next;
  }
  const now = new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
  const old = conditions(previous);
  for (const entry of conditions(object)) {
    if (!entry.lastUpdateTime || entry.lastUpdateTime === "0001-01-01T00:00:00Z") entry.lastUpdateTime = now;
    if (!entry.lastTransitionTime || entry.lastTransitionTime === "0001-01-01T00:00:00Z") {
      const existing = old.find((item) => item.type === entry.type && item.status === entry.status && item.lastTransitionTime);
      entry.lastTransitionTime = existing?.lastTransitionTime ?? now;
    }
  }
}

/** The CertificateSubjectRestriction admission plugin: nobody gets a cluster-admin certificate through a request. */
export function restrictCertificateSubject(object: KubernetesObject): void {
  if (object.spec?.signerName !== "kubernetes.io/kube-apiserver-client") return;
  if (certificateRequestOrganizations(certificateSigningRequestDER(object.spec.request)).includes("system:masters")) {
    throw new ApiError("Forbidden", "certificatesigningrequests.certificates.k8s.io " + JSON.stringify(object.metadata.name) +
      " is forbidden: use of kubernetes.io/kube-apiserver-client signer with system:masters group is not allowed");
  }
}

export function validateCertificateSigningRequest(
  object: KubernetesObject, previous?: KubernetesObject, subresource?: string,
): void {
  const spec = object.spec ?? {};
  const causes: StatusCause[] = [];
  const add = (field: string, message: string, reason = "FieldValueInvalid"): void => { causes.push({ field, message, reason }); };
  try {
    certificateSigningRequestDER(spec.request);
  } catch { add("spec.request", "must contain a valid signed PEM certificate request"); }
  const requestedUsages = Array.isArray(spec.usages) ? spec.usages : [];
  if (requestedUsages.length === 0) add("spec.usages", "must specify at least one usage", "FieldValueRequired");
  const seenUsages = new Set<unknown>();
  requestedUsages.forEach((usage: unknown, index: number) => {
    if (!usages.has(String(usage))) add("spec.usages[" + index + "]", "unsupported key usage", "FieldValueNotSupported");
    if (seenUsages.has(usage)) add("spec.usages[" + index + "]", "duplicate key usage", "FieldValueDuplicate");
    seenUsages.add(usage);
  });
  const signer = typeof spec.signerName === "string" ? spec.signerName : "";
  if (!validSignerName(signer) || signer === "kubernetes.io/legacy-unknown") {
    add("spec.signerName", "must be a qualified signer name");
  }
  if (spec.expirationSeconds !== undefined &&
      (typeof spec.expirationSeconds !== "number" || !Number.isInteger(spec.expirationSeconds) || spec.expirationSeconds < 600)) {
    add("spec.expirationSeconds", "must be at least 600 seconds");
  }
  const next = conditions(object), old = previous === undefined ? [] : conditions(previous);
  const seenTypes = new Set<unknown>();
  next.forEach((entry, index) => {
    const field = "status.conditions[" + index + "]";
    if (typeof entry.type !== "string" || entry.type === "") add(field + ".type", "must be specified", "FieldValueRequired");
    const allowed = ["Approved", "Denied", "Failed"].includes(String(entry.type)) ? ["True"] : ["True", "False", "Unknown"];
    if (!allowed.includes(String(entry.status))) add(field + ".status", "must be one of " + allowed.join(", "));
    if (seenTypes.has(entry.type)) add(field + ".type", "duplicate condition type", "FieldValueDuplicate");
    seenTypes.add(entry.type);
  });
  if (seenTypes.has("Approved") && seenTypes.has("Denied")) add("status.conditions", "Approved and Denied are mutually exclusive");
  if (previous !== undefined) {
    for (const type of ["Approved", "Denied", "Failed"]) {
      const before = old.filter((entry) => entry.type === type);
      const after = next.filter((entry) => entry.type === type);
      if (after.length < before.length) add("status.conditions", "may not remove " + type, "FieldValueForbidden");
      else if (type !== "Failed" && subresource !== "approval" && !isDeepStrictEqual(before, after)) {
        add("status.conditions", "may only set " + type + " through approval", "FieldValueForbidden");
      }
    }
    if (!isDeepStrictEqual(object.status?.certificate, previous.status?.certificate) &&
        (subresource !== "status" || !!previous.status?.certificate)) {
      add("status.certificate", "may only be set once through status", "FieldValueForbidden");
    }
  }
  const certificate = object.status?.certificate;
  if (certificate !== undefined && certificate !== "") {
    try {
      for (const block of pemBlocks(bytes(certificate), "CERTIFICATE")) {
        let offset = 0;
        while (offset < block.length) {
          const parsed = new X509Certificate(block.subarray(offset));
          offset += parsed.raw.length;
        }
        if (offset === 0) throw new Error("empty certificate");
      }
    } catch { add("status.certificate", "must contain PEM encoded X.509 certificates"); }
  }
  if (causes.length > 0) throw invalid("CertificateSigningRequest", object.metadata.name, causes);
}
