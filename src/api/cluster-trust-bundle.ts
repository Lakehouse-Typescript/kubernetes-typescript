import { X509Certificate } from "node:crypto";
import { invalid } from "./errors.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

const maxBundleBytes = 1024 * 1024;

function certificateBlocks(bundle: string, validate: boolean): Buffer[] {
  const blocks: Buffer[] = [];
  const pattern = /-----BEGIN ([A-Z0-9 ]+)-----\r?\n([\s\S]*?)-----END \1-----/g;
  for (const match of bundle.matchAll(pattern)) {
    if (match[1] !== "CERTIFICATE") throw new Error("only CERTIFICATE blocks are allowed");
    const lines = (match[2] ?? "").trim().split(/\r?\n/);
    if (validate && lines.some((line) => line.includes(":"))) throw new Error("PEM block headers are forbidden");
    const encoded = lines.filter((line) => /^[A-Za-z0-9+/=]+$/.test(line.trim())).join("");
    const raw = Buffer.from(encoded, "base64");
    if (raw.toString("base64").replace(/=+$/, "") !== encoded.replace(/=+$/, "")) throw new Error("invalid PEM data");
    let certificate: X509Certificate;
    try { certificate = new X509Certificate(raw); }
    catch { throw new Error("certificate does not parse as X.509"); }
    if (validate && !certificate.ca) throw new Error("certificate must be a CA");
    blocks.push(certificate.raw);
  }
  return blocks;
}

export function normalizeTrustBundles(bundles: string[]): string {
  const certificates = new Set<string>();
  for (const bundle of bundles) {
    for (const certificate of certificateBlocks(bundle, false)) certificates.add(certificate.toString("base64"));
  }
  return [...certificates].sort().map((certificate) =>
    "-----BEGIN CERTIFICATE-----\n" + (certificate.match(/.{1,64}/g) ?? []).join("\n") + "\n-----END CERTIFICATE-----\n",
  ).join("");
}

function dnsSubdomain(value: string): boolean {
  return value.length > 0 && value.length <= 253 && value.split(".").every((label) =>
    label.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(label));
}

export function validateClusterTrustBundle(object: KubernetesObject): void {
  const spec = isRecord(object.spec) ? object.spec : {};
  const signer = typeof spec.signerName === "string" ? spec.signerName : "";
  const name = object.metadata.name ?? "";
  const causes: StatusCause[] = [];
  const parts = signer.split("/");
  if (signer !== "" && (parts.length !== 2 || !dnsSubdomain(parts[0] ?? "") || !(parts[0] ?? "").includes(".") || !dnsSubdomain(parts[1] ?? ""))) {
    causes.push({ reason: "FieldValueInvalid", field: "spec.signerName", message: "must be a qualified signer name" });
  }
  const prefix = signer === "" ? "" : signer.replaceAll("/", ":") + ":";
  if (!name.startsWith(prefix) || !dnsSubdomain(name.slice(prefix.length))) {
    causes.push({ reason: "FieldValueInvalid", field: "metadata.name", message: "must be a DNS name with the signer prefix when a signer is set" });
  }
  const bundle = spec.trustBundle;
  try {
    if (typeof bundle !== "string" || Buffer.byteLength(bundle) > maxBundleBytes) throw new Error("must be a PEM bundle of at most 1 MiB");
    const certificates = certificateBlocks(bundle, true);
    if (certificates.length === 0) throw new Error("at least one trust anchor is required");
    if (new Set(certificates.map((certificate) => certificate.toString("base64"))).size !== certificates.length) {
      throw new Error("duplicate trust anchors are forbidden");
    }
  } catch (error) {
    causes.push({ reason: "FieldValueInvalid", field: "spec.trustBundle", message: error instanceof Error ? error.message : "invalid trust bundle" });
  }
  if (causes.length > 0) throw invalid("ClusterTrustBundle", name, causes);
}
