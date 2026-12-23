import { constants, createPublicKey, generateKeyPair, type KeyObject, sign, verify } from "node:crypto";

export const podCertificateKeyTypes = ["RSA3072", "RSA4096", "ECDSAP256", "ECDSAP384", "ECDSAP521", "ED25519"] as const;
export type PodCertificateKeyType = typeof podCertificateKeyTypes[number];

function der(tag: number, content: Buffer): Buffer {
  const length = content.length;
  if (length < 128) return Buffer.concat([Buffer.from([tag, length]), content]);
  let hex = length.toString(16);
  if (hex.length % 2 !== 0) hex = "0" + hex;
  const bytes = Buffer.from(hex, "hex");
  return Buffer.concat([Buffer.from([tag, 0x80 | bytes.length]), bytes, content]);
}

function sequence(...values: Buffer[]): Buffer { return der(0x30, Buffer.concat(values)); }

interface DERValue { tag: number; content: Buffer; encoded: Buffer; end: number }

function readDER(input: Buffer, start: number): DERValue {
  const tag = input[start], first = input[start + 1];
  if (tag === undefined || first === undefined || (tag & 0x1f) === 0x1f) throw new Error("invalid DER");
  let cursor = start + 2, length = first;
  if (first >= 128) {
    const count = first & 0x7f;
    if (count === 0 || count > 4 || cursor + count > input.length || input[cursor] === 0) throw new Error("invalid DER length");
    length = 0;
    for (let i = 0; i < count; i++) length = length * 256 + input[cursor++]!;
    if (length < 128) throw new Error("invalid DER length");
  }
  const end = cursor + length;
  if (end > input.length) throw new Error("truncated DER");
  return { tag, content: input.subarray(cursor, end), encoded: input.subarray(start, end), end };
}

function children(value: DERValue): DERValue[] {
  const result: DERValue[] = [];
  for (let cursor = 0; cursor < value.content.length;) {
    const child = readDER(value.content, cursor);
    result.push(child);
    cursor = child.end;
  }
  return result;
}

function keyType(key: KeyObject): PodCertificateKeyType {
  const details = key.asymmetricKeyDetails;
  if (key.asymmetricKeyType === "ed25519") return "ED25519";
  if (key.asymmetricKeyType === "rsa" && (details?.modulusLength === 3072 || details?.modulusLength === 4096)) {
    return details.modulusLength === 3072 ? "RSA3072" : "RSA4096";
  }
  if (key.asymmetricKeyType === "ec") {
    if (details?.namedCurve === "prime256v1") return "ECDSAP256";
    if (details?.namedCurve === "secp384r1") return "ECDSAP384";
    if (details?.namedCurve === "secp521r1") return "ECDSAP521";
  }
  throw new Error("unsupported public key");
}

const algorithms: Record<string, { digest: string | null; oid: string; nullParams?: boolean }> = {
  RSA3072: { digest: "sha256", oid: "2a864886f70d01010b", nullParams: true },
  RSA4096: { digest: "sha256", oid: "2a864886f70d01010b", nullParams: true },
  ECDSAP256: { digest: "sha256", oid: "2a8648ce3d040302" },
  ECDSAP384: { digest: "sha384", oid: "2a8648ce3d040303" },
  ECDSAP521: { digest: "sha512", oid: "2a8648ce3d040304" },
  ED25519: { digest: null, oid: "2b6570" },
};
const digests: Record<string, string | null> = {
  "2a864886f70d01010b": "sha256", "2a864886f70d01010c": "sha384", "2a864886f70d01010d": "sha512",
  "2a8648ce3d040302": "sha256", "2a8648ce3d040303": "sha384", "2a8648ce3d040304": "sha512", "2b6570": null,
};

const csrDigests: Record<string, { digest: string | null; key: string }> = {
  "2a864886f70d010105": { digest: "sha1", key: "rsa" },
  "2a864886f70d01010b": { digest: "sha256", key: "rsa" },
  "2a864886f70d01010c": { digest: "sha384", key: "rsa" },
  "2a864886f70d01010d": { digest: "sha512", key: "rsa" },
  "2a8648ce3d0401": { digest: "sha1", key: "ec" },
  "2a8648ce3d040302": { digest: "sha256", key: "ec" },
  "2a8648ce3d040303": { digest: "sha384", key: "ec" },
  "2a8648ce3d040304": { digest: "sha512", key: "ec" },
  "2b6570": { digest: null, key: "ed25519" },
};

const pssHashes: Record<string, { digest: string; length: number }> = {
  "608648016503040201": { digest: "sha256", length: 32 },
  "608648016503040202": { digest: "sha384", length: 48 },
  "608648016503040203": { digest: "sha512", length: 64 },
};

function pssParameters(parameters: DERValue | undefined): { digest: string; length: number } {
  if (parameters?.tag !== 0x30) throw new Error("invalid RSA-PSS parameters");
  const fields = children(parameters);
  const explicit = (tag: number): DERValue | undefined => {
    const field = fields.find((entry) => entry.tag === tag);
    return field === undefined ? undefined : children(field)[0];
  };
  const hash = explicit(0xa0), mask = explicit(0xa1), salt = explicit(0xa2), trailer = explicit(0xa3);
  const hashOID = hash?.tag === 0x30 ? children(hash)[0]?.content.toString("hex") : undefined;
  const result = hashOID === undefined ? undefined : pssHashes[hashOID];
  const maskParts = mask?.tag === 0x30 ? children(mask) : [];
  const maskHash = maskParts[1]?.tag === 0x30 ? children(maskParts[1])[0]?.content.toString("hex") : undefined;
  if (result === undefined || maskParts[0]?.content.toString("hex") !== "2a864886f70d010108" ||
      maskHash !== hashOID || salt?.tag !== 0x02 || !salt.content.equals(Buffer.from([result.length])) ||
      (trailer !== undefined && (trailer.tag !== 0x02 || !trailer.content.equals(Buffer.from([1]))))) {
    throw new Error("unsupported RSA-PSS parameters");
  }
  return result;
}

/** Decodes the ASN.1 string types that certificate names use. */
function nameString(value: DERValue): string {
  if (value.tag === 0x0c) return value.content.toString("utf8");
  if (value.tag !== 0x1e && value.tag !== 0x1c) return value.content.toString("latin1");
  // BMPString holds two bytes per character and UniversalString holds four, both big-endian.
  const width = value.tag === 0x1e ? 2 : 4;
  let result = "";
  for (let offset = 0; offset + width <= value.content.length; offset += width) {
    const codePoint = value.content.readUIntBE(offset, width);
    result += codePoint <= 0x10ffff ? String.fromCodePoint(codePoint) : "\ufffd";
  }
  return result;
}

/** Returns the subject organizations, which Kubernetes treats as the group names of a client certificate. */
export function certificateRequestOrganizations(input: Buffer): string[] {
  const info = children(readDER(input, 0))[0];
  const subject = info === undefined ? undefined : children(info)[1];
  if (subject === undefined) throw new Error("invalid PKCS#10 request");
  return children(subject).flatMap(children).flatMap((attribute) => {
    const [type, value] = children(attribute);
    return type?.content.toString("hex") === "55040a" && value !== undefined ? [nameString(value)] : [];
  });
}

export function verifyCertificateSigningRequest(input: Buffer): void {
  const root = readDER(input, 0);
  if (root.tag !== 0x30 || root.end !== input.length) throw new Error("invalid PKCS#10 request");
  const parts = children(root), info = parts[0], algorithm = parts[1], signature = parts[2];
  if (parts.length !== 3 || info?.tag !== 0x30 || algorithm?.tag !== 0x30 || signature?.tag !== 0x03 || signature.content[0] !== 0) {
    throw new Error("invalid PKCS#10 request");
  }
  const fields = children(info), version = fields[0], publicKeyInfo = fields[2];
  if (fields.length < 3 || fields.length > 4 || version?.tag !== 0x02 || !version.content.equals(Buffer.from([0])) ||
      fields[1]?.tag !== 0x30 || publicKeyInfo?.tag !== 0x30 || (fields[3] !== undefined && fields[3].tag !== 0xa0)) {
    throw new Error("invalid PKCS#10 request");
  }
  const algorithmParts = children(algorithm);
  const identifier = algorithmParts[0];
  if (identifier?.tag === 0x06 && identifier.content.toString("hex") === "2a864886f70d01010a") {
    const parameters = pssParameters(algorithmParts[1]);
    const publicKey = createPublicKey({ key: publicKeyInfo.encoded, format: "der", type: "spki" });
    if (publicKey.asymmetricKeyType !== "rsa" ||
        !verify(parameters.digest, info.encoded, { key: publicKey, padding: constants.RSA_PKCS1_PSS_PADDING, saltLength: parameters.length }, signature.content.subarray(1))) {
      throw new Error("invalid PKCS#10 signature");
    }
    return;
  }
  const algorithmInfo = identifier?.tag === 0x06 ? csrDigests[identifier.content.toString("hex")] : undefined;
  if (algorithmInfo === undefined) throw new Error("unsupported PKCS#10 signature");
  const publicKey = createPublicKey({ key: publicKeyInfo.encoded, format: "der", type: "spki" });
  if (publicKey.asymmetricKeyType !== algorithmInfo.key ||
      !verify(algorithmInfo.digest, info.encoded, { key: publicKey, padding: constants.RSA_PKCS1_PADDING }, signature.content.subarray(1))) {
    throw new Error("invalid PKCS#10 signature");
  }
}

export function parsePodCertificateCSR(input: Buffer): { publicKey: KeyObject; keyType: PodCertificateKeyType } {
  if (input.length === 0 || input.length > 10_240) throw new Error("invalid PKCS#10 request size");
  const root = readDER(input, 0);
  if (root.tag !== 0x30 || root.end !== input.length) throw new Error("invalid PKCS#10 request");
  const parts = children(root), info = parts[0], algorithm = parts[1], signature = parts[2];
  if (parts.length !== 3 || info?.tag !== 0x30 || algorithm?.tag !== 0x30 || signature?.tag !== 0x03 || signature.content[0] !== 0) {
    throw new Error("invalid PKCS#10 request");
  }
  const fields = children(info), version = fields[0], publicKeyInfo = fields[2];
  if (fields.length !== 4 || version?.tag !== 0x02 || !version.content.equals(Buffer.from([0])) ||
      fields[1]?.tag !== 0x30 || publicKeyInfo?.tag !== 0x30 || fields[3]?.tag !== 0xa0) throw new Error("invalid PKCS#10 request");
  const oid = children(algorithm)[0];
  if (oid?.tag !== 0x06 || !Object.hasOwn(digests, oid.content.toString("hex"))) throw new Error("unsupported PKCS#10 signature");
  const publicKey = createPublicKey({ key: publicKeyInfo.encoded, format: "der", type: "spki" });
  const type = keyType(publicKey);
  const signatureOID = oid.content.toString("hex");
  if ((type === "ED25519" && signatureOID !== "2b6570") ||
      (type.startsWith("RSA") && !signatureOID.startsWith("2a864886f70d0101")) ||
      (type.startsWith("ECDSA") && !signatureOID.startsWith("2a8648ce3d04")) ||
      !verify(digests[signatureOID] ?? null, info.encoded, publicKey, signature.content.subarray(1))) {
    throw new Error("invalid PKCS#10 signature");
  }
  return { publicKey, keyType: type };
}

function generateKey(type: PodCertificateKeyType): Promise<{ publicKey: KeyObject; privateKey: KeyObject }> {
  return new Promise((resolve, reject) => {
    const done = (error: Error | null, publicKey: KeyObject, privateKey: KeyObject): void => {
      if (error !== null) reject(error);
      else resolve({ publicKey, privateKey });
    };
    if (type === "RSA3072" || type === "RSA4096") generateKeyPair("rsa", { modulusLength: type === "RSA3072" ? 3072 : 4096 }, done);
    else if (type === "ED25519") generateKeyPair("ed25519", {}, done);
    else generateKeyPair("ec", { namedCurve: type === "ECDSAP256" ? "prime256v1" : type === "ECDSAP384" ? "secp384r1" : "secp521r1" }, done);
  });
}

export async function createPodCertificateCSR(type: PodCertificateKeyType): Promise<{ request: Buffer; privateKey: string }> {
  if (!podCertificateKeyTypes.includes(type)) throw new Error("unsupported Pod certificate key type");
  const { publicKey, privateKey } = await generateKey(type);
  const info = sequence(der(0x02, Buffer.from([0])), sequence(), publicKey.export({ format: "der", type: "spki" }), der(0xa0, Buffer.alloc(0)));
  const algorithm = algorithms[type]!;
  const identifier = sequence(der(0x06, Buffer.from(algorithm.oid, "hex")), ...(algorithm.nullParams === true ? [der(0x05, Buffer.alloc(0))] : []));
  const signature = sign(algorithm.digest, info, privateKey);
  return {
    request: sequence(info, identifier, der(0x03, Buffer.concat([Buffer.from([0]), signature]))),
    privateKey: privateKey.export({ format: "pem", type: "pkcs8" }).toString(),
  };
}
