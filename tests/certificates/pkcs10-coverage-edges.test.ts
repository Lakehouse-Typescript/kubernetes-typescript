import assert from "node:assert/strict";
import { constants, generateKeyPairSync, sign } from "node:crypto";
import { createRequire, syncBuiltinESMExports } from "node:module";
import test from "node:test";
import { createPodCertificateCSR, parsePodCertificateCSR, verifyCertificateSigningRequest } from "../../src/util/pkcs10.js";

const crypto = createRequire(import.meta.url)("node:crypto") as typeof import("node:crypto");

function tlv(tag: number, content: Buffer): Buffer {
  if (content.length < 128) return Buffer.concat([Buffer.from([tag, content.length]), content]);
  const length = content.length.toString(16).padStart(content.length.toString(16).length + content.length.toString(16).length % 2, "0");
  const bytes = Buffer.from(length, "hex");
  return Buffer.concat([Buffer.from([tag, 0x80 | bytes.length]), bytes, content]);
}

function sequence(...values: Buffer[]): Buffer { return tlv(0x30, Buffer.concat(values)); }
function oid(hex: string): Buffer { return tlv(0x06, Buffer.from(hex, "hex")); }

function csr(info: Buffer, algorithm: Buffer, signature: Buffer): Buffer {
  return sequence(info, algorithm, tlv(0x03, Buffer.concat([Buffer.from([0]), signature])));
}

function signedCsr(
  keyType: "rsa" | "ec" | "ed25519",
  curve = "",
  algorithmOid = "2a864886f70d01010b",
  digest: string | null = "sha256",
  pss = false,
): Buffer {
  const pair = keyType === "rsa"
    ? generateKeyPairSync("rsa", { modulusLength: 2048 })
    : keyType === "ec"
      ? generateKeyPairSync("ec", { namedCurve: curve })
      : generateKeyPairSync("ed25519");
  const info = sequence(tlv(0x02, Buffer.from([0])), sequence(), pair.publicKey.export({ format: "der", type: "spki" }), tlv(0xa0, Buffer.alloc(0)));
  const algorithm = sequence(oid(algorithmOid));
  const signature = pss
    ? sign(digest, info, { key: pair.privateKey, padding: constants.RSA_PKCS1_PSS_PADDING, saltLength: 32 })
    : sign(digest, info, pair.privateKey);
  return csr(info, algorithm, signature);
}

test("PKCS#10 rejects malformed DER tags, lengths, and incomplete envelopes", () => {
  for (const malformed of [
    Buffer.alloc(0),
    Buffer.from([0x30]),
    Buffer.from([0x3f, 0]),
    Buffer.from([0x30, 0x80]),
    Buffer.from([0x30, 0x85, 0, 0, 0, 0, 0]),
    Buffer.from([0x30, 0x82, 0]),
    Buffer.from([0x30, 0x81, 0, 0]),
    Buffer.from([0x30, 0x81, 0x7f]),
    Buffer.from([0x30, 0x81, 0x80]),
    Buffer.from([0x31, 0]),
  ]) {
    assert.throws(() => verifyCertificateSigningRequest(malformed));
    assert.throws(() => parsePodCertificateCSR(malformed));
  }
  assert.throws(() => parsePodCertificateCSR(Buffer.alloc(10_241)), /request size/);
  assert.throws(() => parsePodCertificateCSR(Buffer.from([0x30, 0])));
});

test("Pod certificate creation returns key generation errors", async (context) => {
  const failure = new Error("key generation unavailable");
  context.mock.method(crypto, "generateKeyPair", ((_type: unknown, _options: unknown, callback: unknown) => {
    (callback as (error: Error | null, publicKey: unknown, privateKey: unknown) => void)(failure, undefined, undefined);
  }) as typeof crypto.generateKeyPair);
  syncBuiltinESMExports();
  try {
    await assert.rejects(createPodCertificateCSR("ED25519"), failure);
  } finally {
    context.mock.restoreAll();
    syncBuiltinESMExports();
  }
});

test("PKCS#10 rejects malformed request components and unsupported signatures", async () => {
  const { request } = await createPodCertificateCSR("ED25519");
  const empty = sequence();
  const algorithm = sequence(oid("2b6570"));
  const signature = tlv(0x03, Buffer.from([0]));

  for (const malformed of [
    sequence(empty, algorithm),
    sequence(tlv(0x31, Buffer.alloc(0)), algorithm, signature),
    sequence(empty, tlv(0x31, Buffer.alloc(0)), signature),
    sequence(empty, algorithm, tlv(0x04, Buffer.from([0]))),
    sequence(empty, algorithm, tlv(0x03, Buffer.from([1]))),
    Buffer.concat([request, Buffer.from([0])]),
  ]) {
    assert.throws(() => verifyCertificateSigningRequest(malformed));
    assert.throws(() => parsePodCertificateCSR(malformed));
  }
  assert.throws(() => parsePodCertificateCSR(sequence(empty, sequence(oid("2b6570")), signature)), /invalid PKCS#10 request/);
  assert.throws(() => verifyCertificateSigningRequest(csr(empty, sequence(oid("2b6570")), Buffer.alloc(1))), /invalid PKCS#10 request/);
  assert.throws(() => verifyCertificateSigningRequest(signedCsr("rsa", "", "2a864886f70d010199")), /unsupported PKCS#10 signature/);
  assert.throws(() => parsePodCertificateCSR(signedCsr("rsa", "", "2a864886f70d010199")), /unsupported PKCS#10 signature/);
  assert.throws(() => parsePodCertificateCSR(csr(empty, sequence(oid("2a864886f70d01010b")), Buffer.alloc(1))), /invalid PKCS#10 request/);
});

test("PKCS#10 validates request fields, key types, and signature algorithm compatibility", async () => {
  await assert.rejects(createPodCertificateCSR("unsupported" as never), /unsupported Pod certificate key type/);
  const { request } = await createPodCertificateCSR("ED25519");
  const [rootTag, rootLength] = [request[0], request[1]];
  assert.equal(rootTag, 0x30);
  assert.equal(typeof rootLength, "number");

  const unsupportedKey = signedCsr("rsa");
  assert.throws(() => parsePodCertificateCSR(unsupportedKey), /unsupported public key/);
  verifyCertificateSigningRequest(unsupportedKey);
  assert.throws(() => parsePodCertificateCSR(signedCsr("ec", "secp256k1", "2a8648ce3d040302")), /unsupported public key/);
  assert.throws(() => parsePodCertificateCSR(signedCsr("ed25519", "", "2a864886f70d01010b", null)), /invalid PKCS#10 signature/);
  assert.throws(() => parsePodCertificateCSR(signedCsr("ec", "prime256v1", "2b6570")), /invalid PKCS#10 signature/);

  const pair = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const info = sequence(tlv(0x02, Buffer.from([0])), sequence(), pair.publicKey.export({ format: "der", type: "spki" }));
  const signature = sign("sha256", info, pair.privateKey);
  verifyCertificateSigningRequest(csr(info, sequence(oid("2a864886f70d01010b")), signature));
  assert.throws(() => verifyCertificateSigningRequest(csr(info,
    sequence(tlv(0x05, Buffer.alloc(0))), signature)), /unsupported PKCS#10 signature/);

  const badVersion = sequence(tlv(0x02, Buffer.from([1])), sequence(), pair.publicKey.export({ format: "der", type: "spki" }));
  assert.throws(() => verifyCertificateSigningRequest(csr(badVersion, sequence(oid("2a864886f70d01010b")), signature)));
  const extraFields = sequence(tlv(0x02, Buffer.from([0])), sequence(), pair.publicKey.export({ format: "der", type: "spki"}),
    tlv(0xa0, Buffer.alloc(0)), tlv(0xa0, Buffer.alloc(0)));
  assert.throws(() => verifyCertificateSigningRequest(csr(extraFields, sequence(oid("2a864886f70d01010b")), signature)));
});

test("RSA-PSS parameters validate digest, mask, salt length, and trailer fields", () => {
  const pair = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const info = sequence(tlv(0x02, Buffer.from([0])), sequence(), pair.publicKey.export({ format: "der", type: "spki" }), tlv(0xa0, Buffer.alloc(0)));
  const hashAlgorithm = sequence(oid("608648016503040201"), tlv(0x05, Buffer.alloc(0)));
  const mgf = sequence(oid("2a864886f70d010108"), hashAlgorithm);
  const parameters = sequence(tlv(0xa0, hashAlgorithm), tlv(0xa1, mgf), tlv(0xa2, tlv(0x02, Buffer.from([32]))));
  const algorithm = sequence(oid("2a864886f70d01010a"), parameters);
  const signature = sign("sha256", info, { key: pair.privateKey, padding: constants.RSA_PKCS1_PSS_PADDING, saltLength: 32 });
  verifyCertificateSigningRequest(csr(info, algorithm, signature));

  const badParameters = [
    sequence(),
    sequence(tlv(0xa0, sequence(oid("608648016503040299"))), tlv(0xa1, mgf), tlv(0xa2, tlv(0x02, Buffer.from([32])))),
    sequence(tlv(0xa0, hashAlgorithm), tlv(0xa1, sequence(oid("2a864886f70d010107"), hashAlgorithm)), tlv(0xa2, tlv(0x02, Buffer.from([32])))),
    sequence(tlv(0xa0, hashAlgorithm), tlv(0xa1, sequence(oid("2a864886f70d010108"), sequence(oid("608648016503040202")))), tlv(0xa2, tlv(0x02, Buffer.from([32])))),
    sequence(tlv(0xa0, hashAlgorithm), tlv(0xa1, mgf), tlv(0xa2, tlv(0x02, Buffer.from([20])))),
    sequence(tlv(0xa0, hashAlgorithm), tlv(0xa1, mgf), tlv(0xa2, tlv(0x02, Buffer.from([32]))), tlv(0xa3, tlv(0x02, Buffer.from([2])))),
  ];
  for (const invalid of badParameters) {
    assert.throws(() => verifyCertificateSigningRequest(csr(info, sequence(oid("2a864886f70d01010a"), invalid), signature)));
  }
  assert.throws(() => verifyCertificateSigningRequest(csr(info, sequence(oid("2a864886f70d01010a")), signature)), /RSA-PSS parameters/);
  const ec = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const ecInfo = sequence(tlv(0x02, Buffer.from([0])), sequence(), ec.publicKey.export({ format: "der", type: "spki" }), tlv(0xa0, Buffer.alloc(0)));
  assert.throws(() => verifyCertificateSigningRequest(csr(ecInfo, sequence(oid("2a864886f70d01010a"), parameters), Buffer.from([1]))), /invalid PKCS#10 signature/);
});
