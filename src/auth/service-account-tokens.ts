import {
  createHash,
  createPrivateKey,
  createPublicKey,
  randomUUID,
  sign as signBytes,
  timingSafeEqual,
  verify as verifyBytes,
  type KeyObject,
} from "node:crypto";
import { readFileSync } from "node:fs";
import { ApiError, notFound } from "../api/errors.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { ResourceRegistry } from "../api/resources.js";
import type { ObjectStore } from "../storage/object-store.js";
import type { TokenAuthenticationResult } from "./authentication.js";

type JwtAlgorithm = "RS256" | "ES256" | "ES384" | "ES512";

interface SigningKey {
  key: KeyObject;
  algorithm: JwtAlgorithm;
  kid: string;
}

interface VerificationKey {
  key: KeyObject;
  algorithm: JwtAlgorithm;
  kid: string;
  jwk: Record<string, unknown>;
}

interface ServiceAccountTokenOptions {
  signingKeyFile: string;
  verificationKeyFiles?: string[];
  issuer: string;
  audiences: string[];
  jwksUri?: string;
  maxExpirationSeconds?: number;
}

interface BoundObject {
  apiVersion: string;
  kind: "Pod" | "Secret" | "Node";
  name: string;
  namespace?: string;
  uid: string;
  node?: { name: string; uid?: string };
}

export const legacyServiceAccountIssuer = "kubernetes/serviceaccount";
export const legacyTokenLastUsedLabel = "kubernetes.io/legacy-token-last-used";
export const legacyTokenInvalidSinceLabel = "kubernetes.io/legacy-token-invalid-since";
export const serviceAccountNameAnnotation = "kubernetes.io/service-account.name";
export const serviceAccountUidAnnotation = "kubernetes.io/service-account.uid";
export const serviceAccountTokenSecretType = "kubernetes.io/service-account-token";

const boundObjectDeletionGraceMs = 60_000;

function deletionGraceElapsed(object: KubernetesObject): boolean {
  const deletionTimestamp = object.metadata.deletionTimestamp;
  if (typeof deletionTimestamp !== "string") return false;
  const deletionTime = Date.parse(deletionTimestamp);
  return Number.isFinite(deletionTime) && Date.now() - deletionTime > boundObjectDeletionGraceMs;
}

function algorithmForKey(key: KeyObject): JwtAlgorithm {
  if (key.asymmetricKeyType === "rsa") {
    if ((key.asymmetricKeyDetails?.modulusLength ?? 0) < 2048) {
      throw new Error("RSA service-account signing keys must be at least 2048 bits");
    }
    return "RS256";
  }
  if (key.asymmetricKeyType === "ec") {
    switch (key.asymmetricKeyDetails?.namedCurve) {
      case "prime256v1": return "ES256";
      case "secp384r1": return "ES384";
      case "secp521r1": return "ES512";
    }
  }
  throw new Error("service-account signing keys must use RSA or a supported NIST ECDSA curve");
}

function publicKeyFor(key: KeyObject): KeyObject {
  return key.type === "public" ? key : createPublicKey(key);
}

function keyId(key: KeyObject): string {
  return createHash("sha256")
    .update(publicKeyFor(key).export({ type: "spki", format: "der" }))
    .digest("base64url");
}

function digestFor(algorithm: JwtAlgorithm): string {
  switch (algorithm) {
    case "RS256":
    case "ES256": return "sha256";
    case "ES384": return "sha384";
    case "ES512": return "sha512";
  }
}

function encodeJson(value: unknown): string {
  return Buffer.from(JSON.stringify(value)).toString("base64url");
}

function decodeJson(value: string): Record<string, unknown> | undefined {
  try {
    const parsed: unknown = JSON.parse(Buffer.from(value, "base64url").toString("utf8"));
    return isRecord(parsed) ? parsed : undefined;
  } catch {
    return undefined;
  }
}

function stringClaim(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function numberClaim(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) ? value : undefined;
}

function audienceValues(value: unknown): string[] {
  if (typeof value === "string") return [value];
  return Array.isArray(value)
    ? value.filter((entry): entry is string => typeof entry === "string" && entry.length > 0)
    : [];
}

function parseKeyFile(file: string): KeyObject {
  const source = readFileSync(file);
  try {
    return createPrivateKey(source);
  } catch {
    return createPublicKey(source);
  }
}

function signedPart(algorithm: JwtAlgorithm, key: KeyObject, message: Buffer): Buffer {
  if (algorithm === "RS256") return signBytes(digestFor(algorithm), message, key);
  return signBytes(digestFor(algorithm), message, { key, dsaEncoding: "ieee-p1363" });
}

function signatureIsValid(
  algorithm: JwtAlgorithm,
  key: KeyObject,
  message: Buffer,
  signature: Buffer,
): boolean {
  if (algorithm === "RS256") return verifyBytes(digestFor(algorithm), message, key, signature);
  return verifyBytes(
    digestFor(algorithm),
    message,
    { key, dsaEncoding: "ieee-p1363" },
    signature,
  );
}

function validationFailure(field: string, message: string): ApiError {
  return new ApiError("Invalid", "The TokenRequest is invalid", {
    kind: "TokenRequest",
    causes: [{ reason: "FieldValueInvalid", field, message }],
  });
}

export class ServiceAccountTokenService {
  readonly issuer: string;
  readonly audiences: string[];
  readonly openIdDiscoveryEnabled: boolean;
  private readonly signer: SigningKey;
  private readonly verificationKeys: VerificationKey[];
  private readonly jwksUri: string | undefined;
  private readonly maximumExpirationSeconds: number;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: ServiceAccountTokenOptions,
  ) {
    this.issuer = options.issuer;
    this.audiences = [...new Set(options.audiences.filter((audience) => audience !== ""))];
    this.jwksUri = options.jwksUri;
    this.maximumExpirationSeconds = options.maxExpirationSeconds ?? 86_400;
    if (this.issuer.trim() === "") throw new Error("the service-account token issuer must not be empty");
    if (this.audiences.length === 0) throw new Error("service-account token audiences must not be empty");
    if (!Number.isInteger(this.maximumExpirationSeconds) || this.maximumExpirationSeconds < 600) {
      throw new Error("the maximum service-account token lifetime must be at least 600 seconds");
    }
    let issuerUrl: URL | undefined;
    try {
      issuerUrl = new URL(this.issuer);
    } catch {
      issuerUrl = undefined;
    }
    if (issuerUrl !== undefined && issuerUrl.protocol !== "https:" && issuerUrl.protocol !== "http:") issuerUrl = undefined;
    this.openIdDiscoveryEnabled = issuerUrl !== undefined;
    if (this.jwksUri !== undefined) {
      let jwksUrl: URL;
      try {
        jwksUrl = new URL(this.jwksUri);
      } catch {
        throw new Error("the service-account JWKS URI must be an absolute URL");
      }
      if (jwksUrl.protocol !== "https:" && jwksUrl.protocol !== "http:") {
        throw new Error("the service-account JWKS URI must use HTTP or HTTPS");
      }
    }

    const privateKey = createPrivateKey(readFileSync(options.signingKeyFile));
    if (privateKey.type !== "private") throw new Error("the service-account signing key must be private");
    const algorithm = algorithmForKey(privateKey);
    this.signer = { key: privateKey, algorithm, kid: keyId(privateKey) };

    const keyFiles = [...new Set([options.signingKeyFile, ...(options.verificationKeyFiles ?? [])])];
    const verificationKeys = new Map<string, VerificationKey>();
    for (const file of keyFiles) {
      const key = parseKeyFile(file);
      const publicKey = publicKeyFor(key);
      const keyAlgorithm = algorithmForKey(publicKey);
      const kid = keyId(publicKey);
      const jwk = publicKey.export({ format: "jwk" }) as Record<string, unknown>;
      verificationKeys.set(kid, {
        key: publicKey,
        algorithm: keyAlgorithm,
        kid,
        jwk: { ...jwk, kid, use: "sig", alg: keyAlgorithm },
      });
    }
    if (!verificationKeys.has(this.signer.kid)) {
      throw new Error("the service-account verification keys must include the signing key");
    }
    this.verificationKeys = [...verificationKeys.values()];
  }

  issueLegacyToken(account: KubernetesObject, secret: KubernetesObject): string {
    const namespace = stringClaim(account.metadata.namespace);
    const name = stringClaim(account.metadata.name);
    const uid = stringClaim(account.metadata.uid);
    const secretName = stringClaim(secret.metadata.name);
    if (namespace === undefined || name === undefined || uid === undefined || secretName === undefined ||
        secret.metadata.namespace !== namespace) throw new Error("legacy token requires matching account and secret identities");
    const claims = {
      iss: legacyServiceAccountIssuer,
      sub: "system:serviceaccount:" + namespace + ":" + name,
      "kubernetes.io/serviceaccount/namespace": namespace,
      "kubernetes.io/serviceaccount/service-account.name": name,
      "kubernetes.io/serviceaccount/service-account.uid": uid,
      "kubernetes.io/serviceaccount/secret.name": secretName,
    };
    const header = { alg: this.signer.algorithm, kid: this.signer.kid, typ: "JWT" };
    const input = encodeJson(header) + "." + encodeJson(claims);
    return input + "." + signedPart(this.signer.algorithm, this.signer.key, Buffer.from(input)).toString("base64url");
  }

  jsonWebKeySet(): { keys: Record<string, unknown>[] } {
    return { keys: this.verificationKeys.map(({ jwk }) => structuredClone(jwk)) };
  }

  openIdConfiguration(): Record<string, unknown> {
    if (!this.openIdDiscoveryEnabled) throw new Error("OpenID discovery requires an HTTP or HTTPS issuer URL");
    const base = this.issuer.replace(/\/+$/, "");
    return {
      issuer: this.issuer,
      jwks_uri: this.jwksUri ?? base + "/openid/v1/jwks",
      response_types_supported: ["id_token"],
      subject_types_supported: ["public"],
      id_token_signing_alg_values_supported: [...new Set(this.verificationKeys.map(({ algorithm }) => algorithm))],
      claims_supported: ["iss", "sub", "aud", "iat", "nbf", "exp", "jti", "kubernetes.io"],
    };
  }

  async createTokenRequest(
    namespace: string,
    serviceAccountName: string,
    value: unknown,
  ): Promise<Record<string, unknown>> {
    if (!isRecord(value) || value.apiVersion !== "authentication.k8s.io/v1" || value.kind !== "TokenRequest") {
      throw new ApiError("BadRequest", "the request body must be an authentication.k8s.io/v1 TokenRequest");
    }
    const metadata = value.metadata === undefined ? {} : value.metadata;
    if (!isRecord(metadata)) throw new ApiError("BadRequest", "TokenRequest metadata must be an object");
    if (metadata.name !== undefined && metadata.name !== serviceAccountName) {
      throw validationFailure("metadata.name", "must match the service account name");
    }
    if (metadata.namespace !== undefined && metadata.namespace !== namespace) {
      throw validationFailure("metadata.namespace", "must match the request namespace");
    }

    const serviceAccounts = this.registry.getByPlural("serviceaccounts");
    if (serviceAccounts === undefined) throw new Error("ServiceAccount API is not registered");
    const serviceAccount = await this.store.get(serviceAccounts, namespace, serviceAccountName);
    if (serviceAccount === undefined) throw notFound("ServiceAccount", serviceAccountName, namespace);
    if (deletionGraceElapsed(serviceAccount)) {
      throw new ApiError("Conflict", "cannot issue a token for a ServiceAccount that is being deleted", {
        name: serviceAccountName,
        kind: "ServiceAccount",
      });
    }
    const serviceAccountUid = stringClaim(serviceAccount.metadata.uid);
    if (serviceAccountUid === undefined) throw new ApiError("ServiceUnavailable", "the ServiceAccount has no UID");
    if (metadata.uid !== undefined && metadata.uid !== serviceAccountUid) {
      throw new ApiError("Conflict", "TokenRequest metadata.uid does not match the ServiceAccount UID", {
        name: serviceAccountName,
        kind: "TokenRequest",
        uid: serviceAccountUid,
      });
    }

    if (!isRecord(value.spec)) throw new ApiError("BadRequest", "TokenRequest spec is required");
    const spec = value.spec;
    if (spec.attestations !== undefined && (!isRecord(spec.attestations) || Object.keys(spec.attestations).length > 0)) {
      throw validationFailure("spec.attestations", "attestations are supported for webhook-bound tokens");
    }
    const audiences = spec.audiences == null || (Array.isArray(spec.audiences) && spec.audiences.length === 0)
      ? this.audiences
      : Array.isArray(spec.audiences)
        ? [...new Set(spec.audiences.filter((entry): entry is string => typeof entry === "string" && entry.length > 0))]
        : [];
    if (audiences.length === 0 || (Array.isArray(spec.audiences) && spec.audiences.length > 0 && audiences.length !== spec.audiences.length)) {
      throw validationFailure("spec.audiences", "must contain non-empty strings");
    }

    const requestedExpiration = spec.expirationSeconds == null ? 3600 : spec.expirationSeconds;
    if (
      typeof requestedExpiration !== "number" || !Number.isSafeInteger(requestedExpiration) ||
      requestedExpiration < 600 || requestedExpiration > 2 ** 32
    ) {
      throw validationFailure("spec.expirationSeconds", "must be an integer between 600 and 4294967296 seconds");
    }
    const expirationSeconds = Math.min(requestedExpiration, this.maximumExpirationSeconds);

    const boundObject = await this.resolveBoundObject(namespace, serviceAccountName, spec.boundObjectRef);
    const issuedAt = Math.floor(Date.now() / 1000);
    const expiresAt = issuedAt + expirationSeconds;
    const kubernetesClaims: Record<string, unknown> = {
      namespace,
      serviceaccount: { name: serviceAccountName, uid: serviceAccountUid },
    };
    if (boundObject?.kind === "Pod") {
      kubernetesClaims.pod = { name: boundObject.name, uid: boundObject.uid };
      if (boundObject.node !== undefined) kubernetesClaims.node = boundObject.node;
    } else if (boundObject?.kind === "Secret") {
      kubernetesClaims.secret = { name: boundObject.name, uid: boundObject.uid };
    } else if (boundObject?.kind === "Node") {
      kubernetesClaims.node = { name: boundObject.name, uid: boundObject.uid };
    }

    const claims = {
      iss: this.issuer,
      sub: "system:serviceaccount:" + namespace + ":" + serviceAccountName,
      aud: audiences,
      iat: issuedAt,
      nbf: issuedAt,
      exp: expiresAt,
      jti: randomUUID(),
      "kubernetes.io": kubernetesClaims,
    };
    const header = { alg: this.signer.algorithm, kid: this.signer.kid, typ: "JWT" };
    const signingInput = encodeJson(header) + "." + encodeJson(claims);
    const token = signingInput + "." + signedPart(this.signer.algorithm, this.signer.key, Buffer.from(signingInput)).toString("base64url");
    const now = new Date(issuedAt * 1000).toISOString();

    return {
      apiVersion: "authentication.k8s.io/v1",
      kind: "TokenRequest",
      metadata: {
        name: serviceAccountName,
        namespace,
        uid: serviceAccountUid,
        creationTimestamp: now,
      },
      spec: {
        audiences,
        expirationSeconds,
        ...(boundObject === undefined ? {} : {
          boundObjectRef: {
            apiVersion: boundObject.apiVersion,
            kind: boundObject.kind,
            name: boundObject.name,
            uid: boundObject.uid,
          },
        }),
      },
      status: { token, expirationTimestamp: new Date(expiresAt * 1000).toISOString() },
    };
  }

  async authenticate(token: string, requestedAudiences?: string[]): Promise<TokenAuthenticationResult | undefined> {
    const parts = token.split(".");
    if (parts.length !== 3) return undefined;
    const header = decodeJson(parts[0] ?? "");
    const claims = decodeJson(parts[1] ?? "");
    if (header === undefined || claims === undefined) return undefined;
    const algorithm = header.alg;
    if (algorithm !== "RS256" && algorithm !== "ES256" && algorithm !== "ES384" && algorithm !== "ES512") return undefined;
    const kid = stringClaim(header.kid);
    const candidates = this.verificationKeys.filter((candidate) =>
      candidate.algorithm === algorithm && (kid === undefined || candidate.kid === kid));
    if (candidates.length === 0) return undefined;
    const signature = Buffer.from(parts[2] ?? "", "base64url");
    const input = Buffer.from((parts[0] ?? "") + "." + (parts[1] ?? ""));
    let validSignature = false;
    for (const candidate of candidates) {
      try {
        if (signatureIsValid(candidate.algorithm, candidate.key, input, signature)) {
          validSignature = true;
          break;
        }
      } catch {
        return undefined;
      }
    }
    if (!validSignature) return undefined;
    if (claims.iss === legacyServiceAccountIssuer && claims["kubernetes.io/serviceaccount/secret.name"] !== undefined) {
      return this.authenticateLegacy(token, claims, requestedAudiences);
    }
    if (claims.iss !== this.issuer) return undefined;

    const tokenAudiences = audienceValues(claims.aud);
    const acceptedAudiences = requestedAudiences ?? this.audiences;
    const audiences = tokenAudiences.filter((audience) => acceptedAudiences.includes(audience));
    if (audiences.length === 0) return undefined;
    const now = Math.floor(Date.now() / 1000);
    const issuedAt = numberClaim(claims.iat);
    const notBefore = numberClaim(claims.nbf);
    const expiresAt = numberClaim(claims.exp);
    if (
      issuedAt === undefined || notBefore === undefined || expiresAt === undefined ||
      issuedAt > now + 60 || notBefore > now + 60 || expiresAt <= now || expiresAt <= issuedAt
    ) return undefined;

    const kubernetesClaims = isRecord(claims["kubernetes.io"]) ? claims["kubernetes.io"] : undefined;
    const serviceAccountClaim = kubernetesClaims !== undefined && isRecord(kubernetesClaims.serviceaccount)
      ? kubernetesClaims.serviceaccount
      : undefined;
    const namespace = stringClaim(kubernetesClaims?.namespace);
    const serviceAccountName = stringClaim(serviceAccountClaim?.name);
    const serviceAccountUid = stringClaim(serviceAccountClaim?.uid);
    if (
      namespace === undefined || serviceAccountName === undefined || serviceAccountUid === undefined ||
      claims.sub !== "system:serviceaccount:" + namespace + ":" + serviceAccountName
    ) return undefined;

    const serviceAccounts = this.registry.getByPlural("serviceaccounts");
    if (serviceAccounts === undefined) return undefined;
    const serviceAccount = await this.store.get(serviceAccounts, namespace, serviceAccountName);
    if (
      serviceAccount === undefined || serviceAccount.metadata.uid !== serviceAccountUid ||
      deletionGraceElapsed(serviceAccount)
    ) return undefined;

    const extra: Record<string, string[]> = {};
    const tokenId = stringClaim(claims.jti);
    if (tokenId !== undefined) extra["authentication.kubernetes.io/credential-id"] = ["JTI=" + tokenId];
    if (kubernetesClaims?.pod !== undefined) {
      const podClaim = isRecord(kubernetesClaims.pod) ? kubernetesClaims.pod : undefined;
      const podName = stringClaim(podClaim?.name);
      const podUid = stringClaim(podClaim?.uid);
      const pods = this.registry.getByPlural("pods");
      if (podName === undefined || podUid === undefined || pods === undefined) return undefined;
      const pod = await this.store.get(pods, namespace, podName);
      const podServiceAccount = pod?.spec?.serviceAccountName;
      if (
        pod === undefined || pod.metadata.uid !== podUid || deletionGraceElapsed(pod) ||
        (typeof podServiceAccount === "string" ? podServiceAccount : "default") !== serviceAccountName
      ) return undefined;
      extra["authentication.kubernetes.io/pod-name"] = [podName];
      extra["authentication.kubernetes.io/pod-uid"] = [podUid];
      const nodeClaim = isRecord(kubernetesClaims.node) ? kubernetesClaims.node : undefined;
      const nodeName = stringClaim(nodeClaim?.name);
      const nodeUid = stringClaim(nodeClaim?.uid);
      if (nodeName !== undefined) {
        extra["authentication.kubernetes.io/node-name"] = [nodeName];
        if (nodeUid !== undefined) extra["authentication.kubernetes.io/node-uid"] = [nodeUid];
      }
    }
    if (kubernetesClaims?.secret !== undefined) {
      const secretClaim = isRecord(kubernetesClaims.secret) ? kubernetesClaims.secret : undefined;
      const secretName = stringClaim(secretClaim?.name);
      const secretUid = stringClaim(secretClaim?.uid);
      const secrets = this.registry.getByPlural("secrets");
      if (secretName === undefined || secretUid === undefined || secrets === undefined) return undefined;
      const secret = await this.store.get(secrets, namespace, secretName);
      if (secret === undefined || secret.metadata.uid !== secretUid || deletionGraceElapsed(secret)) return undefined;
    }
    if (kubernetesClaims?.node !== undefined && kubernetesClaims.pod === undefined) {
      const nodeClaim = isRecord(kubernetesClaims.node) ? kubernetesClaims.node : undefined;
      const nodeName = stringClaim(nodeClaim?.name);
      const nodeUid = stringClaim(nodeClaim?.uid);
      const nodes = this.registry.getByPlural("nodes");
      if (nodeName === undefined || nodeUid === undefined || nodes === undefined) return undefined;
      const node = await this.store.get(nodes, undefined, nodeName);
      if (node === undefined || node.metadata.uid !== nodeUid || deletionGraceElapsed(node)) return undefined;
    }

    return {
      user: {
        username: "system:serviceaccount:" + namespace + ":" + serviceAccountName,
        uid: serviceAccountUid,
        groups: ["system:authenticated", "system:serviceaccounts", "system:serviceaccounts:" + namespace],
        ...(Object.keys(extra).length === 0 ? {} : { extra }),
      },
      audiences,
    };
  }

  private async authenticateLegacy(
    token: string,
    claims: Record<string, unknown>,
    requestedAudiences?: string[],
  ): Promise<TokenAuthenticationResult | undefined> {
    const namespace = stringClaim(claims["kubernetes.io/serviceaccount/namespace"]);
    const name = stringClaim(claims["kubernetes.io/serviceaccount/service-account.name"]);
    const uid = stringClaim(claims["kubernetes.io/serviceaccount/service-account.uid"]);
    const secretName = stringClaim(claims["kubernetes.io/serviceaccount/secret.name"]);
    const audiences = this.audiences.filter((audience) => (requestedAudiences ?? this.audiences).includes(audience));
    if (namespace === undefined || name === undefined || uid === undefined || secretName === undefined ||
        claims.sub !== "system:serviceaccount:" + namespace + ":" + name || audiences.length === 0) return undefined;
    const accounts = this.registry.getByPlural("serviceaccounts");
    const secrets = this.registry.getByPlural("secrets");
    if (accounts === undefined || secrets === undefined) return undefined;
    const [account, secret] = await Promise.all([
      this.store.get(accounts, namespace, name), this.store.get(secrets, namespace, secretName),
    ]);
    if (account === undefined || secret === undefined || account.metadata.uid !== uid ||
        account.metadata.deletionTimestamp !== undefined || secret.metadata.deletionTimestamp !== undefined ||
        secret.type !== serviceAccountTokenSecretType ||
        secret.metadata.annotations?.[serviceAccountNameAnnotation] !== name ||
        secret.metadata.annotations?.[serviceAccountUidAnnotation] !== uid ||
        typeof secret.data?.token !== "string") return undefined;
    const stored = Buffer.from(secret.data.token, "base64");
    const supplied = Buffer.from(token);
    if (stored.length !== supplied.length || !timingSafeEqual(stored, supplied)) return undefined;
    const now = new Date();
    const today = now.toISOString().slice(0, 10);
    const tomorrow = new Date(now.getTime() + 86_400_000).toISOString().slice(0, 10);
    const lastUsed = secret.metadata.labels?.[legacyTokenLastUsedLabel];
    if (lastUsed !== today && lastUsed !== tomorrow) {
      const updated = structuredClone(secret);
      updated.metadata.labels = { ...updated.metadata.labels, [legacyTokenLastUsedLabel]: today };
      try {
        await this.store.update(secrets, updated, secret.metadata.resourceVersion);
      } catch (error) {
        if (!(error instanceof ApiError && (error.reason === "Conflict" || error.reason === "NotFound"))) {
          console.error("legacy token usage tracking failed", error);
        }
      }
    }
    if (secret.metadata.labels?.[legacyTokenInvalidSinceLabel]) return undefined;
    return {
      user: { username: "system:serviceaccount:" + namespace + ":" + name, uid,
        groups: ["system:authenticated", "system:serviceaccounts", "system:serviceaccounts:" + namespace] },
      audiences,
    };
  }

  private async resolveBoundObject(
    namespace: string,
    serviceAccountName: string,
    value: unknown,
  ): Promise<BoundObject | undefined> {
    if (value === undefined || value === null) return undefined;
    if (!isRecord(value)) throw validationFailure("spec.boundObjectRef", "must be an object");
    const kind = value.kind;
    const name = stringClaim(value.name);
    const apiVersion = value.apiVersion;
    if (apiVersion !== "v1" || (kind !== "Pod" && kind !== "Secret" && kind !== "Node") || name === undefined) {
      throw validationFailure("spec.boundObjectRef", "must identify a core v1 Pod, Secret, or Node by name");
    }
    const plural = kind === "Pod" ? "pods" : kind === "Secret" ? "secrets" : "nodes";
    const resource = this.registry.getByPlural(plural);
    if (resource === undefined) throw new Error(kind + " API is not registered");
    const objectNamespace = kind === "Node" ? undefined : namespace;
    const object = await this.store.get(resource, objectNamespace, name);
    if (object === undefined) throw notFound(kind, name, objectNamespace);
    const uid = stringClaim(object.metadata.uid);
    if (uid === undefined) throw new ApiError("ServiceUnavailable", "the bound object has no UID");
    if (deletionGraceElapsed(object)) {
      throw new ApiError("Conflict", "cannot bind a token to an object that is being deleted", { name, kind });
    }
    if (value.uid !== undefined && value.uid !== uid) {
      throw new ApiError("Conflict", "the bound object UID does not match the current object", { name, kind, uid });
    }
    if (kind === "Pod") {
      const podServiceAccount = object.spec?.serviceAccountName;
      if ((typeof podServiceAccount === "string" ? podServiceAccount : "default") !== serviceAccountName) {
        throw new ApiError("BadRequest", "cannot bind a token for a ServiceAccount to a Pod using a different ServiceAccount");
      }
    }
    let podNode: BoundObject["node"];
    if (kind === "Pod" && typeof object.spec?.nodeName === "string" && object.spec.nodeName !== "") {
      const nodes = this.registry.getByPlural("nodes");
      const node = nodes === undefined ? undefined : await this.store.get(nodes, undefined, object.spec.nodeName);
      podNode = {
        name: object.spec.nodeName,
        ...(node?.metadata.uid === undefined ? {} : { uid: node.metadata.uid }),
      };
    }
    return {
      apiVersion: "v1",
      kind,
      name,
      ...(objectNamespace === undefined ? {} : { namespace: objectNamespace }),
      uid,
      ...(podNode === undefined ? {} : { node: podNode }),
    };
  }
}
