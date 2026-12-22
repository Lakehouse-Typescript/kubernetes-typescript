import { isRecord } from "../api/types.js";
import {
  constants,
  createHash,
  createPublicKey,
  verify as verifySignature,
  type KeyObject,
} from "node:crypto";
import { readFileSync, watchFile, unwatchFile, type Stats } from "node:fs";
import { Agent as HttpsAgent, request as httpsRequest } from "node:https";
import { createSecureContext } from "node:tls";
import { Environment, type ASTNode, type ParseResult } from "@marcbachmann/cel-js";
import { parse as parseYaml } from "yaml";
import type { TokenAuthenticationResult, UserInfo } from "./authentication.js";
import { OidcEgressHttpsAgent, OidcEgressSelector } from "./egress-selector.js";

type JsonRecord = Record<string, unknown>;
type JwtAlgorithm = "RS256" | "RS384" | "RS512" | "ES256" | "ES384" | "ES512" | "PS256" | "PS384" | "PS512";

interface ClaimValidationRule {
  claim?: string;
  requiredValue?: string;
  expression?: string;
  message?: string;
}

interface PrefixedClaimMapping {
  claim?: string;
  prefix?: string;
  expression?: string;
}

interface ClaimMapping {
  claim?: string;
  expression?: string;
}

interface ExtraClaimMapping {
  key: string;
  valueExpression: string;
}

interface UserValidationRule {
  expression: string;
  message?: string;
}

interface JwtAuthenticatorConfiguration {
  issuer: {
    url: string;
    discoveryURL?: string;
    certificateAuthority?: string;
    audiences: string[];
    audienceMatchPolicy?: "MatchAny";
    egressSelectorType?: "controlplane" | "cluster";
  };
  claimValidationRules: ClaimValidationRule[];
  claimMappings: {
    username: PrefixedClaimMapping;
    groups?: PrefixedClaimMapping;
    uid?: ClaimMapping;
    extra: ExtraClaimMapping[];
  };
  userValidationRules: UserValidationRule[];
}

interface AnonymousConfiguration {
  enabled: boolean;
  conditions: string[];
}

interface ParsedAuthenticationConfiguration {
  jwt: JwtAuthenticatorConfiguration[];
  anonymous?: AnonymousConfiguration;
}

interface ParsedJwt {
  header: JsonRecord;
  claims: JsonRecord;
  signedBytes: Buffer;
  signature: Buffer;
}

interface JsonResponse {
  value: JsonRecord;
  cacheMaxAgeMs: number;
}

interface VerificationKey {
  jwk: JsonRecord;
  key: KeyObject;
}

const maximumConfigBytes = 4 * 1024 * 1024;
const maximumJsonResponseBytes = 2 * 1024 * 1024;
const httpTimeoutMs = 10_000;
const defaultJwksMaxAgeMs = 5 * 60_000;
const maximumJwksMaxAgeMs = 24 * 60 * 60_000;
const maximumCelExpressionBytes = 8_192;
const supportedAlgorithms = new Set<JwtAlgorithm>([
  "RS256", "RS384", "RS512", "ES256", "ES384", "ES512", "PS256", "PS384", "PS512",
]);
const celEnvironment = new Environment({
  unlistedVariablesAreDyn: true,
  homogeneousAggregateLiterals: false,
  enableOptionalTypes: true,
  limits: {
    maxAstNodes: 4_096,
    maxDepth: 128,
    maxListElements: 1_000,
    maxMapEntries: 1_000,
    maxCallArguments: 32,
  },
});
const celExpressions = new Map<string, ParseResult>();

function assertKnownFields(value: JsonRecord, allowedFields: string[], field: string): void {
  const allowed = new Set(allowedFields);
  const unknown = Object.keys(value).find((key) => !allowed.has(key));
  if (unknown !== undefined) throw new Error(field + " contains unknown field " + unknown);
}

function requiredString(value: unknown, field: string): string {
  if (typeof value !== "string" || value.trim() === "") throw new Error(field + " must be a non-empty string");
  return value;
}

function optionalString(value: unknown, field: string): string | undefined {
  if (value === undefined || value === "") return undefined;
  if (typeof value !== "string") throw new Error(field + " must be a string");
  return value;
}

function optionalStringAllowEmpty(value: unknown, field: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string") throw new Error(field + " must be a string");
  return value;
}

function stringArray(value: unknown, field: string, required: boolean): string[] {
  if (value === undefined && !required) return [];
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string" || entry === "")) {
    throw new Error(field + " must be an array of non-empty strings");
  }
  const entries = value as string[];
  if (required && entries.length === 0) throw new Error(field + " must contain at least one entry");
  if (new Set(entries).size !== entries.length) throw new Error(field + " must not contain duplicates");
  return [...entries];
}

function validateHttpsUrl(value: string, field: string): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new Error(field + " must be an absolute HTTPS URL");
  }
  if (
    url.protocol !== "https:" || url.hostname === "" || url.username !== "" || url.password !== "" ||
    url.search !== "" || url.hash !== ""
  ) {
    throw new Error(field + " must be an absolute HTTPS URL without credentials, query, or fragment");
  }
  return url;
}

function compileCelExpression(expression: string, field: string): ParseResult {
  if (expression.length > maximumCelExpressionBytes) {
    throw new Error(field + " exceeds the CEL expression size limit");
  }
  let parsed = celExpressions.get(expression);
  if (parsed === undefined) {
    try {
      parsed = celEnvironment.parse(expression);
      const result = parsed.check();
      if (!result.valid) throw result.error ?? new Error("expression failed type checking");
    } catch (error) {
      const detail = error instanceof Error ? error.message : "invalid expression";
      throw new Error(field + " is not a valid CEL expression: " + detail, { cause: error });
    }
    celExpressions.set(expression, parsed);
    if (celExpressions.size > 1_024) {
      const oldest = celExpressions.keys().next().value;
      if (oldest !== undefined) celExpressions.delete(oldest);
    }
  }
  return parsed;
}

function celExpressionUsesClaim(expression: string, claim: string): boolean {
  const parsed = compileCelExpression(expression, "CEL expression");
  const visitValue = (value: unknown): boolean => {
    if (Array.isArray(value)) return value.some(visitValue);
    return isCelAstNode(value) && visit(value);
  };
  const visit = (node: ASTNode): boolean => {
    if (node.op === "." || node.op === ".?") {
      const [operand, field] = node.args;
      if (operand.op === "id" && operand.args === "claims" && field === claim) return true;
    } else if (node.op === "[]" || node.op === "[?]") {
      const [operand, index] = node.args;
      if (operand.op === "id" && operand.args === "claims" && index.op === "value" && index.args === claim) return true;
    }
    return visitValue(node.args);
  };
  return visit(parsed.ast);
}

function isCelAstNode(value: unknown): value is ASTNode {
  return isRecord(value) && typeof value.op === "string" && Object.hasOwn(value, "args");
}

function parsePrefixedClaimMapping(value: unknown, field: string, required: boolean): PrefixedClaimMapping | undefined {
  if (value === undefined && !required) return undefined;
  if (!isRecord(value)) throw new Error(field + " must be an object");
  assertKnownFields(value, ["claim", "prefix", "expression"], field);
  const claim = optionalString(value.claim, field + ".claim");
  const prefix = optionalStringAllowEmpty(value.prefix, field + ".prefix");
  const expression = optionalString(value.expression, field + ".expression");
  if (claim !== undefined && expression !== undefined) throw new Error(field + " cannot set both claim and expression");
  if (expression !== undefined && prefix !== undefined) throw new Error(field + ".prefix cannot be set with expression");
  if (claim !== undefined && prefix === undefined) throw new Error(field + ".prefix is required when claim is set");
  if (required && claim === undefined && expression === undefined) throw new Error(field + " requires claim or expression");
  if (expression !== undefined) compileCelExpression(expression, field + ".expression");
  return {
    ...(claim === undefined ? {} : { claim }),
    ...(prefix === undefined ? {} : { prefix }),
    ...(expression === undefined ? {} : { expression }),
  };
}

function parseClaimMapping(value: unknown, field: string): ClaimMapping | undefined {
  if (value === undefined) return undefined;
  if (!isRecord(value)) throw new Error(field + " must be an object");
  assertKnownFields(value, ["claim", "expression"], field);
  const claim = optionalString(value.claim, field + ".claim");
  const expression = optionalString(value.expression, field + ".expression");
  if (claim !== undefined && expression !== undefined) throw new Error(field + " cannot set both claim and expression");
  if (expression !== undefined) compileCelExpression(expression, field + ".expression");
  return {
    ...(claim === undefined ? {} : { claim }),
    ...(expression === undefined ? {} : { expression }),
  };
}

function parseClaimValidationRules(value: unknown, field: string): ClaimValidationRule[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error(field + " must be an array");
  const seenClaims = new Set<string>();
  const seenExpressions = new Set<string>();
  return value.map((entry, index) => {
    const path = field + "[" + index + "]";
    if (!isRecord(entry)) throw new Error(path + " must be an object");
    assertKnownFields(entry, ["claim", "requiredValue", "expression", "message"], path);
    const claim = optionalString(entry.claim, path + ".claim");
    const expression = optionalString(entry.expression, path + ".expression");
    const requiredValue = optionalString(entry.requiredValue, path + ".requiredValue");
    const message = optionalString(entry.message, path + ".message");
    if ((claim === undefined) === (expression === undefined)) throw new Error(path + " must set exactly one of claim or expression");
    if (claim !== undefined) {
      if (requiredValue === undefined) throw new Error(path + ".requiredValue is required with claim");
      if (message !== undefined) throw new Error(path + ".message is only valid with expression");
      if (seenClaims.has(claim)) throw new Error(field + " contains duplicate claim " + claim);
      seenClaims.add(claim);
    } else {
      if (requiredValue !== undefined) throw new Error(path + ".requiredValue cannot be set with expression");
      if (expression === undefined) throw new Error(path + ".expression is required");
      if (seenExpressions.has(expression)) throw new Error(field + " contains a duplicate expression");
      seenExpressions.add(expression);
      compileCelExpression(expression, path + ".expression");
    }
    return {
      ...(claim === undefined ? {} : { claim }),
      ...(requiredValue === undefined ? {} : { requiredValue }),
      ...(expression === undefined ? {} : { expression }),
      ...(message === undefined ? {} : { message }),
    };
  });
}

function parseUserValidationRules(value: unknown, field: string): UserValidationRule[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error(field + " must be an array");
  const seenExpressions = new Set<string>();
  return value.map((entry, index) => {
    const path = field + "[" + index + "]";
    if (!isRecord(entry)) throw new Error(path + " must be an object");
    assertKnownFields(entry, ["expression", "message"], path);
    const expression = requiredString(entry.expression, path + ".expression");
    const message = optionalString(entry.message, path + ".message");
    if (seenExpressions.has(expression)) throw new Error(field + " contains a duplicate expression");
    seenExpressions.add(expression);
    compileCelExpression(expression, path + ".expression");
    return { expression, ...(message === undefined ? {} : { message }) };
  });
}

function validateExtraKey(key: string, field: string): void {
  const separator = key.indexOf("/");
  const domain = separator < 0 ? "" : key.slice(0, separator);
  const path = separator < 0 ? "" : key.slice(separator + 1);
  const label = "[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?";
  const domainPattern = new RegExp("^(?=.{1,253}$)" + label + "(?:\\." + label + ")*$");
  if (separator < 1 || !domainPattern.test(domain) || !/^[A-Za-z0-9._~!$&'()*+,;=:@%/-]*$/.test(path)) {
    throw new Error(field + " must be a domain-prefixed path");
  }
  if (key !== key.toLowerCase()) throw new Error(field + " must be lowercase");
  if (["kubernetes.io", "k8s.io"].some((reserved) => domain === reserved || domain.endsWith("." + reserved))) {
    throw new Error(field + " uses a domain reserved for Kubernetes");
  }
}

function parseExtraMappings(value: unknown, field: string): ExtraClaimMapping[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error(field + " must be an array");
  const seen = new Set<string>();
  return value.map((entry, index) => {
    const path = field + "[" + index + "]";
    if (!isRecord(entry)) throw new Error(path + " must be an object");
    assertKnownFields(entry, ["key", "valueExpression"], path);
    const key = requiredString(entry.key, path + ".key");
    const valueExpression = requiredString(entry.valueExpression, path + ".valueExpression");
    validateExtraKey(key, path + ".key");
    if (seen.has(key)) throw new Error(field + " contains duplicate key " + key);
    seen.add(key);
    compileCelExpression(valueExpression, path + ".valueExpression");
    return { key, valueExpression };
  });
}

function parseJwtAuthenticator(value: unknown, field: string): JwtAuthenticatorConfiguration {
  if (!isRecord(value) || !isRecord(value.issuer)) throw new Error(field + ".issuer must be an object");
  assertKnownFields(value, ["issuer", "claimValidationRules", "claimMappings", "userValidationRules"], field);
  assertKnownFields(value.issuer, ["url", "discoveryURL", "certificateAuthority", "audiences", "audienceMatchPolicy", "egressSelectorType"], field + ".issuer");
  const issuerUrl = requiredString(value.issuer.url, field + ".issuer.url");
  validateHttpsUrl(issuerUrl, field + ".issuer.url");
  const discoveryURL = optionalString(value.issuer.discoveryURL, field + ".issuer.discoveryURL");
  if (discoveryURL !== undefined) {
    validateHttpsUrl(discoveryURL, field + ".issuer.discoveryURL");
    if (issuerUrl.replace(/\/+$/, "") === discoveryURL.replace(/\/+$/, "")) {
      throw new Error(field + ".issuer.discoveryURL must differ from issuer.url");
    }
  }
  const certificateAuthority = optionalString(value.issuer.certificateAuthority, field + ".issuer.certificateAuthority");
  if (certificateAuthority !== undefined) {
    try {
      createSecureContext({ ca: certificateAuthority });
    } catch (error) {
      const detail = error instanceof Error ? error.message : "invalid certificate authority";
    throw new Error(field + ".issuer.certificateAuthority is invalid: " + detail, { cause: error });
    }
  }
  const audiences = stringArray(value.issuer.audiences, field + ".issuer.audiences", true);
  const audienceMatchPolicy = optionalString(value.issuer.audienceMatchPolicy, field + ".issuer.audienceMatchPolicy");
  if (audienceMatchPolicy !== undefined && audienceMatchPolicy !== "MatchAny") {
    throw new Error(field + ".issuer.audienceMatchPolicy must be MatchAny");
  }
  if (audiences.length > 1 && audienceMatchPolicy !== "MatchAny") {
    throw new Error(field + ".issuer.audienceMatchPolicy must be MatchAny when multiple audiences are configured");
  }
  const egressSelectorTypeValue = optionalString(value.issuer.egressSelectorType, field + ".issuer.egressSelectorType");
  if (egressSelectorTypeValue !== undefined && egressSelectorTypeValue !== "controlplane" &&
    egressSelectorTypeValue !== "cluster") {
    throw new Error(field + ".issuer.egressSelectorType must be controlplane or cluster");
  }
  const claimMappingsValue = value.claimMappings;
  if (!isRecord(claimMappingsValue)) throw new Error(field + ".claimMappings must be an object");
  assertKnownFields(claimMappingsValue, ["username", "groups", "uid", "extra"], field + ".claimMappings");
  const username = parsePrefixedClaimMapping(claimMappingsValue.username, field + ".claimMappings.username", true);
  if (username === undefined) throw new Error(field + ".claimMappings.username is required");
  const groups = parsePrefixedClaimMapping(claimMappingsValue.groups, field + ".claimMappings.groups", false);
  const uid = parseClaimMapping(claimMappingsValue.uid, field + ".claimMappings.uid");
  const extra = parseExtraMappings(claimMappingsValue.extra, field + ".claimMappings.extra");
  const claimValidationRules = parseClaimValidationRules(value.claimValidationRules, field + ".claimValidationRules");
  const userValidationRules = parseUserValidationRules(value.userValidationRules, field + ".userValidationRules");

  const emailValidationExpressions = [
    ...claimValidationRules.flatMap((rule) => rule.expression === undefined ? [] : [rule.expression]),
    ...(username.expression === undefined ? [] : [username.expression]),
    ...extra.map((mapping) => mapping.valueExpression),
  ];
  const usesEmail = username.claim === "email" ||
    (username.expression !== undefined && celExpressionUsesClaim(username.expression, "email"));
  const usesEmailVerified = emailValidationExpressions.some((expression) =>
    celExpressionUsesClaim(expression, "email_verified"),
  );
  if (usesEmail && !usesEmailVerified) {
    throw new Error(field + ".claimMappings.username must validate claims.email_verified when using claims.email");
  }

  return {
    issuer: {
      url: issuerUrl,
      ...(discoveryURL === undefined ? {} : { discoveryURL }),
      ...(certificateAuthority === undefined ? {} : { certificateAuthority }),
      audiences,
      ...(audienceMatchPolicy === undefined ? {} : { audienceMatchPolicy }),
      ...(egressSelectorTypeValue === undefined ? {} : { egressSelectorType: egressSelectorTypeValue }),
    },
    claimValidationRules,
    claimMappings: { username, ...(groups === undefined ? {} : { groups }), ...(uid === undefined ? {} : { uid }), extra },
    userValidationRules,
  };
}

function parseAuthenticationConfiguration(
  configFile: string,
  source: Buffer<ArrayBufferLike> = readFileSync(configFile),
): ParsedAuthenticationConfiguration {
  if (source.byteLength === 0 || source.byteLength > maximumConfigBytes) {
    throw new Error("authentication configuration file must contain between 1 byte and 4 MiB");
  }
  let decoded: unknown;
  try {
    decoded = parseYaml(source.toString("utf8"), { maxAliasCount: 50 });
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid YAML";
    throw new Error("could not parse authentication configuration file " + configFile + ": " + detail, { cause: error });
  }
  if (
    !isRecord(decoded) || decoded.kind !== "AuthenticationConfiguration" ||
    !["apiserver.config.k8s.io/v1", "apiserver.k8s.io/v1beta1"].includes(String(decoded.apiVersion))
  ) {
    throw new Error("authentication configuration must use apiserver.config.k8s.io/v1 or apiserver.k8s.io/v1beta1");
  }
  assertKnownFields(decoded, ["apiVersion", "kind", "jwt", "anonymous"], "authentication configuration");
  const jwtValues = decoded.jwt ?? [];
  if (!Array.isArray(jwtValues)) throw new Error("authentication configuration jwt must be an array");
  if (jwtValues.length > 64) throw new Error("authentication configuration supports at most 64 JWT issuers");
  const jwt = jwtValues.map((entry, index) => parseJwtAuthenticator(entry, "jwt[" + index + "]"));
  const issuers = new Set<string>();
  const discoveryUrls = new Set<string>();
  for (const entry of jwt) {
    if (issuers.has(entry.issuer.url)) throw new Error("authentication configuration contains duplicate issuer URL " + entry.issuer.url);
    issuers.add(entry.issuer.url);
    if (entry.issuer.discoveryURL !== undefined) {
      if (discoveryUrls.has(entry.issuer.discoveryURL)) {
        throw new Error("authentication configuration contains duplicate discovery URL " + entry.issuer.discoveryURL);
      }
      discoveryUrls.add(entry.issuer.discoveryURL);
    }
  }
  let anonymous: AnonymousConfiguration | undefined;
  if (decoded.anonymous !== undefined) {
    if (!isRecord(decoded.anonymous)) throw new Error("authentication configuration anonymous must be an object");
    assertKnownFields(decoded.anonymous, ["enabled", "conditions"], "authentication configuration anonymous");
    const enabled = decoded.anonymous.enabled ?? false;
    if (typeof enabled !== "boolean") throw new Error("authentication configuration anonymous.enabled must be a boolean");
    const conditionValues = decoded.anonymous.conditions ?? [];
    if (!Array.isArray(conditionValues)) throw new Error("authentication configuration anonymous.conditions must be an array");
    const conditions = conditionValues.map((entry, index) => {
      if (!isRecord(entry)) throw new Error("authentication configuration anonymous.conditions[" + index + "] must be an object");
      assertKnownFields(entry, ["path"], "authentication configuration anonymous.conditions[" + index + "]");
      const path = requiredString(entry.path, "authentication configuration anonymous.conditions[" + index + "].path");
      if (!path.startsWith("/")) throw new Error("authentication configuration anonymous condition paths must start with /");
      return path;
    });
    if (new Set(conditions).size !== conditions.length) throw new Error("authentication configuration anonymous conditions must be unique");
    if (!enabled && conditions.length > 0) throw new Error("authentication configuration anonymous conditions require enabled: true");
    anonymous = { enabled, conditions };
  }
  return { jwt, ...(anonymous === undefined ? {} : { anonymous }) };
}

function decodeBase64Url(value: string): Buffer | undefined {
  if (!/^[A-Za-z0-9_-]+$/.test(value) || value.length % 4 === 1) return undefined;
  const decoded = Buffer.from(value, "base64url");
  return decoded.toString("base64url") === value ? decoded : undefined;
}

function decodeJwt(token: string): ParsedJwt | undefined {
  const parts = token.split(".");
  if (parts.length !== 3) return undefined;
  const headerPart = parts[0] ?? "";
  const claimsPart = parts[1] ?? "";
  const headerBytes = decodeBase64Url(headerPart);
  const claimsBytes = decodeBase64Url(claimsPart);
  const signature = decodeBase64Url(parts[2] ?? "");
  if (headerBytes === undefined || claimsBytes === undefined || signature === undefined) return undefined;
  try {
    const headerValue: unknown = JSON.parse(headerBytes.toString("utf8"));
    const claimsValue: unknown = JSON.parse(claimsBytes.toString("utf8"));
    if (!isRecord(headerValue) || !isRecord(claimsValue)) return undefined;
    if (
      (headerValue.b64 !== undefined && headerValue.b64 !== true) ||
      headerValue.crit !== undefined ||
      (headerValue.kid !== undefined && typeof headerValue.kid !== "string")
    ) return undefined;
    return {
      header: headerValue,
      claims: claimsValue,
      signedBytes: Buffer.from(headerPart + "." + claimsPart, "ascii"),
      signature,
    };
  } catch {
    return undefined;
  }
}

function jsonCacheMaxAge(cacheControl: string | string[] | undefined): number {
  if (Array.isArray(cacheControl)) cacheControl = cacheControl.join(",");
  if (typeof cacheControl !== "string") return defaultJwksMaxAgeMs;
  const match = /(?:^|,)\s*max-age=(\d+)/i.exec(cacheControl);
  if (match === null) return defaultJwksMaxAgeMs;
  const seconds = Number(match[1]);
  if (!Number.isSafeInteger(seconds) || seconds < 0) return defaultJwksMaxAgeMs;
  return Math.min(maximumJwksMaxAgeMs, seconds * 1000);
}

async function getJson(
  url: URL,
  ca: string | undefined,
  agent: HttpsAgent | undefined,
  redirects = 0,
): Promise<JsonResponse> {
  if (url.protocol !== "https:" || url.username !== "" || url.password !== "") {
    throw new Error("OIDC discovery and JWKS URLs must use HTTPS without credentials");
  }
  if (redirects > 5) throw new Error("OIDC endpoint redirected too many times");
  return await new Promise<JsonResponse>((resolvePromise, rejectPromise) => {
    let settled = false;
    const finishError = (error: Error): void => {
      if (settled) return;
      settled = true;
      rejectPromise(error);
    };
    const request = httpsRequest({
      protocol: url.protocol,
      hostname: url.hostname,
      port: url.port === "" ? undefined : Number(url.port),
      path: url.pathname + url.search,
      method: "GET",
      headers: { accept: "application/json" },
      ...(ca === undefined ? {} : { ca }),
      ...(agent === undefined ? {} : { agent }),
      rejectUnauthorized: true,
    }, (response) => {
      const status = response.statusCode ?? 0;
      if (status >= 300 && status < 400 && typeof response.headers.location === "string") {
        response.resume();
        let next: URL;
        try {
          next = new URL(response.headers.location, url);
        } catch {
          finishError(new Error("OIDC endpoint returned an invalid redirect URL"));
          return;
        }
        settled = true;
        void getJson(next, ca, agent, redirects + 1).then(resolvePromise, rejectPromise);
        return;
      }
      if (status !== 200) {
        response.resume();
        finishError(new Error("OIDC endpoint returned HTTP " + status));
        return;
      }
      const chunks: Buffer[] = [];
      let size = 0;
      response.on("data", (chunk: Buffer | string) => {
        const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        size += bytes.byteLength;
        if (size > maximumJsonResponseBytes) {
          request.destroy(new Error("OIDC endpoint response exceeds 2 MiB"));
          return;
        }
        chunks.push(bytes);
      });
      response.once("error", finishError);
      response.once("end", () => {
        if (settled) return;
        try {
          const parsed: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
          if (!isRecord(parsed)) throw new Error("OIDC endpoint response must be a JSON object");
          settled = true;
          resolvePromise({ value: parsed, cacheMaxAgeMs: jsonCacheMaxAge(response.headers["cache-control"]) });
        } catch (error) {
          finishError(error instanceof Error ? error : new Error("OIDC endpoint returned invalid JSON"));
        }
      });
    });
    const timeout = setTimeout(() => request.destroy(new Error("OIDC endpoint request timed out")), httpTimeoutMs);
    timeout.unref();
    request.once("close", () => clearTimeout(timeout));
    request.setTimeout(httpTimeoutMs, () => request.destroy(new Error("OIDC endpoint request timed out")));
    request.once("error", finishError);
    request.end();
  });
}

async function getText(
  url: URL,
  ca: string | undefined,
  authorization: string | undefined,
  agent: HttpsAgent | undefined,
  redirects = 0,
): Promise<string> {
  if (url.protocol !== "https:" || url.username !== "" || url.password !== "") {
    throw new Error("OIDC distributed claim endpoints must use HTTPS without credentials");
  }
  if (redirects > 5) throw new Error("OIDC distributed claim endpoint redirected too many times");
  return await new Promise<string>((resolvePromise, rejectPromise) => {
    let settled = false;
    const finishError = (error: Error): void => {
      if (settled) return;
      settled = true;
      rejectPromise(error);
    };
    const request = httpsRequest({
      protocol: url.protocol,
      hostname: url.hostname,
      port: url.port === "" ? undefined : Number(url.port),
      path: url.pathname + url.search,
      method: "GET",
      headers: {
        accept: "application/jwt, text/plain",
        ...(authorization === undefined ? {} : { authorization: "Bearer " + authorization }),
      },
      ...(ca === undefined ? {} : { ca }),
      ...(agent === undefined ? {} : { agent }),
      rejectUnauthorized: true,
    }, (response) => {
      const status = response.statusCode ?? 0;
      if (status >= 300 && status < 400 && typeof response.headers.location === "string") {
        response.resume();
        let next: URL;
        try {
          next = new URL(response.headers.location, url);
        } catch {
          finishError(new Error("OIDC distributed claim endpoint returned an invalid redirect URL"));
          return;
        }
        settled = true;
        void getText(
          next,
          ca,
          next.origin === url.origin ? authorization : undefined,
          agent,
          redirects + 1,
        ).then(resolvePromise, rejectPromise);
        return;
      }
      if (status < 200 || status > 226) {
        response.resume();
        finishError(new Error("OIDC distributed claim endpoint returned HTTP " + status));
        return;
      }
      const chunks: Buffer[] = [];
      let size = 0;
      response.on("data", (chunk: Buffer | string) => {
        const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        size += bytes.byteLength;
        if (size > maximumJsonResponseBytes) {
          const error = new Error("OIDC distributed claim response exceeds 2 MiB");
          finishError(error);
          request.destroy(error);
          return;
        }
        chunks.push(bytes);
      });
      response.once("error", finishError);
      response.once("end", () => {
        if (settled) return;
        settled = true;
        resolvePromise(Buffer.concat(chunks).toString("utf8").trim());
      });
    });
    const timeout = setTimeout(() => request.destroy(new Error("OIDC distributed claim request timed out")), httpTimeoutMs);
    timeout.unref();
    request.once("close", () => clearTimeout(timeout));
    request.setTimeout(httpTimeoutMs, () => request.destroy(new Error("OIDC distributed claim request timed out")));
    request.once("error", finishError);
    request.end();
  });
}

function algorithmDigest(algorithm: JwtAlgorithm): "sha256" | "sha384" | "sha512" {
  if (algorithm.endsWith("256")) return "sha256";
  if (algorithm.endsWith("384")) return "sha384";
  return "sha512";
}

function compatibleJwk(jwk: JsonRecord, algorithm: JwtAlgorithm): boolean {
  if (jwk.use !== undefined && jwk.use !== "sig") return false;
  if (jwk.key_ops !== undefined && (!Array.isArray(jwk.key_ops) || !jwk.key_ops.includes("verify"))) return false;
  if (jwk.alg !== undefined && jwk.alg !== algorithm) return false;
  if (algorithm.startsWith("RS") || algorithm.startsWith("PS")) return jwk.kty === "RSA";
  return jwk.kty === "EC" && jwk.crv === (algorithm === "ES256" ? "P-256" : algorithm === "ES384" ? "P-384" : "P-521");
}

function verifyJwtSignature(jwt: ParsedJwt, key: VerificationKey, algorithm: JwtAlgorithm): boolean {
  try {
    if (algorithm.startsWith("PS")) {
      return verifySignature(algorithmDigest(algorithm), jwt.signedBytes, {
        key: key.key,
        padding: constants.RSA_PKCS1_PSS_PADDING,
        saltLength: constants.RSA_PSS_SALTLEN_DIGEST,
      }, jwt.signature);
    }
    if (algorithm.startsWith("ES")) {
      return verifySignature(algorithmDigest(algorithm), jwt.signedBytes, {
        key: key.key,
        dsaEncoding: "ieee-p1363",
      }, jwt.signature);
    }
    return verifySignature(algorithmDigest(algorithm), jwt.signedBytes, key.key, jwt.signature);
  } catch {
    return false;
  }
}

function claimValue(claims: JsonRecord, path: string): unknown {
  if (Object.hasOwn(claims, path)) return claims[path];
  let current: unknown = claims;
  for (const segment of path.split(".")) {
    if (!isRecord(current) || !Object.hasOwn(current, segment)) return undefined;
    current = current[segment];
  }
  return current;
}

function stringClaim(value: unknown): string | undefined {
  return typeof value === "string" && value !== "" ? value : undefined;
}

function stringValues(value: unknown): string[] | undefined {
  if (typeof value === "string") return [value];
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string")) return undefined;
  return value as string[];
}

function celValue(value: unknown): unknown {
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (Array.isArray(value)) return value.map(celValue);
  if (!isRecord(value)) return value;
  return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, celValue(entry)]));
}

function evaluateCel(expression: string, context: JsonRecord): unknown {
  const parsed = compileCelExpression(expression, "CEL expression");
  return parsed(context);
}

function validUserInfo(user: UserInfo): boolean {
  return user.username !== "" && user.groups.every((group) => typeof group === "string") &&
    (user.uid === undefined || typeof user.uid === "string") &&
    (user.extra === undefined || Object.values(user.extra).every((values) => values.every((entry) => typeof entry === "string")));
}

function anonymousConfigurationSignature(configuration: AnonymousConfiguration | undefined): string {
  return JSON.stringify(configuration === undefined
    ? null
    : { enabled: configuration.enabled, conditions: configuration.conditions });
}

class OidcIssuerAuthenticator {
  readonly issuerUrl: string;
  private readonly configuration: JwtAuthenticatorConfiguration;
  private readonly ca: string | undefined;
  private readonly discoveryUrl: URL;
  private readonly egressAgent: OidcEgressHttpsAgent | undefined;
  private readonly egressSelector: OidcEgressSelector;
  private jwksUrl: URL | undefined;
  private verificationKeys: VerificationKey[] = [];
  private jwksExpiresAt = 0;
  private forcedRefreshAt = 0;
  private refreshPromise: Promise<void> | undefined;
  private readonly distributedIssuerAuthenticators = new Map<
    string,
    { authenticator: OidcIssuerAuthenticator; initialization: Promise<void> }
  >();

  constructor(configuration: JwtAuthenticatorConfiguration, egressSelector: OidcEgressSelector) {
    this.configuration = configuration;
    this.egressSelector = egressSelector;
    this.issuerUrl = configuration.issuer.url;
    this.ca = configuration.issuer.certificateAuthority;
    const egressSelectorType = configuration.issuer.egressSelectorType;
    if (egressSelectorType !== undefined && !egressSelector.has(egressSelectorType)) {
      throw new Error("OIDC issuer " + this.issuerUrl + " selects unconfigured egress " + egressSelectorType);
    }
    this.egressAgent = egressSelectorType === undefined
      ? undefined
      : new OidcEgressHttpsAgent(egressSelector, egressSelectorType);
    this.discoveryUrl = new URL(configuration.issuer.discoveryURL ??
      this.issuerUrl.replace(/\/+$/, "") + "/.well-known/openid-configuration");
  }

  async initialize(): Promise<void> {
    const discovery = await getJson(this.discoveryUrl, this.ca, this.egressAgent);
    if (discovery.value.issuer !== this.issuerUrl) {
      throw new Error("OIDC discovery issuer does not match configured issuer " + this.issuerUrl);
    }
    const jwksUri = requiredString(discovery.value.jwks_uri, "OIDC discovery jwks_uri");
    this.jwksUrl = validateHttpsUrl(jwksUri, "OIDC discovery jwks_uri");
    await this.refreshJwks();
  }

  async authenticate(jwt: ParsedJwt, requestedAudiences?: string[]): Promise<TokenAuthenticationResult | undefined> {
    const verified = await this.verifyClaims(jwt, requestedAudiences);
    if (verified === undefined) return undefined;
    const claims = await this.resolveDistributedGroups(verified.claims);
    if (claims === undefined) return undefined;
    const user = this.mapUser(claims);
    if (user === undefined || !validUserInfo(user)) return undefined;
    return { user, audiences: verified.audiences };
  }

  close(): void {
    this.egressAgent?.destroy();
    for (const entry of this.distributedIssuerAuthenticators.values()) entry.authenticator.close();
    this.distributedIssuerAuthenticators.clear();
  }

  private async verifyClaims(
    jwt: ParsedJwt,
    requestedAudiences?: string[],
  ): Promise<{ claims: JsonRecord; audiences: string[] } | undefined> {
    const issuerMatches = jwt.claims.iss === this.issuerUrl ||
      (this.issuerUrl === "https://accounts.google.com" && jwt.claims.iss === "accounts.google.com");
    if (!issuerMatches) return undefined;
    const algorithm = jwt.header.alg;
    if (typeof algorithm !== "string" || !supportedAlgorithms.has(algorithm as JwtAlgorithm)) return undefined;
    const tokenAudiences = stringValues(jwt.claims.aud);
    if (tokenAudiences === undefined || tokenAudiences.length === 0) return undefined;
    const acceptedAudiences = this.configuration.issuer.audiences;
    const configuredMatches = [...new Set(tokenAudiences.filter((audience) => acceptedAudiences.includes(audience)))];
    if (configuredMatches.length === 0) return undefined;
    const resultAudiences = requestedAudiences === undefined
      ? configuredMatches
      : configuredMatches.filter((audience) => requestedAudiences.includes(audience));
    if (requestedAudiences !== undefined && resultAudiences.length === 0) return undefined;

    const nowSeconds = Date.now() / 1000;
    const expiresAt = jwt.claims.exp;
    const notBefore = jwt.claims.nbf;
    if (typeof expiresAt !== "number" || !Number.isFinite(expiresAt) || expiresAt <= nowSeconds) return undefined;
    if (notBefore !== undefined && (typeof notBefore !== "number" || !Number.isFinite(notBefore) || notBefore > nowSeconds)) {
      return undefined;
    }
    if (!(await this.verify(jwt, algorithm as JwtAlgorithm))) return undefined;
    return { claims: jwt.claims, audiences: resultAudiences };
  }

  private async resolveDistributedGroups(claims: JsonRecord): Promise<JsonRecord | undefined> {
    const groupClaim = this.configuration.claimMappings.groups?.claim;
    if (groupClaim === undefined || Object.hasOwn(claims, groupClaim)) return claims;
    const rawNames = claims._claim_names;
    if (rawNames === undefined) return claims;
    if (!isRecord(rawNames)) return undefined;
    const rawSources = claims._claim_sources;
    if (!isRecord(rawSources)) return undefined;
    const sourceName = rawNames[groupClaim];
    if (sourceName === undefined) return claims;
    if (typeof sourceName !== "string" || sourceName === "") return undefined;
    const rawSource = rawSources[sourceName];
    if (!isRecord(rawSource)) return undefined;
    if (rawSource.endpoint === undefined || rawSource.endpoint === "") return claims;
    if (typeof rawSource.endpoint !== "string") return undefined;
    if (rawSource.access_token !== undefined && typeof rawSource.access_token !== "string") return undefined;

    let endpoint: URL;
    try {
      endpoint = new URL(rawSource.endpoint);
    } catch {
      return undefined;
    }
    if (endpoint.protocol !== "https:" || endpoint.hostname === "" || endpoint.username !== "" ||
      endpoint.password !== "" || endpoint.hash !== "") return undefined;

    let distributedToken: ParsedJwt | undefined;
    try {
      distributedToken = decodeJwt(await getText(
        endpoint,
        this.ca,
        typeof rawSource.access_token === "string" && rawSource.access_token !== ""
          ? rawSource.access_token
          : undefined,
        this.egressAgent,
      ));
    } catch {
      return undefined;
    }
    if (distributedToken === undefined || typeof distributedToken.claims.iss !== "string") return undefined;

    let distributedIssuer = distributedToken.claims.iss;
    if (distributedIssuer === "accounts.google.com") distributedIssuer = "https://accounts.google.com";
    try {
      validateHttpsUrl(distributedIssuer, "distributed claim issuer");
    } catch {
      return undefined;
    }
    const distributedAuthenticator = await this.distributedAuthenticator(distributedIssuer);
    if (distributedAuthenticator === undefined) return undefined;
    const verified = await distributedAuthenticator.verifyClaims(distributedToken);
    if (verified === undefined || !Object.hasOwn(verified.claims, groupClaim)) return undefined;
    return { ...claims, [groupClaim]: verified.claims[groupClaim] };
  }

  private async distributedAuthenticator(issuer: string): Promise<OidcIssuerAuthenticator | undefined> {
    if (issuer === this.issuerUrl) return this;
    let entry = this.distributedIssuerAuthenticators.get(issuer);
    if (entry === undefined) {
      const configuration = structuredClone(this.configuration);
      configuration.issuer.url = issuer;
      delete configuration.issuer.discoveryURL;
      const authenticator = new OidcIssuerAuthenticator(configuration, this.egressSelector);
      entry = { authenticator, initialization: authenticator.initialize() };
      this.distributedIssuerAuthenticators.set(issuer, entry);
    }
    try {
      await entry.initialization;
      return entry.authenticator;
    } catch {
      if (this.distributedIssuerAuthenticators.get(issuer) === entry) {
        this.distributedIssuerAuthenticators.delete(issuer);
      }
      return undefined;
    }
  }

  private async verify(jwt: ParsedJwt, algorithm: JwtAlgorithm): Promise<boolean> {
    if (Date.now() >= this.jwksExpiresAt) {
      try {
        await this.refreshJwks();
      } catch {
        if (this.verificationKeys.length === 0) return false;
      }
    }
    const kid = typeof jwt.header.kid === "string" ? jwt.header.kid : undefined;
    let keys = this.verificationKeys.filter(({ jwk }) =>
      (kid === undefined || jwk.kid === kid) && compatibleJwk(jwk, algorithm),
    );
    if (keys.length === 0 && kid !== undefined && Date.now() - this.forcedRefreshAt >= 5_000) {
      this.forcedRefreshAt = Date.now();
      try {
        await this.refreshJwks(true);
      } catch {
        return false;
      }
      keys = this.verificationKeys.filter(({ jwk }) => jwk.kid === kid && compatibleJwk(jwk, algorithm));
    }
    return keys.some((key) => verifyJwtSignature(jwt, key, algorithm));
  }

  private async refreshJwks(force = false): Promise<void> {
    if (!force && this.refreshPromise !== undefined) return this.refreshPromise;
    if (!force && Date.now() < this.jwksExpiresAt) return;
    const operation = (async () => {
      if (this.jwksUrl === undefined) throw new Error("OIDC JWKS URL is unavailable before discovery");
      const response = await getJson(this.jwksUrl, this.ca, this.egressAgent);
      if (!Array.isArray(response.value.keys)) throw new Error("OIDC JWKS response must contain a keys array");
      const keys: VerificationKey[] = [];
      for (const candidate of response.value.keys) {
        if (!isRecord(candidate)) continue;
        if (["d", "dp", "dq", "p", "q", "qi", "k"].some((field) => Object.hasOwn(candidate, field))) continue;
        try {
          const publicKey = createPublicKey({
            key: candidate as unknown as import("node:crypto").JsonWebKeyInput["key"],
            format: "jwk",
          });
          if (publicKey.type !== "public") continue;
          keys.push({ jwk: candidate, key: publicKey });
        } catch {
          continue;
        }
      }
      if (keys.length === 0) throw new Error("OIDC JWKS response contains no usable public signing keys");
      this.verificationKeys = keys;
      this.jwksExpiresAt = Date.now() + response.cacheMaxAgeMs;
    })();
    if (!force) this.refreshPromise = operation;
    try {
      await operation;
    } finally {
      if (this.refreshPromise === operation) this.refreshPromise = undefined;
    }
  }

  private mapUser(claims: JsonRecord): UserInfo | undefined {
    const celClaims = celValue(claims);
    for (const rule of this.configuration.claimValidationRules) {
      if (rule.claim !== undefined) {
        const value = claimValue(claims, rule.claim);
        if (typeof value !== "string" || value !== rule.requiredValue) return undefined;
      } else if (rule.expression !== undefined) {
        let result: unknown;
        try {
          result = evaluateCel(rule.expression, { claims: celClaims });
        } catch {
          return undefined;
        }
        if (result !== true) return undefined;
      }
    }

    const usernameMapping = this.configuration.claimMappings.username;
    let username: string | undefined;
    if (usernameMapping.expression !== undefined) {
      try {
        const value: unknown = evaluateCel(usernameMapping.expression, { claims: celClaims });
        username = stringClaim(value);
      } catch {
        return undefined;
      }
    } else if (usernameMapping.claim !== undefined) {
      const value = claimValue(claims, usernameMapping.claim);
      if (typeof value !== "string" || value === "") return undefined;
      if (usernameMapping.claim === "email" && claims.email_verified !== true) return undefined;
      username = (usernameMapping.prefix ?? "") + value;
    }
    if (username === undefined || username === "") return undefined;

    const groups: string[] = [];
    const groupsMapping = this.configuration.claimMappings.groups;
    if (groupsMapping?.expression !== undefined) {
      let value: unknown;
      try {
        value = evaluateCel(groupsMapping.expression, { claims: celClaims });
      } catch {
        return undefined;
      }
      const values = stringValues(value);
      if (values === undefined) return undefined;
      groups.push(...values);
    } else if (groupsMapping?.claim !== undefined) {
      const values = stringValues(claimValue(claims, groupsMapping.claim));
      if (values === undefined) return undefined;
      groups.push(...values.map((value) => (groupsMapping.prefix ?? "") + value));
    }

    let uid: string | undefined;
    const uidMapping = this.configuration.claimMappings.uid;
    if (uidMapping?.expression !== undefined) {
      try {
        const value: unknown = evaluateCel(uidMapping.expression, { claims: celClaims });
        if (typeof value !== "string") return undefined;
        uid = value === "" ? undefined : value;
      } catch {
        return undefined;
      }
    } else if (uidMapping?.claim !== undefined) {
      const value = claimValue(claims, uidMapping.claim);
      if (typeof value !== "string") return undefined;
      uid = value === "" ? undefined : value;
    }

    const extra: Record<string, string[]> = {};
    for (const mapping of this.configuration.claimMappings.extra) {
      let value: unknown;
      try {
        value = evaluateCel(mapping.valueExpression, { claims: celClaims });
      } catch {
        return undefined;
      }
      const values = stringValues(value);
      if (values === undefined) return undefined;
      extra[mapping.key] = values;
    }

    const user: UserInfo = {
      username,
      ...(uid === undefined ? {} : { uid }),
      groups: [...new Set([...groups, "system:authenticated"])],
      ...(Object.keys(extra).length === 0 ? {} : { extra }),
    };
    for (const rule of this.configuration.userValidationRules) {
      let result: unknown;
      try {
        result = evaluateCel(rule.expression, { user });
      } catch {
        return undefined;
      }
      if (result !== true) return undefined;
    }
    return user;
  }
}

function statsSignature(stats: Stats): string {
  return [stats.ino, stats.size, stats.mtimeMs, stats.ctimeMs].join(":");
}

export interface StructuredJwtAuthenticatorOptions {
  configFile: string;
  serviceAccountIssuers?: string[];
  egressSelectorConfigFile?: string;
}

export class StructuredJwtAuthenticator {
  readonly configFile: string;
  private configuration: ParsedAuthenticationConfiguration;
  private providers: OidcIssuerAuthenticator[];
  private serviceAccountIssuers: Set<string>;
  private configSignature: string;
  private readonly initialAnonymousSignature: string;
  private readonly egressSelector: OidcEgressSelector;
  private reloadPromise: Promise<void> | undefined;
  private reloadRetryTimer: ReturnType<typeof setTimeout> | undefined;
  private reloadRetryDelayMs = 5_000;
  private watching = false;
  private closed = false;

  constructor(options: StructuredJwtAuthenticatorOptions) {
    this.configFile = options.configFile;
    this.serviceAccountIssuers = new Set(options.serviceAccountIssuers ?? []);
    if (options.egressSelectorConfigFile !== undefined && options.egressSelectorConfigFile.length === 0) {
      throw new Error("egress selector configuration file path must not be empty");
    }
    this.egressSelector = new OidcEgressSelector(options.egressSelectorConfigFile);
    const source = readFileSync(this.configFile);
    this.configuration = parseAuthenticationConfiguration(this.configFile, source);
    this.assertIssuerUniqueness(this.configuration);
    this.providers = this.configuration.jwt.map((entry) => new OidcIssuerAuthenticator(entry, this.egressSelector));
    this.configSignature = createHash("sha256").update(source).digest("hex");
    this.initialAnonymousSignature = anonymousConfigurationSignature(this.configuration.anonymous);
  }

  get anonymousConfiguration(): AnonymousConfiguration | undefined {
    return this.configuration.anonymous === undefined ? undefined : structuredClone(this.configuration.anonymous);
  }

  async initialize(): Promise<void> {
    if (!this.watching && !this.closed) {
      watchFile(this.configFile, { interval: 1_000, persistent: false }, (current, previous) => {
        if (statsSignature(current) !== statsSignature(previous)) void this.reload();
      });
      this.watching = true;
    }
    try {
      await Promise.all(this.providers.map((provider) => provider.initialize()));
    } catch (error) {
      this.close();
      throw error;
    }
  }

  async authenticate(token: string, requestedAudiences?: string[]): Promise<TokenAuthenticationResult | undefined> {
    const jwt = decodeJwt(token);
    if (jwt === undefined || typeof jwt.claims.iss !== "string") return undefined;
    const provider = this.providers.find((candidate) => candidate.issuerUrl === jwt.claims.iss);
    if (provider === undefined) return undefined;
    return await provider.authenticate(jwt, requestedAudiences);
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    if (this.watching) unwatchFile(this.configFile);
    this.watching = false;
    if (this.reloadRetryTimer !== undefined) clearTimeout(this.reloadRetryTimer);
    this.reloadRetryTimer = undefined;
    for (const provider of this.providers) provider.close();
    this.egressSelector.close();
  }

  private assertIssuerUniqueness(configuration: ParsedAuthenticationConfiguration): void {
    for (const entry of configuration.jwt) {
      if (this.serviceAccountIssuers.has(entry.issuer.url)) {
        throw new Error("JWT issuer " + entry.issuer.url + " is already configured as a ServiceAccount issuer");
      }
    }
  }

  private reload(): Promise<void> {
    if (this.closed) return Promise.resolve();
    if (this.reloadPromise !== undefined) return this.reloadPromise;
    const operation = (async () => {
      let retryOnFailure = false;
      let source: Buffer;
      try {
        source = readFileSync(this.configFile);
      } catch (error) {
        const detail = error instanceof Error ? error.message : "unable to read the configuration file";
        console.error("Kubernetes authentication configuration reload failed", detail);
        this.scheduleReloadRetry();
        return;
      }
      const signature = createHash("sha256").update(source).digest("hex");
      if (signature === this.configSignature) return;
      this.clearReloadRetry();
      let nextProviders: OidcIssuerAuthenticator[] = [];
      try {
        const nextConfiguration = parseAuthenticationConfiguration(this.configFile, source);
        if (anonymousConfigurationSignature(nextConfiguration.anonymous) !== this.initialAnonymousSignature) {
          throw new Error("anonymous authentication settings cannot change while the server is running");
        }
        this.assertIssuerUniqueness(nextConfiguration);
        nextProviders = nextConfiguration.jwt.map((entry) => new OidcIssuerAuthenticator(entry, this.egressSelector));
        retryOnFailure = true;
        await Promise.all(nextProviders.map((provider) => provider.initialize()));
        if (this.closed) {
          for (const provider of nextProviders) provider.close();
          return;
        }
        const previousProviders = this.providers;
        this.configuration = nextConfiguration;
        this.providers = nextProviders;
        for (const provider of previousProviders) provider.close();
        this.configSignature = signature;
        this.clearReloadRetry();
      } catch (error) {
        for (const provider of nextProviders) provider.close();
        const detail = error instanceof Error ? error.message : "unknown configuration error";
        console.error("Kubernetes authentication configuration reload failed", detail);
        if (retryOnFailure) this.scheduleReloadRetry();
      }
    })();
    this.reloadPromise = operation;
    return operation.catch((error: unknown) => {
      const detail = error instanceof Error ? error.message : "unknown configuration error";
      console.error("Kubernetes authentication configuration reload failed", detail);
    }).finally(() => {
      if (this.reloadPromise === operation) this.reloadPromise = undefined;
    });
  }

  private scheduleReloadRetry(): void {
    if (this.closed || this.reloadRetryTimer !== undefined) return;
    const delayMs = this.reloadRetryDelayMs;
    this.reloadRetryDelayMs = Math.min(delayMs * 2, 60_000);
    const timer = setTimeout(() => {
      this.reloadRetryTimer = undefined;
      void this.reload();
    }, delayMs);
    timer.unref();
    this.reloadRetryTimer = timer;
  }

  private clearReloadRetry(): void {
    if (this.reloadRetryTimer !== undefined) clearTimeout(this.reloadRetryTimer);
    this.reloadRetryTimer = undefined;
    this.reloadRetryDelayMs = 5_000;
  }
}
