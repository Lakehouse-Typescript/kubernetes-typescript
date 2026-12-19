import { timingSafeEqual } from "node:crypto";
import { readFileSync } from "node:fs";
import type { IncomingMessage } from "node:http";
import { TLSSocket } from "node:tls";
import { ApiError } from "../api/errors.js";
import { RequestHeaderAuthenticator, type RequestHeaderAuthenticationOptions } from "./request-header.js";
import {
  certificateBundlesOverlap,
  certificateChainTrustedBy,
  readCertificateAuthorityBundle,
  type CertificateAuthorityBundle,
} from "./x509-trust.js";

export interface UserInfo {
  username: string;
  uid?: string;
  groups: string[];
  extra?: Record<string, string[]>;
}

export interface TokenAuthenticationResult {
  user: UserInfo;
  audiences: string[];
}

export interface StructuredJwtAuthenticatorLike {
  anonymousConfiguration: { enabled: boolean; conditions: string[] } | undefined;
  initialize(): Promise<void>;
  authenticate(token: string, requestedAudiences?: string[]): Promise<TokenAuthenticationResult | undefined>;
  close(): void;
}

interface TokenUser extends UserInfo {
  token: string;
}

function parseCsv(source: string): string[][] {
  const rows: string[][] = [];
  let row: string[] = [];
  let field = "";
  let quoted = false;
  for (let index = 0; index < source.length; index += 1) {
    const character = source[index];
    if (character === '"') {
      if (quoted && source[index + 1] === '"') {
        field += '"';
        index += 1;
      } else {
        quoted = !quoted;
      }
    } else if (character === "," && !quoted) {
      row.push(field);
      field = "";
    } else if ((character === "\n" || character === "\r") && !quoted) {
      if (character === "\r" && source[index + 1] === "\n") index += 1;
      row.push(field);
      if (row.some((value) => value !== "")) rows.push(row);
      row = [];
      field = "";
    } else if (character !== undefined) {
      field += character;
    }
  }
  if (quoted) throw new Error("token authentication file contains an unterminated quoted field");
  row.push(field);
  if (row.some((value) => value !== "")) rows.push(row);
  return rows;
}

function tokenMatches(expected: string, actual: string): boolean {
  const expectedBytes = Buffer.from(expected);
  const actualBytes = Buffer.from(actual);
  return expectedBytes.length === actualBytes.length && timingSafeEqual(expectedBytes, actualBytes);
}

function subjectValues(value: string | string[] | undefined): string[] {
  if (typeof value === "string") return [value];
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

export interface AuthenticatorOptions {
  bootstrapToken?: string;
  tokenAuthFile?: string;
  clientCaFile?: string;
  requestHeader?: RequestHeaderAuthenticationOptions;
  apiAudiences?: string[];
  serviceAccountTokenAuthenticator?: (token: string, audiences?: string[]) => Promise<TokenAuthenticationResult | undefined>;
  tokenWebhookAuthenticator?: (token: string, audiences?: string[]) => Promise<TokenAuthenticationResult | undefined>;
  structuredJwtAuthenticator?: StructuredJwtAuthenticatorLike;
}

export class RequestAuthenticator {
  private readonly bootstrapToken: string | undefined;
  private readonly apiAudiences: string[];
  private readonly serviceAccountTokenAuthenticator:
    ((token: string, audiences?: string[]) => Promise<TokenAuthenticationResult | undefined>) | undefined;
  private readonly tokenWebhookAuthenticator:
    ((token: string, audiences?: string[]) => Promise<TokenAuthenticationResult | undefined>) | undefined;
  private readonly structuredJwtAuthenticator: StructuredJwtAuthenticatorLike | undefined;
  private clientCaBundle: CertificateAuthorityBundle | undefined;
  private readonly requestHeaderAuthenticator: RequestHeaderAuthenticator | undefined;
  private readonly tokenUsers = new Map<string, TokenUser>();

  constructor(options: AuthenticatorOptions = {}) {
    this.bootstrapToken = options.bootstrapToken;
    this.apiAudiences = [...new Set(options.apiAudiences ?? [])];
    this.serviceAccountTokenAuthenticator = options.serviceAccountTokenAuthenticator;
    this.tokenWebhookAuthenticator = options.tokenWebhookAuthenticator;
    this.structuredJwtAuthenticator = options.structuredJwtAuthenticator;
    this.clientCaBundle = options.clientCaFile === undefined
      ? undefined
      : readCertificateAuthorityBundle(options.clientCaFile, "client CA");
    this.requestHeaderAuthenticator = options.requestHeader === undefined
      ? undefined
      : new RequestHeaderAuthenticator(options.requestHeader);
    if (
      this.clientCaBundle !== undefined &&
      this.requestHeaderAuthenticator !== undefined &&
      this.requestHeaderAuthenticator.allowedNames.length === 0 &&
      certificateBundlesOverlap(this.clientCaBundle, this.requestHeaderAuthenticator.caBundle)
    ) {
      throw new Error("client and request-header CA bundles overlap; request-header allowed names must be configured");
    }
    if (this.bootstrapToken === "") throw new Error("the bootstrap bearer token must not be empty");
    if (options.tokenAuthFile === undefined) return;
    const rows = parseCsv(readFileSync(options.tokenAuthFile, "utf8"));
    for (const [index, row] of rows.entries()) {
      const [token, username, uid, ...groups] = row;
      if (row.length < 3 || token === undefined || token === "" || username === undefined || username === "") {
        throw new Error("token authentication file row " + (index + 1) + " must contain token, username, and uid columns");
      }
      if (this.tokenUsers.has(token)) throw new Error("token authentication file contains a duplicate token");
      this.tokenUsers.set(token, {
        token,
        username,
        ...(uid === undefined || uid === "" ? {} : { uid }),
        groups: [...new Set(groups.filter((group) => group !== ""))],
      });
    }
  }

  validateCertificateAuthorities(
    client: CertificateAuthorityBundle | undefined,
    requestHeader: CertificateAuthorityBundle | undefined,
  ): void {
    if ((client === undefined) !== (this.clientCaBundle === undefined) ||
        (requestHeader === undefined) !== (this.requestHeaderAuthenticator === undefined)) {
      throw new Error("certificate authority reload must preserve configured authentication methods");
    }
    if (client !== undefined && requestHeader !== undefined &&
        this.requestHeaderAuthenticator?.allowedNames.length === 0 &&
        certificateBundlesOverlap(client, requestHeader)) {
      throw new Error("client and request-header CA bundles overlap; request-header allowed names must be configured");
    }
  }

  setCertificateAuthorities(
    client: CertificateAuthorityBundle | undefined,
    requestHeader: CertificateAuthorityBundle | undefined,
  ): void {
    this.validateCertificateAuthorities(client, requestHeader);
    this.clientCaBundle = client;
    if (this.requestHeaderAuthenticator !== undefined && requestHeader !== undefined) {
      this.requestHeaderAuthenticator.caBundle = requestHeader;
    }
  }

  async authenticate(request: IncomingMessage): Promise<UserInfo> {
    const header = request.headers.authorization;
    const requestHeaderIdentity = this.requestHeaderAuthenticator?.identityFromRequest(request);
    this.requestHeaderAuthenticator?.clearAuthenticationHeaders(request);
    if (typeof header === "string" && header.startsWith("Bearer ")) {
      const token = header.slice("Bearer ".length);
      const result = await this.authenticateBearerToken(token);
      if (result !== undefined) return result.user;
      throw new ApiError("Unauthorized", "the bearer token is not recognized");
    }

    if (request.socket instanceof TLSSocket) {
      const certificate = request.socket.getPeerCertificate();
      const hasCertificate = certificate.raw !== undefined && certificate.raw.length > 0;
      if (hasCertificate && !request.socket.authorized) {
        throw new ApiError("Unauthorized", "the client certificate is not trusted");
      }
      if (hasCertificate && request.socket.authorized) {
        if (requestHeaderIdentity !== undefined) {
          const proxyUser = this.requestHeaderAuthenticator?.authenticate(request, requestHeaderIdentity);
          if (proxyUser !== undefined) return proxyUser;
        }
        if (
          this.clientCaBundle !== undefined &&
          certificateChainTrustedBy(request.socket, this.clientCaBundle)
        ) {
          const commonName = subjectValues(certificate.subject?.CN)[0];
          if (commonName === undefined || commonName === "") {
            throw new ApiError("Unauthorized", "the client certificate must identify a common name");
          }
          return {
            username: commonName,
            groups: [...new Set([...subjectValues(certificate.subject?.O), "system:authenticated"])],
          };
        }
      }
    }

    const anonymous = this.structuredJwtAuthenticator?.anonymousConfiguration;
    if (anonymous !== undefined) {
      let path: string;
      try {
        path = decodeURIComponent(new URL(request.url ?? "/", "http://localhost").pathname);
      } catch {
        throw new ApiError("Unauthorized", "the request path cannot be authenticated anonymously");
      }
      const allowed = anonymous.enabled && (
        anonymous.conditions.length === 0 || anonymous.conditions.some((condition) => condition === path)
      );
      if (!allowed) throw new ApiError("Unauthorized", "anonymous authentication is disabled for this request");
    }

    return { username: "system:anonymous", groups: ["system:unauthenticated"] };
  }

  async initialize(): Promise<void> {
    await this.structuredJwtAuthenticator?.initialize();
  }

  close(): void {
    this.structuredJwtAuthenticator?.close();
  }

  async authenticateBearerToken(
    token: string,
    requestedAudiences?: string[],
  ): Promise<TokenAuthenticationResult | undefined> {
    if (token === "") return undefined;
    if (this.bootstrapToken !== undefined && tokenMatches(this.bootstrapToken, token)) {
      return this.staticTokenResult({
        username: "kubernetes-admin",
        groups: ["system:authenticated", "system:masters"],
      }, requestedAudiences);
    }
    const tokenUser = this.tokenUsers.get(token);
    if (tokenUser !== undefined) {
      return this.staticTokenResult({
        username: tokenUser.username,
        ...(tokenUser.uid === undefined ? {} : { uid: tokenUser.uid }),
        groups: [...new Set([...tokenUser.groups, "system:authenticated"])],
      }, requestedAudiences);
    }
    const serviceAccountResult = await this.serviceAccountTokenAuthenticator?.(token, requestedAudiences);
    if (serviceAccountResult !== undefined) return serviceAccountResult;
    const structuredJwtResult = await this.structuredJwtAuthenticator?.authenticate(token, requestedAudiences);
    if (structuredJwtResult !== undefined) return structuredJwtResult;
    return this.tokenWebhookAuthenticator?.(token, requestedAudiences);
  }

  private staticTokenResult(user: UserInfo, requestedAudiences?: string[]): TokenAuthenticationResult | undefined {
    if (requestedAudiences === undefined) return { user, audiences: [...this.apiAudiences] };
    const audiences = this.apiAudiences.filter((audience) => requestedAudiences.includes(audience));
    if (requestedAudiences.length > 0 && audiences.length === 0) return undefined;
    return { user, audiences };
  }
}
