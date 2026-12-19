import type { IncomingMessage } from "node:http";
import { TLSSocket } from "node:tls";
import type { UserInfo } from "./authentication.js";
import { certificateChainTrustedBy, readCertificateAuthorityBundle, type CertificateAuthorityBundle } from "./x509-trust.js";

export interface RequestHeaderAuthenticationOptions {
  clientCaFile: string;
  allowedNames?: string[];
  usernameHeaders?: string[];
  uidHeaders?: string[];
  groupHeaders?: string[];
  extraHeaderPrefixes?: string[];
}

interface RequestHeaderIdentity {
  username: string;
  uid?: string;
  groups: string[];
  extra: Record<string, string[]>;
}

type HeaderEntry = [name: string, value: string];

function normalizeHeaderNames(name: string, values: string[] | undefined, defaults: string[]): string[] {
  const configured = values ?? defaults;
  const normalized = configured.map((value) => value.trim().toLowerCase());
  if (normalized.some((value) => value.length === 0)) {
    throw new Error("request-header " + name + " must not contain an empty value");
  }
  return normalized;
}

function headerEntries(request: IncomingMessage): HeaderEntry[] {
  const entries: HeaderEntry[] = [];
  for (let index = 0; index < request.rawHeaders.length; index += 2) {
    const name = request.rawHeaders[index];
    const value = request.rawHeaders[index + 1];
    if (name !== undefined && value !== undefined) entries.push([name.toLowerCase(), value]);
  }
  if (entries.length > 0) return entries;

  for (const [name, rawValue] of Object.entries(request.headers)) {
    const values = Array.isArray(rawValue) ? rawValue : rawValue === undefined ? [] : [rawValue];
    for (const value of values) entries.push([name.toLowerCase(), value]);
  }
  return entries;
}

function headerValues(request: IncomingMessage, name: string): string[] {
  return headerEntries(request).filter(([headerName]) => headerName === name).map(([, value]) => value);
}

function unescapeExtraKey(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function subjectCommonName(socket: TLSSocket): string | undefined {
  const commonName = socket.getPeerCertificate().subject?.CN;
  if (typeof commonName === "string") return commonName;
  return Array.isArray(commonName) ? commonName[0] : undefined;
}

export class RequestHeaderAuthenticator {
  readonly caFile: string;
  readonly allowedNames: string[];
  caBundle: CertificateAuthorityBundle;
  private readonly usernameHeaders: string[];
  private readonly uidHeaders: string[];
  private readonly groupHeaders: string[];
  private readonly extraHeaderPrefixes: string[];

  constructor(options: RequestHeaderAuthenticationOptions) {
    if (options.clientCaFile.length === 0) throw new Error("request-header client CA file path must not be empty");
    this.caFile = options.clientCaFile;
    this.caBundle = readCertificateAuthorityBundle(options.clientCaFile, "request-header client CA");
    this.allowedNames = [...(options.allowedNames ?? [])];
    if (this.allowedNames.some((name) => name.trim().length === 0)) {
      throw new Error("request-header allowed names must not contain an empty value");
    }
    this.usernameHeaders = normalizeHeaderNames("username headers", options.usernameHeaders, ["x-remote-user"]);
    this.uidHeaders = normalizeHeaderNames("UID headers", options.uidHeaders, []);
    this.groupHeaders = normalizeHeaderNames("group headers", options.groupHeaders, ["x-remote-group"]);
    this.extraHeaderPrefixes = normalizeHeaderNames("extra header prefixes", options.extraHeaderPrefixes, ["x-remote-extra-"]);
    if (this.uidHeaders.length > 0 && !this.uidHeaders.includes("x-remote-uid")) {
      throw new Error("request-header UID headers must include x-remote-uid");
    }
  }

  identityFromRequest(request: IncomingMessage): RequestHeaderIdentity | undefined {
    let username: string | undefined;
    for (const header of this.usernameHeaders) {
      const value = headerValues(request, header)[0];
      if (value !== undefined && value.length > 0) {
        username = value;
        break;
      }
    }
    if (username === undefined) return undefined;

    let uid: string | undefined;
    for (const header of this.uidHeaders) {
      const value = headerValues(request, header)[0];
      if (value !== undefined && value.length > 0) {
        uid = value;
        break;
      }
    }

    const groups: string[] = [];
    for (const header of this.groupHeaders) {
      groups.push(...headerValues(request, header).filter((value) => value.length > 0));
    }

    const extra: Record<string, string[]> = {};
    const entries = headerEntries(request);
    for (const prefix of this.extraHeaderPrefixes) {
      for (const [headerName, value] of entries) {
        if (!headerName.startsWith(prefix)) continue;
        const key = unescapeExtraKey(headerName.slice(prefix.length).toLowerCase());
        (extra[key] ??= []).push(value);
      }
    }

    return {
      username,
      ...(uid === undefined ? {} : { uid }),
      groups,
      extra,
    };
  }

  authenticate(request: IncomingMessage, identity: RequestHeaderIdentity): UserInfo | undefined {
    if (!(request.socket instanceof TLSSocket) || !request.socket.authorized) return undefined;
    const certificate = request.socket.getPeerCertificate();
    if (!Buffer.isBuffer(certificate.raw) || certificate.raw.length === 0) return undefined;
    if (this.allowedNames.length > 0) {
      const commonName = subjectCommonName(request.socket);
      if (commonName === undefined || !this.allowedNames.includes(commonName)) return undefined;
    }
    if (!certificateChainTrustedBy(request.socket, this.caBundle)) return undefined;

    return {
      username: identity.username,
      ...(identity.uid === undefined ? {} : { uid: identity.uid }),
      groups: [...new Set([...identity.groups, "system:authenticated"])],
      extra: identity.extra,
    };
  }

  clearAuthenticationHeaders(request: IncomingMessage): void {
    const names = new Set([
      ...this.usernameHeaders,
      ...this.uidHeaders,
      ...this.groupHeaders,
    ]);
    const isAuthenticationHeader = (name: string): boolean => {
      const lowerName = name.toLowerCase();
      return names.has(lowerName) || this.extraHeaderPrefixes.some((prefix) => lowerName.startsWith(prefix));
    };

    for (const name of Object.keys(request.headers)) {
      if (isAuthenticationHeader(name)) delete request.headers[name];
    }
    for (const name of Object.keys(request.headersDistinct)) {
      if (isAuthenticationHeader(name)) delete request.headersDistinct[name];
    }
    for (let index = request.rawHeaders.length - 2; index >= 0; index -= 2) {
      const name = request.rawHeaders[index];
      if (name !== undefined && isAuthenticationHeader(name)) request.rawHeaders.splice(index, 2);
    }
  }
}
