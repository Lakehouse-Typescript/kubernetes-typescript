import { isIP } from "node:net";
import type { Environment } from "@marcbachmann/cel-js";

function validEscapes(value: string): boolean { return !/%(?![0-9a-fA-F]{2})/.test(value); }

function decode(value: string, query = false): string {
  const source = query ? value.replaceAll("+", " ") : value;
  return source.replace(/(?:%[0-9a-fA-F]{2})+/g, (encoded) =>
    Buffer.from(encoded.replaceAll("%", ""), "hex").toString("utf8"));
}

function validHostPart(value: string, zone = false): boolean {
  if (!validEscapes(value)) return false;
  const allowed = /^[a-zA-Z0-9\-_.~!$&'()*+,;=:[\]<>"%]*$/;
  if ([...value].some((c) => c.charCodeAt(0) < 128 && !allowed.test(c))) return false;
  for (const escape of value.match(/%[0-9a-fA-F]{2}/g) ?? []) {
    const byte = Number.parseInt(escape.slice(1), 16);
    if (!zone && byte < 128 && byte !== 37) return false;
    if (zone && byte < 128 && byte !== 37 && byte !== 32 && !allowed.test(String.fromCharCode(byte))) return false;
  }
  return true;
}

function parseHost(raw: string, scheme: string): string | undefined {
  if (raw.startsWith("[")) {
    const close = raw.lastIndexOf("]");
    if (close < 0 || raw.slice(1).includes("[") || !/^(?::\d*)?$/.test(raw.slice(close + 1))) return undefined;
    const literal = raw.slice(1, close);
    const zoneIndex = literal.indexOf("%25");
    if (!validHostPart(zoneIndex < 0 ? literal : literal.slice(0, zoneIndex)) ||
      (zoneIndex >= 0 && !validHostPart(literal.slice(zoneIndex), true))) return undefined;
    const address = decode(literal);
    const zone = address.indexOf("%");
    if (isIP(zone < 0 ? address : address.slice(0, zone)) !== 6 || zone === address.length - 1) return undefined;
    return "[" + address + "]" + raw.slice(close + 1);
  }
  if (raw.includes("[")) return undefined;
  const colon = raw.lastIndexOf(":");
  if (colon >= 0) {
    const first = raw.indexOf(":");
    if ((scheme === "http" || scheme === "https") && first !== colon) return undefined;
    if (!/^:\d*$/.test(raw.slice(colon))) return undefined;
  }
  return validHostPart(raw) ? decode(raw) : undefined;
}

function requestURL(value: string, fragment = false): KubernetesURL | undefined {
  if ([...value].some((character) => character.charCodeAt(0) < 32 || character.charCodeAt(0) === 127) || value === "") return undefined;
  let input = value;
  let fragmentPart = "";
  if (fragment) {
    const hash = input.indexOf("#");
    if (hash >= 0) {
      fragmentPart = input.slice(hash + 1);
      input = input.slice(0, hash);
      if (!validEscapes(fragmentPart)) return undefined;
    }
  }
  if (input === "*") return new KubernetesURL("", "", "*", "", "*");
  const schemeMatch = /^([a-zA-Z][a-zA-Z0-9+.-]*):/.exec(input);
  const scheme = schemeMatch?.[1]?.toLowerCase() ?? "";
  if (schemeMatch !== null) input = input.slice(schemeMatch[0].length);
  else if (input.startsWith(":")) return undefined;
  const question = input.indexOf("?");
  const query = question < 0 ? "" : input.slice(question + 1);
  const forceQuery = question >= 0;
  if (question >= 0) input = input.slice(0, question);
  let host = "";
  let user: [string, string | null] | null = null;
  let path = input;
  let authority = false;
  if (!input.startsWith("/")) {
    if (scheme === "") return undefined;
    path = "";
  } else {
    if (input.startsWith("//") && (scheme !== "" || (fragment && !input.startsWith("///")))) {
      authority = true;
      const slash = input.indexOf("/", 2);
      let rawAuthority = slash < 0 ? input.slice(2) : input.slice(2, slash);
      path = slash < 0 ? "" : input.slice(slash);
      const at = rawAuthority.lastIndexOf("@");
      if (at >= 0) {
        const rawUser = rawAuthority.slice(0, at);
        if (!/^[a-zA-Z0-9\-._~:!$&'()*+,;=%@]*$/.test(rawUser) || !validEscapes(rawUser)) return undefined;
        const colon = rawUser.indexOf(":");
        user = [decode(colon < 0 ? rawUser : rawUser.slice(0, colon)), colon < 0 ? null : decode(rawUser.slice(colon + 1))];
        rawAuthority = rawAuthority.slice(at + 1);
      }
      const parsedHost = parseHost(rawAuthority, scheme);
      if (parsedHost === undefined) return undefined;
      host = parsedHost;
    }
    if (!validEscapes(path)) return undefined;
  }
  if (!/^[a-zA-Z0-9\-._~!$&'()*+,;=:@/[\]%]*$/.test(path)) {
    path = [...Buffer.from(decode(path))].map((byte) => {
      const c = String.fromCharCode(byte);
      return /[a-zA-Z0-9\-._~$&+,/:;=@]/.test(c) ? c : "%" + byte.toString(16).toUpperCase().padStart(2, "0");
    }).join("");
  }
  const opaque = scheme !== "" && !input.startsWith("/") ? input : "";
  const hasAuthority = authority && (host !== "" || user !== null || path !== "");
  const canonical = JSON.stringify([scheme, hasAuthority, user, host, opaque, path, forceQuery ? query : null, fragmentPart]);
  return new KubernetesURL(scheme, host, path, query, canonical);
}

export function isKubernetesRequestURL(value: string): boolean { return requestURL(value) !== undefined; }

export function kubernetesRequestURLError(value: string): string | undefined {
  if (isKubernetesRequestURL(value)) return undefined;
  let detail = "invalid URI for request";
  const quote = (text: string): string => JSON.stringify(text);
  const badEscape = (text: string, host = false): string | undefined => {
    for (let i = 0; i < text.length; i++) if (text[i] === "%") {
      const escape = text.slice(i, i + 3);
      if (!/^%[0-9a-fA-F]{2}$/.test(escape) || (host && Number.parseInt(escape.slice(1), 16) < 128 && escape.toLowerCase() !== "%25")) {
        return "invalid URL escape " + quote(escape);
      }
      i += 2;
    }
    return undefined;
  };
  if ([...value].some((character) => character.charCodeAt(0) < 32 || character.charCodeAt(0) === 127)) detail = "net/url: invalid control character in URL";
  else if (value === "") detail = "empty url";
  else {
    const scheme = /^([a-zA-Z][a-zA-Z0-9+.-]*):/.exec(value);
    const rest = value.slice(scheme?.[0].length ?? 0).split("?", 1)[0] ?? "";
    if (value.startsWith(":")) detail = "missing protocol scheme";
    else if (scheme !== null && rest.startsWith("//")) {
      const authority = rest.slice(2).split("/", 1)[0] ?? "";
      const at = authority.lastIndexOf("@");
      const host = authority.slice(at + 1);
      if (host.lastIndexOf("[") > 0) detail = "invalid IP-literal";
      else if (host.startsWith("[")) {
        const close = host.lastIndexOf("]");
        if (close < 0) detail = "missing ']' in host";
        else if (!/^(?::\d*)?$/.test(host.slice(close + 1))) detail = "invalid port " + quote(host.slice(close + 1)) + " after host";
        else {
          const literal = host.slice(1, close);
          detail = badEscape(literal) ?? (isIP(literal) === 4 ? "invalid IP-literal" : `invalid host: ParseAddr(${quote(decode(literal))}): unable to parse IP`);
        }
      } else {
        const colon = host.lastIndexOf(":");
        const first = host.indexOf(":");
        const port = (scheme[1]?.toLowerCase() === "http" || scheme[1]?.toLowerCase() === "https") ? first : colon;
        if (port >= 0 && !/^:\d*$/.test(host.slice(port))) detail = "invalid port " + quote(host.slice(port)) + " after host";
        else {
          const escape = badEscape(host, true);
          const invalid = [...host].find((c) => c.charCodeAt(0) < 128 && !/[a-zA-Z0-9\-_.~!$&'()*+,;=:[\]<>"%]/.test(c));
          const user = at < 0 ? "" : authority.slice(0, at);
          detail = escape ?? (invalid !== undefined ? `invalid character ${quote(invalid)} in host name`
            : !/^[a-zA-Z0-9\-._~:!$&'()*+,;=%@]*$/.test(user) ? "net/url: invalid userinfo"
            : badEscape(user) ?? badEscape(rest) ?? detail);
        }
      }
    } else if (rest.startsWith("/")) detail = badEscape(rest) ?? detail;
  }
  return `parse ${quote(value)}: ${detail}`;
}

export class KubernetesURL {
  constructor(readonly scheme: string, readonly host: string, readonly path: string, readonly query: string,
    readonly canonical: string) {}

  hostname(): string {
    const colon = this.host.lastIndexOf(":");
    let host = colon >= 0 && /^:\d*$/.test(this.host.slice(colon)) ? this.host.slice(0, colon) : this.host;
    if (host.startsWith("[") && host.endsWith("]")) host = host.slice(1, -1);
    return host;
  }

  port(): string {
    const colon = this.host.lastIndexOf(":");
    return colon >= 0 && /^:\d*$/.test(this.host.slice(colon)) ? this.host.slice(colon + 1) : "";
  }

  queryValues(): Map<string, string[]> {
    const result = new Map<string, string[]>();
    for (const part of this.query.split("&")) {
      if (part === "" || part.includes(";") || !validEscapes(part)) continue;
      const equals = part.indexOf("=");
      const key = decode(equals < 0 ? part : part.slice(0, equals), true);
      const value = decode(equals < 0 ? "" : part.slice(equals + 1), true);
      const entries = result.get(key) ?? [];
      entries.push(value);
      result.set(key, entries);
    }
    return result;
  }
}

export function registerKubernetesURLCel(environment: Environment): void {
  environment.registerType("KubernetesURL", { ctor: KubernetesURL, fields: {} })
    .registerFunction("isURL(string): bool", (value: string) => requestURL(value) !== undefined)
    .registerFunction("url(string): KubernetesURL", (value: string) => {
      if (requestURL(value) === undefined) throw new Error("invalid URL");
      const url = requestURL(value, true);
      if (url === undefined) throw new Error("invalid URL");
      return url;
    })
    .registerFunction("KubernetesURL.getScheme(): string", (url: KubernetesURL) => url.scheme)
    .registerFunction("KubernetesURL.getHost(): string", (url: KubernetesURL) => url.host)
    .registerFunction("KubernetesURL.getHostname(): string", (url: KubernetesURL) => url.hostname())
    .registerFunction("KubernetesURL.getPort(): string", (url: KubernetesURL) => url.port())
    .registerFunction("KubernetesURL.getEscapedPath(): string", (url: KubernetesURL) => url.path)
    .registerFunction("KubernetesURL.getQuery(): map<string, list<string>>", (url: KubernetesURL) => url.queryValues())
    .registerOperator("KubernetesURL == KubernetesURL: bool", (a: KubernetesURL, b: KubernetesURL) => a.canonical === b.canonical);
}
