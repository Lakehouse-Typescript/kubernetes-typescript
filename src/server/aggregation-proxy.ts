import type { IncomingHttpHeaders } from "node:http";
import type { UserInfo } from "../auth/authentication.js";

export const hopByHopHeaders: ReadonlySet<string> = new Set([
  "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade",
]);

export function aggregatedApiRequestHeaders(
  incoming: IncomingHttpHeaders,
  targetHost: string,
  user: UserInfo,
  forwardIdentity: boolean,
): Record<string, string | string[]> {
  const connectionHeaders = typeof incoming.connection === "string"
    ? incoming.connection.split(",").map((name) => name.trim().toLowerCase())
    : [];
  const headers: Record<string, string | string[]> = {};
  for (const [name, value] of Object.entries(incoming)) {
    const lowerName = name.toLowerCase();
    if (value === undefined || hopByHopHeaders.has(lowerName) || connectionHeaders.includes(lowerName) ||
      lowerName === "host" || lowerName === "proxy-connection" || lowerName === "authorization" ||
      lowerName.startsWith("x-remote-") || lowerName.startsWith("impersonate-")) continue;
    headers[lowerName] = value;
  }
  headers.host = targetHost;
  if (forwardIdentity) {
    headers["x-remote-user"] = user.username;
    headers["x-remote-group"] = user.groups;
    if (user.uid !== undefined) headers["x-remote-uid"] = user.uid;
    for (const [key, values] of Object.entries(user.extra ?? {})) {
      const encodedKey = encodeURIComponent(key);
      if (encodedKey === "") continue;
      headers["x-remote-extra-" + encodedKey] = values;
    }
  }
  return headers;
}
