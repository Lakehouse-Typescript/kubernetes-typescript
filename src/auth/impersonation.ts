import { ApiError } from "../api/errors.js";
import { impersonateWithModes, withDefaultGroups, type ImpersonationAuthorizer, type WantedUser } from "./constrained-impersonation.js";
import type { AuthorizationAttributes } from "./rbac-authorizer.js";
import type { UserInfo } from "./authentication.js";

export type { ImpersonationAuthorizer } from "./constrained-impersonation.js";

function wantedUser(headerEntries: Array<[string, string]>): WantedUser | undefined {
  const values = (name: string): string[] => headerEntries
    .filter(([header]) => header.toLowerCase() === name.toLowerCase())
    .map(([, value]) => value.trim());
  const usernames = values("Impersonate-User");
  const groups = values("Impersonate-Group");
  const uids = values("Impersonate-Uid");
  const extraHeaders = headerEntries.filter(([header]) => header.toLowerCase().startsWith("impersonate-extra-"));
  const hasImpersonationHeaders = usernames.length > 0 || groups.length > 0 || uids.length > 0 || extraHeaders.length > 0;
  if (!hasImpersonationHeaders) return undefined;
  const username = usernames[0];
  if (usernames.length !== 1 || username === undefined || username === "") {
    throw new ApiError("BadRequest", "impersonation headers require exactly one non-empty Impersonate-User header");
  }
  if (uids.length > 1 || groups.some((group) => group === "")) {
    throw new ApiError("BadRequest", "impersonation headers contain duplicate or empty identity values");
  }
  const uid = uids[0];
  if (uid === "") throw new ApiError("BadRequest", "Impersonate-Uid must not be empty");
  const extra = new Map<string, string[]>();
  for (const [header, rawValue] of extraHeaders) {
    const suffix = header.slice("Impersonate-Extra-".length).toLowerCase();
    if (suffix === "") {
      throw new ApiError("BadRequest", "Impersonate-Extra header names must be non-empty and lower-case");
    }
    let key: string;
    try {
      key = decodeURIComponent(suffix);
    } catch {
      key = suffix;
    }
    const value = rawValue.trim();
    if (key === "" || value === "") throw new ApiError("BadRequest", "Impersonate-Extra values must not be empty");
    extra.set(key, [...extra.get(key) ?? [], value]);
  }
  return { username, groups, extra, ...(uid === undefined ? {} : { uid }) };
}

async function legacyImpersonation(
  authenticatedUser: UserInfo,
  wanted: WantedUser,
  authorize: ImpersonationAuthorizer,
): Promise<UserInfo> {
  const { username, uid, groups, extra } = wanted;
  const serviceAccountMatch = /^system:serviceaccount:([^:]+):([^:]+)$/.exec(username);
  const userAuthorization: AuthorizationAttributes = serviceAccountMatch === null
    ? { verb: "impersonate", group: "", resource: "users", name: username }
    : {
      verb: "impersonate",
      group: "",
      resource: "serviceaccounts",
      namespace: serviceAccountMatch[1],
      name: serviceAccountMatch[2],
    };
  await authorize(authenticatedUser, userAuthorization);
  for (const group of groups) {
    await authorize(authenticatedUser, { verb: "impersonate", group: "", resource: "groups", name: group });
  }
  if (uid !== undefined) {
    await authorize(authenticatedUser, {
      verb: "impersonate",
      group: "authentication.k8s.io",
      resource: "uids",
      name: uid,
    });
  }
  for (const [key, values] of extra) {
    for (const value of values) {
      await authorize(authenticatedUser, {
        verb: "impersonate",
        group: "authentication.k8s.io",
        resource: "userextras",
        subresource: key,
        name: value,
      });
    }
  }
  const impersonatedGroups = groups.length === 0 && serviceAccountMatch !== null
    ? ["system:serviceaccounts", "system:serviceaccounts:" + serviceAccountMatch[1]] : groups;
  return {
    username,
    groups: withDefaultGroups(username, impersonatedGroups),
    ...(uid === undefined ? {} : { uid }),
    ...(extra.size === 0 ? {} : { extra: Object.fromEntries(extra) }),
  };
}

export async function impersonateUser(
  authenticatedUser: UserInfo,
  headerEntries: Array<[string, string]>,
  authorize: ImpersonationAuthorizer,
  // What the request itself asks to do. Constrained impersonation needs it; without it only the legacy verb is accepted.
  requestAttributes?: () => Promise<AuthorizationAttributes>,
): Promise<UserInfo> {
  const wanted = wantedUser(headerEntries);
  if (wanted === undefined) return authenticatedUser;
  const legacy = (): Promise<UserInfo> => legacyImpersonation(authenticatedUser, wanted, authorize);
  if (requestAttributes === undefined) return legacy();
  return impersonateWithModes(authenticatedUser, wanted, await requestAttributes(), authorize, legacy);
}
