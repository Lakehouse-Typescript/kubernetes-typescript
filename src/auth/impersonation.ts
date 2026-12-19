import { ApiError } from "../api/errors.js";
import type { AuthorizationAttributes } from "./rbac-authorizer.js";
import type { UserInfo } from "./authentication.js";

export type ImpersonationAuthorizer = (user: UserInfo, attributes: AuthorizationAttributes) => Promise<void>;

export async function impersonateUser(
  authenticatedUser: UserInfo,
  headerEntries: Array<[string, string]>,
  authorize: ImpersonationAuthorizer,
): Promise<UserInfo> {
  const values = (name: string): string[] => headerEntries
    .filter(([header]) => header.toLowerCase() === name.toLowerCase())
    .map(([, value]) => value.trim());
  const usernames = values("Impersonate-User");
  const groups = values("Impersonate-Group");
  const uids = values("Impersonate-Uid");
  const extraHeaders = headerEntries.filter(([header]) => header.toLowerCase().startsWith("impersonate-extra-"));
  const hasImpersonationHeaders = usernames.length > 0 || groups.length > 0 || uids.length > 0 || extraHeaders.length > 0;
  if (!hasImpersonationHeaders) return authenticatedUser;
  if (usernames.length !== 1 || usernames[0] === undefined || usernames[0] === "") {
    throw new ApiError("BadRequest", "impersonation headers require exactly one non-empty Impersonate-User header");
  }
  if (uids.length > 1 || groups.some((group) => group === "")) {
    throw new ApiError("BadRequest", "impersonation headers contain duplicate or empty identity values");
  }
  const username = usernames[0];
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
  const uid = uids[0];
  if (uid !== undefined) {
    if (uid === "") throw new ApiError("BadRequest", "Impersonate-Uid must not be empty");
    await authorize(authenticatedUser, {
      verb: "impersonate",
      group: "authentication.k8s.io",
      resource: "uids",
      name: uid,
    });
  }
  const extraValues = new Map<string, string[]>();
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
    if (key === "" || rawValue.trim() === "") throw new ApiError("BadRequest", "Impersonate-Extra values must not be empty");
    await authorize(authenticatedUser, {
      verb: "impersonate",
      group: "authentication.k8s.io",
      resource: "userextras",
      subresource: key,
      name: rawValue.trim(),
    });
    const entries = extraValues.get(key) ?? [];
    entries.push(rawValue.trim());
    extraValues.set(key, entries);
  }
  const impersonatedGroups = groups.length === 0 && serviceAccountMatch !== null
    ? ["system:serviceaccounts", "system:serviceaccounts:" + serviceAccountMatch[1]] : [...groups];
  if (username === "system:anonymous") {
    if (!impersonatedGroups.includes("system:unauthenticated")) impersonatedGroups.push("system:unauthenticated");
  } else if (!impersonatedGroups.includes("system:authenticated") && !impersonatedGroups.includes("system:unauthenticated")) {
    impersonatedGroups.push("system:authenticated");
  }
  return {
    username,
    groups: impersonatedGroups,
    ...(uid === undefined ? {} : { uid }),
    ...(extraValues.size === 0 ? {} : { extra: Object.fromEntries(extraValues) }),
  };
}
