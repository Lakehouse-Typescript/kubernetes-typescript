import { ApiError } from "../api/errors.js";
import { validateDnsSubdomain } from "../api/validation-names.js";
import type { UserInfo } from "./authentication.js";
import { forbiddenError, type AuthorizationAttributes } from "./rbac-authorizer.js";

export type ImpersonationAuthorizer = (user: UserInfo, attributes: AuthorizationAttributes) => Promise<void>;

export interface WantedUser {
  username: string;
  uid?: string;
  groups: string[];
  extra: Map<string, string[]>;
}

const authenticationGroup = "authentication.k8s.io";
const manyChecks = 4;

function serviceAccountIdentity(username: string): { namespace: string; name: string } | undefined {
  const [, namespace, name] = /^system:serviceaccount:([^:]*):([^:]*)$/.exec(username) ?? [];
  if (namespace === undefined || name === undefined || !validateDnsSubdomain(name) ||
    namespace.length > 63 || namespace.includes(".") || !validateDnsSubdomain(namespace)) return undefined;
  return { namespace, name };
}

function nodeName(username: string): string | undefined {
  const prefix = "system:node:";
  const name = username.startsWith(prefix) ? username.slice(prefix.length) : "";
  return validateDnsSubdomain(name) ? name : undefined;
}

function associatedNode(requestor: UserInfo): string | undefined {
  const names = requestor.extra?.["authentication.kubernetes.io/node-name"] ?? [];
  return serviceAccountIdentity(requestor.username) !== undefined && names.length === 1 ? names[0] : undefined;
}

export function withDefaultGroups(username: string, groups: string[]): string[] {
  if (username === "system:anonymous") {
    return groups.includes("system:unauthenticated") ? groups : [...groups, "system:unauthenticated"];
  }
  return groups.includes("system:authenticated") || groups.includes("system:unauthenticated")
    ? groups : [...groups, "system:authenticated"];
}

function invalidExtra(extra: Map<string, string[]>): string | undefined {
  for (const key of extra.keys()) {
    const separator = key.indexOf("/");
    if (separator < 0 || !validateDnsSubdomain(key.slice(0, separator)) ||
      !/^[A-Za-z0-9/\-._~%!$&'()*+,;=:]+$/.test(key.slice(separator + 1))) {
      return "impersonating an invalid key in extra is not allowed";
    }
    if (key !== key.toLowerCase()) return "impersonating a non-lowercase key in extra is not allowed";
  }
  return undefined;
}

async function isAuthorized(check: Promise<void>): Promise<boolean> {
  try {
    await check;
    return true;
  } catch (error) {
    if (error instanceof ApiError && error.reason === "Forbidden") return false;
    throw error;
  }
}

async function impersonateWithMode(
  mode: string,
  requestor: UserInfo,
  wanted: WantedUser,
  request: AuthorizationAttributes,
  authorize: ImpersonationAuthorizer,
): Promise<UserInfo> {
  const verb = "impersonate:" + mode;
  // The node is already known to match, so this mode is authorized for the requestor's own node, whatever its name.
  const associated = mode === "associated-node";
  const subject = associated
    ? { ...requestor, extra: { "authentication.kubernetes.io/associated-node-keys": Object.keys(requestor.extra ?? {}).sort() } }
    : requestor;
  await authorize(subject, { ...request, verb: "impersonate-on:" + mode + ":" + request.verb });

  const node = nodeName(wanted.username), serviceAccount = serviceAccountIdentity(wanted.username);
  let groups = wanted.groups;
  if (node !== undefined) {
    await authorize(subject, { verb, group: authenticationGroup, resource: "nodes", name: associated ? "*" : node });
    groups = ["system:nodes"];
  } else if (serviceAccount !== undefined) {
    await authorize(subject, { verb, group: authenticationGroup, resource: "serviceaccounts", ...serviceAccount });
    groups = ["system:serviceaccounts", "system:serviceaccounts:" + serviceAccount.namespace];
  } else {
    await authorize(subject, { verb, group: authenticationGroup, resource: "users", name: wanted.username });
  }

  if (wanted.uid !== undefined) {
    await authorize(subject, { verb, group: authenticationGroup, resource: "uids", name: wanted.uid });
  }

  const groupAttributes = { verb, group: authenticationGroup, resource: "groups" };
  if (wanted.groups.includes("system:masters")) {
    throw forbiddenError(subject, { ...groupAttributes, name: "system:masters" },
      "impersonating the system:masters group is not allowed");
  }
  if (wanted.groups.length < manyChecks || !await isAuthorized(authorize(subject, { ...groupAttributes, name: "*" }))) {
    for (const group of wanted.groups) await authorize(subject, { ...groupAttributes, name: group });
  }

  const extraAttributes = { verb, group: authenticationGroup, resource: "userextras" };
  const extraError = invalidExtra(wanted.extra);
  if (extraError !== undefined) throw forbiddenError(subject, extraAttributes, extraError);
  const extraValues = [...wanted.extra].flatMap(([key, values]) => values.map((value) => ({ subresource: key, name: value })));
  if (extraValues.length < manyChecks ||
    !await isAuthorized(authorize(subject, { ...extraAttributes, subresource: "*", name: "*" }))) {
    for (const value of extraValues) await authorize(subject, { ...extraAttributes, ...value });
  }

  return {
    username: wanted.username,
    groups: withDefaultGroups(wanted.username, groups),
    ...(wanted.uid === undefined ? {} : { uid: wanted.uid }),
    ...(wanted.extra.size === 0 ? {} : { extra: Object.fromEntries(wanted.extra) }),
  };
}

function applicableModes(requestor: UserInfo, wanted: WantedUser): string[] {
  const node = nodeName(wanted.username), serviceAccount = serviceAccountIdentity(wanted.username);
  if (node === undefined && serviceAccount === undefined) return ["user-info"];
  // The server sets the other fields of Nodes and service accounts, so a request for them needs legacy impersonation.
  if (wanted.uid !== undefined || wanted.groups.length > 0 || wanted.extra.size > 0) return [];
  if (serviceAccount !== undefined) return ["serviceaccount"];
  return associatedNode(requestor) === node ? ["associated-node", "arbitrary-node"] : ["arbitrary-node"];
}

// Tries each mode of constrained impersonation, then the legacy "impersonate" verb. A denial reports the first mode's error.
export async function impersonateWithModes(
  requestor: UserInfo,
  wanted: WantedUser,
  request: AuthorizationAttributes,
  authorize: ImpersonationAuthorizer,
  legacy: () => Promise<UserInfo>,
): Promise<UserInfo> {
  const attempts = applicableModes(requestor, wanted)
    .map((mode) => () => impersonateWithMode(mode, requestor, wanted, request, authorize));
  let denied: ApiError | undefined;
  for (const attempt of [...attempts, legacy]) {
    try {
      return await attempt();
    } catch (error) {
      if (!(error instanceof ApiError) || error.reason !== "Forbidden") throw error;
      denied ??= error;
    }
  }
  throw denied ?? new ApiError("Forbidden", "all impersonation modes failed");
}
