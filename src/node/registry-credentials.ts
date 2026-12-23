import { record } from "../api/json.js";
import { KubernetesApiClient, KubernetesApiError } from "./kubernetes-api-client.js";
import type { KubernetesObject } from "../api/types.js";
import type { AuthConfig } from "../runtime/generated/runtime/v1/AuthConfig.js";
import { credentialHash, type TrackedImageCredential } from "./image-pull-credentials.js";
import { parseImageReference } from "../api/image-reference.js";

type JsonRecord = Record<string, unknown>;

interface RegistryCredential {
  host: string;
  path: string;
  key: string;
  auth: AuthConfig;
  source: TrackedImageCredential["source"];
  secretOrder: number;
  entryOrder: number;
}


function encodePath(value: string): string {
  return encodeURIComponent(value);
}

function secretNames(pod: KubernetesObject): string[] {
  const spec = record(pod.spec) ?? {};
  const imagePullSecrets = Array.isArray(spec.imagePullSecrets) ? spec.imagePullSecrets : [];
  return [...new Set(imagePullSecrets.flatMap((value) => {
    const name = record(value)?.name;
    return typeof name === "string" && name !== "" ? [name] : [];
  }))];
}

async function readSecret(
  api: KubernetesApiClient,
  namespace: string,
  name: string,
  signal?: AbortSignal,
): Promise<KubernetesObject | undefined> {
  try {
    return await api.get<KubernetesObject>(
      `/api/v1/namespaces/${encodePath(namespace)}/secrets/${encodePath(name)}`,
      signal,
    );
  } catch (error) {
    if (error instanceof KubernetesApiError && error.statusCode === 404) return undefined;
    throw error;
  }
}

function decodeBase64(value: string, description: string): string {
  const compact = value.replace(/[\r\n]/g, "");
  const unpadded = compact.replace(/=+$/, "");
  if (!/^[A-Za-z0-9+/]*={0,2}$/.test(compact) || unpadded.length % 4 === 1) {
    throw new Error(`${description} is not valid base64`);
  }
  const bytes = Buffer.from(compact, "base64");
  if (bytes.toString("base64").replace(/=+$/, "") !== unpadded) {
    throw new Error(`${description} is not valid base64`);
  }
  return bytes.toString("utf8");
}

function parseJsonObject(value: string, description: string): JsonRecord {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch {
    throw new Error(`${description} contains invalid JSON`);
  }
  const result = record(parsed);
  if (result === undefined) throw new Error(`${description} must contain a JSON object`);
  return result;
}

function authConfig(value: unknown, description: string): AuthConfig | undefined {
  const entry = record(value);
  if (entry === undefined) throw new Error(`${description} contains an invalid registry credential`);

  let username = typeof entry.username === "string" ? entry.username : undefined;
  let password = typeof entry.password === "string" ? entry.password : undefined;
  if (entry.username !== undefined && username === undefined || entry.password !== undefined && password === undefined) {
    throw new Error(`${description} contains an invalid registry credential`);
  }

  if (typeof entry.auth === "string" && entry.auth !== "") {
    const decoded = decodeBase64(entry.auth, `${description} auth field`);
    const separator = decoded.indexOf(":");
    if (separator < 0) throw new Error(`${description} auth field must encode username:password`);
    username = decoded.slice(0, separator);
    password = decoded.slice(separator + 1);
  } else if (entry.auth !== undefined && typeof entry.auth !== "string") {
    throw new Error(`${description} contains an invalid registry credential`);
  }

  if ((username ?? "") === "" && (password ?? "") === "") return undefined;
  return {
    ...(username === undefined ? {} : { username }),
    ...(password === undefined ? {} : { password }),
  };
}

function normalizeRegistryKey(value: string, canonicalDockerHost = true): { host: string; path: string } | undefined {
  let entry = value.trim();
  entry = entry.replace(/^https?:\/\//i, "");
  const slash = entry.indexOf("/");
  let host = (slash < 0 ? entry : entry.slice(0, slash)).toLowerCase();
  let path = slash < 0 ? "" : entry.slice(slash);
  const at = host.lastIndexOf("@");
  if (at >= 0) host = host.slice(at + 1);
  if (host === "" || host.includes("?") || host.includes("#")) return undefined;
  if (canonicalDockerHost && host === "docker.io") host = "index.docker.io";
  if (path.startsWith("/v1/") || path.startsWith("/v2/")) path = path.slice(3);
  if (path === "/") path = "";
  return { host, path };
}

function imageRegistryPath(image: string): { host: string; path: string } {
  const normalized = image.trim().replace(/^https?:\/\//i, "");
  const slash = normalized.indexOf("/");
  const first = slash < 0 ? normalized : normalized.slice(0, slash);
  const hasRegistry = slash >= 0 && (first === "localhost" || first.includes(".") || first.includes(":"));
  let host = hasRegistry ? first.toLowerCase() : "index.docker.io";
  let path = hasRegistry ? (slash < 0 ? "" : normalized.slice(slash)) : `/${normalized}`;
  if (host === "docker.io" || host === "index.docker.io") {
    host = "index.docker.io";
    if (path !== "" && !path.slice(1).includes("/")) path = `/library${path}`;
  }
  const digest = path.indexOf("@");
  if (digest >= 0) path = path.slice(0, digest);
  const lastSlash = path.lastIndexOf("/");
  const tag = path.lastIndexOf(":");
  if (tag > lastSlash) path = path.slice(0, tag);
  return { host, path };
}

function splitHostPort(value: string): { host: string; port: string } {
  if (value.startsWith("[")) {
    const end = value.indexOf("]");
    if (end >= 0) return { host: value.slice(1, end), port: value.slice(end + 1).replace(/^:/, "") };
  }
  const firstColon = value.indexOf(":");
  const lastColon = value.lastIndexOf(":");
  if (firstColon >= 0 && firstColon === lastColon) {
    return { host: value.slice(0, lastColon), port: value.slice(lastColon + 1) };
  }
  return { host: value, port: "" };
}

function hostLabelMatches(pattern: string, value: string): boolean {
  // Not a regular expression: the pattern comes from a Secret, and backtracking over many wildcards stalls the node agent.
  const parts = pattern.split("*");
  if (parts.length === 1) return pattern === value;
  const first = parts.shift() ?? "", last = parts.pop() ?? "";
  const end = value.length - last.length;
  let position = first.length;
  if (position > end || !value.startsWith(first) || !value.endsWith(last)) return false;
  for (const part of parts) {
    const found = value.indexOf(part, position);
    if (found < 0 || found + part.length > end) return false;
    position = found + part.length;
  }
  return true;
}

function registryMatches(credential: { host: string; path: string }, target: { host: string; path: string }): boolean {
  const expected = splitHostPort(credential.host);
  const actual = splitHostPort(target.host);
  if (expected.port !== actual.port) return false;
  const expectedLabels = expected.host.split(".");
  const actualLabels = actual.host.split(".");
  if (expectedLabels.length !== actualLabels.length ||
    !expectedLabels.every((label, index) => hostLabelMatches(label, actualLabels[index] ?? ""))) return false;
  return target.path.startsWith(credential.path);
}

export function imageRepositoryReference(image: string): string {
  try { return parseImageReference(image).canonicalRepository; }
  catch { /* Keyring callers may also inspect incomplete references. */ }
  const target = imageRegistryPath(image);
  const host = target.host === "index.docker.io" ? "docker.io" : target.host;
  return `${host}${target.path}`;
}

export function registryKeyMatchesImage(image: string, key: string): boolean {
  const normalized = normalizeRegistryKey(key, false);
  const target = keyringImageTarget(image);
  return normalized !== undefined && target !== undefined && registryMatches(normalized, target);
}

export function matchingRegistryEntries<T extends { registry: string }>(image: string, entries: T[]): T[] {
  const target = keyringImageTarget(image);
  const normalized = entries.flatMap((entry, order) => {
    const key = normalizeRegistryKey(entry.registry, false);
    return key === undefined ? [] : [{ entry, key, order }];
  });
  let matches = target === undefined ? [] : normalized.filter(({ key }) => registryMatches(key, target));
  if (matches.length === 0 && defaultRegistryImage(image)) {
    matches = normalized.filter(({ key }) => key.host === "index.docker.io" && key.path === "");
  }
  return matches.sort((left, right) => {
    const a = left.key.host + left.key.path, b = right.key.host + right.key.path;
    return a < b ? 1 : a > b ? -1 : left.order - right.order;
  }).map(({ entry }) => entry);
}

function credentialsFromSecret(secret: KubernetesObject, secretOrder: number): RegistryCredential[] {
  const type = secret.type;
  const data = record(secret.data);
  if (data === undefined) return [];

  let key: string | undefined;
  if (type === "kubernetes.io/dockerconfigjson") key = ".dockerconfigjson";
  else if (type === "kubernetes.io/dockercfg") key = ".dockercfg";
  if (key === undefined) return [];

  const encoded = data[key];
  if (typeof encoded !== "string" || encoded === "") return [];
  const configText = decodeBase64(encoded, `Image pull Secret ${String(secret.metadata?.name ?? "")}`);
  const config = parseJsonObject(configText, `Image pull Secret ${String(secret.metadata?.name ?? "")}`);
  const auths = type === "kubernetes.io/dockerconfigjson" ? record(config.auths) : config;
  if (auths === undefined) {
    if (type === "kubernetes.io/dockerconfigjson" && config.auths === undefined) return [];
    throw new Error(`Image pull Secret ${String(secret.metadata?.name ?? "")} contains invalid registry entries`);
  }

  const result: RegistryCredential[] = [];
  let entryOrder = 0;
  for (const [registry, value] of Object.entries(auths)) {
    const normalized = normalizeRegistryKey(registry, false);
    const auth = authConfig(value, `Image pull Secret ${String(secret.metadata?.name ?? "")}`);
    if (normalized !== undefined && auth !== undefined) {
      const { namespace, name, uid } = secret.metadata;
      const source: TrackedImageCredential["source"] = namespace && name && uid
        ? { kind: "Secret", namespace, name, uid, hash: credentialHash(auth) }
        : { kind: "Unknown" };
      result.push({ ...normalized, key: `${normalized.host}${normalized.path}`, auth, source, secretOrder, entryOrder });
      entryOrder += 1;
    }
  }
  return result;
}

function keyringImageTarget(image: string): { host: string; path: string } | undefined {
  const slash = image.indexOf("/");
  const host = (slash < 0 ? image : image.slice(0, slash)).toLowerCase();
  if (host === "" || /[?#@]/.test(host)) return undefined;
  if (host.startsWith("[")) {
    const end = host.indexOf("]");
    if (end < 0 || !/^(?::[0-9]+)?$/.test(host.slice(end + 1))) return undefined;
  } else if (/:[^0-9]+$/.test(host)) return undefined;
  return { host, path: slash < 0 ? "" : image.slice(slash) };
}

function defaultRegistryImage(image: string): boolean {
  const slash = image.indexOf("/");
  if (slash < 0) return image.length > 0;
  const first = image.slice(0, slash).toLowerCase();
  return first === "docker.io" || first === "index.docker.io" ||
    first !== "" && first !== "localhost" && !first.includes(".") && !first.includes(":");
}

export async function imagePullCredentials(
  api: KubernetesApiClient,
  pod: KubernetesObject,
  image: string,
  signal?: AbortSignal,
): Promise<TrackedImageCredential[]> {
  const namespace = typeof pod.metadata.namespace === "string" ? pod.metadata.namespace : "default";
  const secrets = await Promise.all(secretNames(pod).map((name) => readSecret(api, namespace, name, signal)));
  const credentials = secrets.flatMap((secret, index) => secret === undefined ? [] : credentialsFromSecret(secret, index * 10_000));
  const repository = imageRepositoryReference(image);
  const target = keyringImageTarget(repository);
  let matches = target === undefined ? [] : credentials.filter((credential) => registryMatches(credential, target));
  if (matches.length === 0 && defaultRegistryImage(repository)) {
    matches = credentials.filter((credential) => credential.host === "index.docker.io" && credential.path === "");
  }
  return matches
    .sort((left, right) => right.key > left.key ? 1 : right.key < left.key ? -1 :
      left.secretOrder - right.secretOrder || left.entryOrder - right.entryOrder)
    .map(({ auth, source }) => ({ auth, source }));
}

export async function imagePullAuthConfigs(
  api: KubernetesApiClient,
  pod: KubernetesObject,
  image: string,
  signal?: AbortSignal,
): Promise<AuthConfig[]> {
  return (await imagePullCredentials(api, pod, image, signal)).map((credential) => credential.auth);
}
