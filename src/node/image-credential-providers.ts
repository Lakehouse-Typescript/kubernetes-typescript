import { record } from "../api/json.js";
import { spawn } from "node:child_process";
import { accessSync, constants, readFileSync, statSync } from "node:fs";
import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { hasStreams } from "./child-streams.js";
import type { KubernetesApiClient } from "./kubernetes-api-client.js";
import type { KubernetesObject } from "../api/types.js";
import type { AuthConfig } from "../runtime/generated/runtime/v1/AuthConfig.js";
import { imageRepositoryReference, matchingRegistryEntries, registryKeyMatchesImage } from "./registry-credentials.js";
import type { ImageCredentialSource, TrackedImageCredential } from "./image-pull-credentials.js";
import { parseGoYamlConfiguration } from "../util/go-yaml.js";

type JsonRecord = Record<string, unknown>;

interface TokenAttributes {
  audience: string;
  cacheType: "Token" | "ServiceAccount";
  requireServiceAccount: boolean;
  requiredAnnotationKeys: string[];
  optionalAnnotationKeys: string[];
}

interface CredentialProviderConfig {
  name: string;
  binary: string;
  matchImages: string[];
  defaultCacheDurationMs: number;
  apiVersion: string;
  args: string[];
  env: Record<string, string>;
  tokenAttributes?: TokenAttributes;
  cache: Map<string, CredentialCacheEntry>;
  inFlight: Map<string, Promise<RegistryAuthEntry[]>>;
  lastCachePurge: number;
}

interface RegistryAuthEntry {
  registry: string;
  auth: AuthConfig;
}

interface CredentialCacheEntry {
  expiresAt: number;
  credentials: RegistryAuthEntry[];
}

interface ServiceAccountContext {
  annotations: Record<string, string>;
  token: string;
  cacheKey: string;
  source: ImageCredentialSource;
}

interface CachedServiceAccountToken {
  value: string;
  expiresAt: number;
  refreshAt: number;
}

const supportedConfigVersions = new Set([
  "kubelet.config.k8s.io/v1alpha1",
  "kubelet.config.k8s.io/v1beta1",
  "kubelet.config.k8s.io/v1",
]);
const supportedProviderVersions = new Set([
  "credentialprovider.kubelet.k8s.io/v1alpha1",
  "credentialprovider.kubelet.k8s.io/v1beta1",
  "credentialprovider.kubelet.k8s.io/v1",
]);
const maximumPluginOutputBytes = 10 * 1024 * 1024;
const pluginTimeoutMs = 60_000;


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringArray(value: unknown, field: string, required = false): string[] {
  if (value === undefined && !required) return [];
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string" || entry === "")) {
    throw new Error(`${field} must be an array of non-empty strings`);
  }
  return value as string[];
}

function requiredString(value: unknown, field: string): string {
  if (typeof value !== "string" || value.trim() === "") throw new Error(`${field} must be a non-empty string`);
  return value;
}

function parseDurationMs(value: unknown, field: string): number {
  if (typeof value !== "string" || value.trim() === "") throw new Error(`${field} must be a duration string`);
  const duration = value.trim();
  if (duration === "0") return 0;
  const units: Record<string, number> = {
    h: 3_600_000,
    m: 60_000,
    s: 1_000,
    ms: 1,
    us: 0.001,
    "µs": 0.001,
    ns: 0.000001,
  };
  const expression = /(\d+(?:\.\d+)?)(ms|us|µs|ns|h|m|s)/gy;
  let offset = 0;
  let milliseconds = 0;
  while (offset < duration.length) {
    expression.lastIndex = offset;
    const match = expression.exec(duration);
    if (match === null) throw new Error(`${field} must be a valid duration string`);
    milliseconds += Number(match[1]) * (units[match[2] ?? ""] ?? 0);
    offset = expression.lastIndex;
  }
  if (!Number.isFinite(milliseconds) || milliseconds < 0 || milliseconds > Number.MAX_SAFE_INTEGER) {
    throw new Error(`${field} must be a non-negative duration`);
  }
  return milliseconds;
}

function parseTokenAttributes(value: unknown, apiVersion: string, field: string): TokenAttributes | undefined {
  if (value === undefined) return undefined;
  const attributes = record(value);
  if (attributes === undefined) throw new Error(`${field} must be an object`);
  if (apiVersion !== "credentialprovider.kubelet.k8s.io/v1") {
    throw new Error(`${field} requires apiVersion credentialprovider.kubelet.k8s.io/v1`);
  }
  const audience = requiredString(attributes.serviceAccountTokenAudience, `${field}.serviceAccountTokenAudience`);
  const cacheType = attributes.cacheType;
  if (cacheType !== "Token" && cacheType !== "ServiceAccount") {
    throw new Error(`${field}.cacheType must be Token or ServiceAccount`);
  }
  if (typeof attributes.requireServiceAccount !== "boolean") {
    throw new Error(`${field}.requireServiceAccount must be a boolean`);
  }
  const requiredAnnotationKeys = stringArray(attributes.requiredServiceAccountAnnotationKeys, `${field}.requiredServiceAccountAnnotationKeys`);
  const optionalAnnotationKeys = stringArray(attributes.optionalServiceAccountAnnotationKeys, `${field}.optionalServiceAccountAnnotationKeys`);
  const required = new Set(requiredAnnotationKeys);
  if (requiredAnnotationKeys.length !== required.size || optionalAnnotationKeys.some((key) => required.has(key)) ||
    new Set(optionalAnnotationKeys).size !== optionalAnnotationKeys.length) {
    throw new Error(`${field} annotation key lists must be unique and disjoint`);
  }
  if (!attributes.requireServiceAccount && requiredAnnotationKeys.length > 0) {
    throw new Error(`${field}.requireServiceAccount must be true when required annotation keys are configured`);
  }
  return {
    audience,
    cacheType,
    requireServiceAccount: attributes.requireServiceAccount,
    requiredAnnotationKeys,
    optionalAnnotationKeys,
  };
}

function validateMatchImages(value: unknown, field: string): string[] {
  const matchImages = stringArray(value, field, true);
  if (matchImages.length === 0) throw new Error(`${field} must contain at least one image pattern`);
  for (const pattern of matchImages) {
    const withoutScheme = pattern.replace(/^https?:\/\//i, "");
    const slash = withoutScheme.indexOf("/");
    const host = slash < 0 ? withoutScheme : withoutScheme.slice(0, slash);
    const path = slash < 0 ? "" : withoutScheme.slice(slash);
    if (host === "" || /\s|[?#]/.test(pattern) || path.includes("*")) {
      throw new Error(`${field} contains an invalid image pattern`);
    }
    const portSeparator = host.startsWith("[") ? host.indexOf("]:") : host.lastIndexOf(":");
    if (portSeparator >= 0 && host.slice(portSeparator + 1).includes("*")) {
      throw new Error(`${field} cannot use wildcards in registry ports`);
    }
  }
  return matchImages;
}

function readTokenAttributesFromPod(pod: KubernetesObject): {
  namespace: string;
  podName: string;
  podUid: string;
  serviceAccountName: string;
} {
  const metadata = record(pod.metadata) ?? {};
  const spec = record(pod.spec) ?? {};
  return {
    namespace: stringValue(metadata.namespace) ?? "default",
    podName: stringValue(metadata.name) ?? "",
    podUid: stringValue(metadata.uid) ?? "",
    serviceAccountName: stringValue(spec.serviceAccountName) ?? "",
  };
}

function hash(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

function cacheKey(base: string, serviceAccountKey: string): string {
  return JSON.stringify([base, serviceAccountKey]);
}

function registryForImage(image: string): string {
  return image.split("/", 1)[0] ?? image;
}

function providerCredentials(value: unknown, name: string): RegistryAuthEntry[] {
  const auth = record(value);
  if (auth === undefined) return [];
  const entries: RegistryAuthEntry[] = [];
  for (const [registry, authValue] of Object.entries(auth).sort(([left], [right]) => left < right ? 1 : left > right ? -1 : 0)) {
    const config = record(authValue);
    if (config === undefined) throw new Error(`Credential provider ${name} returned an invalid auth entry`);
    const username = config.username === undefined ? "" : stringValue(config.username);
    const password = config.password === undefined ? "" : stringValue(config.password);
    if (username === undefined || password === undefined) {
      throw new Error(`Credential provider ${name} returned an invalid auth entry`);
    }
    entries.push({ registry, auth: { username, password } });
  }
  return entries;
}

function pluginRequest(
  apiVersion: string,
  image: string,
  token: string | undefined,
  annotations: Record<string, string> | undefined,
): JsonRecord {
  return {
    apiVersion,
    kind: "CredentialProviderRequest",
    image,
    ...(token === undefined || token === "" ? {} : { serviceAccountToken: token }),
    ...(annotations === undefined || Object.keys(annotations).length === 0 ? {} : { serviceAccountAnnotations: annotations }),
  };
}

async function runPlugin(
  provider: CredentialProviderConfig,
  request: JsonRecord,
  signal?: AbortSignal,
): Promise<JsonRecord> {
  const input = Buffer.from(JSON.stringify(request) + "\n", "utf8");
  if (signal?.aborted) throw new Error("Credential provider execution was aborted");

  return new Promise((resolvePromise, rejectPromise) => {
    const child = spawn(provider.binary, provider.args, {
      env: { ...process.env, ...provider.env },
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    const output: Buffer[] = [];
    let outputBytes = 0;
    let settled = false;
    const finish = (error?: Error, value?: JsonRecord): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      signal?.removeEventListener("abort", abort);
      if (error !== undefined) rejectPromise(error);
      else resolvePromise(value ?? {});
    };
    const abort = (): void => {
      child.kill("SIGKILL");
      finish(new Error("Credential provider execution was aborted"));
    };

    const timeout = setTimeout(() => {
      child.kill("SIGKILL");
      finish(new Error(`Credential provider ${provider.name} exceeded its execution timeout`));
    }, pluginTimeoutMs);
    child.on("error", () => finish(new Error(`Credential provider ${provider.name} could not be started`)));
    signal?.addEventListener("abort", abort, { once: true });
    if (signal?.aborted) {
      abort();
      return;
    }
    if (!hasStreams(child)) return;
    child.stdout.on("data", (chunk: Buffer) => {
      outputBytes += chunk.length;
      if (outputBytes > maximumPluginOutputBytes) {
        child.kill("SIGKILL");
        finish(new Error(`Credential provider ${provider.name} returned too much output`));
        return;
      }
      output.push(Buffer.from(chunk));
    });
    child.stderr.resume();
    child.on("close", (code) => {
      if (settled) return;
      if (code !== 0) {
        finish(new Error(`Credential provider ${provider.name} exited with status ${String(code)}`));
        return;
      }
      let response: unknown;
      try {
        response = JSON.parse(Buffer.concat(output).toString("utf8")) as unknown;
      } catch {
        finish(new Error(`Credential provider ${provider.name} returned invalid JSON`));
        return;
      }
      const responseRecord = record(response);
      if (responseRecord === undefined) {
        finish(new Error(`Credential provider ${provider.name} returned an invalid response`));
        return;
      }
      finish(undefined, responseRecord);
    });
    child.stdin.on("error", () => undefined);
    child.stdin.end(input);
  });
}

export class ImageCredentialProviders {
  private readonly providers: CredentialProviderConfig[];
  private readonly serviceAccountTokens = new Map<string, CachedServiceAccountToken>();

  constructor(configFile?: string, binaryDirectory?: string) {
    if (configFile === undefined || configFile === "") {
      this.providers = [];
      return;
    }
    if (binaryDirectory === undefined || binaryDirectory === "") {
      throw new Error("KUBERNETES_NODE_IMAGE_CREDENTIAL_PROVIDER_BIN_DIR is required with a provider config file");
    }
    const binaryRoot = resolve(binaryDirectory);
    if (!statSync(binaryRoot, { throwIfNoEntry: false })?.isDirectory()) {
      throw new Error(`Image credential provider binary directory ${binaryRoot} does not exist`);
    }

    let config: unknown;
    try {
      config = parseGoYamlConfiguration(readFileSync(configFile, "utf8"));
    } catch {
      throw new Error(`Image credential provider config ${configFile} is invalid YAML`);
    }
    const root = record(config);
    if (root === undefined || root.kind !== "CredentialProviderConfig" ||
      typeof root.apiVersion !== "string" || !supportedConfigVersions.has(root.apiVersion)) {
      throw new Error(`Image credential provider config ${configFile} must use a supported CredentialProviderConfig version`);
    }
    if (!Array.isArray(root.providers)) throw new Error("CredentialProviderConfig.providers must be an array");

    const names = new Set<string>();
    this.providers = root.providers.map((value, index) => {
      const field = `CredentialProviderConfig.providers[${index}]`;
      const provider = record(value);
      if (provider === undefined) throw new Error(`${field} must be an object`);
      const name = requiredString(provider.name, `${field}.name`);
      if (name === "." || name === ".." || name.includes("/") || name.includes("\\")) {
        throw new Error(`${field}.name must be a plugin executable name`);
      }
      if (names.has(name)) throw new Error(`Credential provider ${name} is configured more than once`);
      names.add(name);

      const binary = resolve(binaryRoot, name);
      try {
        if (!statSync(binary).isFile()) throw new Error();
        accessSync(binary, constants.X_OK);
      } catch {
        throw new Error(`Credential provider executable ${binary} is unavailable`);
      }

      const apiVersion = requiredString(provider.apiVersion, `${field}.apiVersion`);
      if (!supportedProviderVersions.has(apiVersion)) throw new Error(`${field}.apiVersion is unsupported`);
      const matchImages = validateMatchImages(provider.matchImages, `${field}.matchImages`);
      const defaultCacheDurationMs = parseDurationMs(provider.defaultCacheDuration, `${field}.defaultCacheDuration`);
      const args = stringArray(provider.args, `${field}.args`);
      const environment = Array.isArray(provider.env) ? provider.env : [];
      if (!Array.isArray(provider.env) && provider.env !== undefined) throw new Error(`${field}.env must be an array`);
      const env: Record<string, string> = {};
      for (const [envIndex, item] of environment.entries()) {
        const entry = record(item);
        if (entry === undefined) throw new Error(`${field}.env[${envIndex}] must be an object`);
        const envName = requiredString(entry.name, `${field}.env[${envIndex}].name`);
        if (typeof entry.value !== "string") throw new Error(`${field}.env[${envIndex}].value must be a string`);
        env[envName] = entry.value;
      }
      return {
        name,
        binary,
        matchImages,
        defaultCacheDurationMs,
        apiVersion,
        args,
        env,
        tokenAttributes: parseTokenAttributes(provider.tokenAttributes, apiVersion, `${field}.tokenAttributes`),
        cache: new Map(),
        inFlight: new Map(),
        lastCachePurge: Date.now(),
      };
    });
  }

  async credentialsForImage(
    api: KubernetesApiClient,
    pod: KubernetesObject,
    image: string,
    signal?: AbortSignal,
  ): Promise<AuthConfig[]> {
    return (await this.trackedCredentialsForImage(api, pod, image, signal)).map((credential) => credential.auth);
  }

  async trackedCredentialsForImage(
    api: KubernetesApiClient,
    pod: KubernetesObject,
    image: string,
    signal?: AbortSignal,
  ): Promise<TrackedImageCredential[]> {
    const reference = imageRepositoryReference(image);
    const credentials: TrackedImageCredential[] = [];
    for (const provider of this.providers) {
      if (!provider.matchImages.some((pattern) => registryKeyMatchesImage(reference, pattern))) continue;
      try {
        const serviceAccount = provider.tokenAttributes === undefined
          ? undefined : await this.serviceAccountContext(api, pod, provider.tokenAttributes, signal);
        if (provider.tokenAttributes?.requireServiceAccount && serviceAccount === undefined) continue;
        const entries = await this.credentialsFromProvider(provider, reference, serviceAccount, signal);
        credentials.push(...entries.map((entry) => ({
          auth: entry.auth, source: serviceAccount?.source ?? { kind: "Node" as const },
        })));
      } catch (error) {
        if (signal?.aborted) throw error;
        console.error(`Image credential provider ${provider.name} failed for ${reference}`);
      }
    }
    return credentials;
  }

  private async credentialsFromProvider(
    provider: CredentialProviderConfig,
    image: string,
    serviceAccount: ServiceAccountContext | undefined,
    signal?: AbortSignal,
  ): Promise<RegistryAuthEntry[]> {
    const now = Date.now();
    if (now - provider.lastCachePurge >= 15 * 60_000) {
      for (const [key, entry] of provider.cache) {
        if (entry.expiresAt <= now) provider.cache.delete(key);
      }
      provider.lastCachePurge = now;
    }
    const serviceAccountKey = serviceAccount?.cacheKey ?? "";
    const cacheCandidates = [image, registryForImage(image), "<global>"];
    for (const baseKey of cacheCandidates) {
      const key = cacheKey(baseKey, serviceAccountKey);
      const cached = provider.cache.get(key);
      if (cached === undefined) continue;
      if (Date.now() < cached.expiresAt) return matchingRegistryEntries(image, cached.credentials);
      provider.cache.delete(key);
    }

    const requestKey = JSON.stringify([image, serviceAccountKey]);
    const pending = provider.inFlight.get(requestKey);
    if (pending !== undefined) return matchingRegistryEntries(image, await pending);
    const operation = this.runProvider(provider, image, serviceAccount, serviceAccountKey, signal).finally(() => {
      provider.inFlight.delete(requestKey);
    });
    provider.inFlight.set(requestKey, operation);
    return matchingRegistryEntries(image, await operation);
  }

  private async runProvider(
    provider: CredentialProviderConfig,
    image: string,
    serviceAccount: ServiceAccountContext | undefined,
    serviceAccountKey: string,
    signal?: AbortSignal,
  ): Promise<RegistryAuthEntry[]> {
    const request = pluginRequest(provider.apiVersion, image, serviceAccount?.token, serviceAccount?.annotations);
    const response = await runPlugin(provider, request, signal);
    if (response.apiVersion !== provider.apiVersion || response.kind !== "CredentialProviderResponse") {
      throw new Error(`Credential provider ${provider.name} returned an unexpected API version or kind`);
    }
    const cacheKeyType = response.cacheKeyType;
    let baseKey: string;
    if (cacheKeyType === "Image") baseKey = image;
    else if (cacheKeyType === "Registry") baseKey = registryForImage(image);
    else if (cacheKeyType === "Global") baseKey = "<global>";
    else throw new Error(`Credential provider ${provider.name} returned an invalid cache key type`);

    const credentials = providerCredentials(response.auth, provider.name);
    if (serviceAccount !== undefined && provider.tokenAttributes?.cacheType !== "Token" &&
        credentials.some((entry) => entry.auth.password === serviceAccount.token)) {
      throw new Error("Credential provider returned a service account token with a shared cache");
    }
    const cacheDurationMs = response.cacheDuration === undefined || response.cacheDuration === null
      ? provider.defaultCacheDurationMs
      : parseDurationMs(response.cacheDuration, `Credential provider ${provider.name}.cacheDuration`);
    if (cacheDurationMs > 0) {
      const expiresAt = Date.now() + cacheDurationMs;
      provider.cache.set(cacheKey(baseKey, serviceAccountKey), { expiresAt, credentials });
      for (const [key, entry] of provider.cache) {
        if (entry.expiresAt <= Date.now()) provider.cache.delete(key);
      }
    }
    return credentials;
  }

  private async serviceAccountContext(
    api: KubernetesApiClient,
    pod: KubernetesObject,
    attributes: TokenAttributes,
    signal?: AbortSignal,
  ): Promise<ServiceAccountContext | undefined> {
    const now = Date.now();
    for (const [key, token] of this.serviceAccountTokens) {
      if (token.expiresAt <= now) this.serviceAccountTokens.delete(key);
    }
    const podContext = readTokenAttributesFromPod(pod);
    if (podContext.serviceAccountName === "" && attributes.requireServiceAccount) return undefined;
    if (podContext.serviceAccountName === "") return undefined;
    if (podContext.podName === "" || podContext.podUid === "") {
      throw new Error("Pod name and UID are required for a bound credential provider token");
    }

    const serviceAccount = await api.get<KubernetesObject>(
      `/api/v1/namespaces/${encodeURIComponent(podContext.namespace)}/serviceaccounts/${encodeURIComponent(podContext.serviceAccountName)}`,
      signal,
    );
    const metadata = record(serviceAccount.metadata) ?? {};
    const uid = stringValue(metadata.uid);
    if (uid === undefined || uid === "") throw new Error("ServiceAccount has no UID");
    const serviceAccountAnnotations = record(metadata.annotations) ?? {};
    const annotations: Record<string, string> = {};
    for (const key of attributes.requiredAnnotationKeys) {
      const value = stringValue(serviceAccountAnnotations[key]);
      if (value === undefined) return undefined;
      annotations[key] = value;
    }
    for (const key of attributes.optionalAnnotationKeys) {
      const value = stringValue(serviceAccountAnnotations[key]);
      if (value !== undefined) annotations[key] = value;
    }

    const tokenCacheKey = JSON.stringify([
      podContext.namespace,
      podContext.podName,
      podContext.podUid,
      podContext.serviceAccountName,
      uid,
      attributes.audience,
    ]);
    let cachedToken = this.serviceAccountTokens.get(tokenCacheKey);
    const tokenRequestNow = Date.now();
    if (cachedToken === undefined || tokenRequestNow >= cachedToken.refreshAt || tokenRequestNow >= cachedToken.expiresAt) {
      const response = await api.create<KubernetesObject>(
        `/api/v1/namespaces/${encodeURIComponent(podContext.namespace)}/serviceaccounts/${encodeURIComponent(podContext.serviceAccountName)}/token`,
        {
          apiVersion: "authentication.k8s.io/v1",
          kind: "TokenRequest",
          metadata: { uid },
          spec: {
            audiences: [attributes.audience],
            boundObjectRef: {
              apiVersion: "v1",
              kind: "Pod",
              name: podContext.podName,
              uid: podContext.podUid,
            },
          },
        },
        signal,
      );
      const status = record(response.status) ?? {};
      const token = stringValue(status.token);
      if (token === undefined || token === "") throw new Error("TokenRequest returned an empty token");
      const expiration = stringValue(status.expirationTimestamp);
      const expiresAt = expiration === undefined ? tokenRequestNow + 3_600_000 : Date.parse(expiration);
      if (!Number.isFinite(expiresAt) || expiresAt <= tokenRequestNow) throw new Error("TokenRequest returned an invalid expiration timestamp");
      cachedToken = {
        value: token,
        expiresAt,
        refreshAt: Math.min(tokenRequestNow + (expiresAt - tokenRequestNow) * 0.8, tokenRequestNow + 24 * 60 * 60 * 1_000),
      };
      this.serviceAccountTokens.set(tokenCacheKey, cachedToken);
    }

    const cacheValues = [podContext.namespace, podContext.serviceAccountName, uid, ...Object.entries(annotations)
      .sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0)
      .flatMap(([key, value]) => [key, value])];
    if (attributes.cacheType === "Token") cacheValues.push(hash(cachedToken.value));
    return {
      annotations,
      token: cachedToken.value,
      cacheKey: hash(JSON.stringify(cacheValues)),
      source: { kind: "ServiceAccount", namespace: podContext.namespace, name: podContext.serviceAccountName, uid },
    };
  }
}
