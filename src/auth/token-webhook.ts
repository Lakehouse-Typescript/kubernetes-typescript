import { isRecord } from "../api/types.js";
import { createHash } from "node:crypto";
import { execFile as executeFile } from "node:child_process";
import { readFileSync } from "node:fs";
import { dirname, isAbsolute, resolve } from "node:path";
import { request as httpRequest, type IncomingMessage } from "node:http";
import { request as httpsRequest } from "node:https";
import { ApiError } from "../api/errors.js";
import type { TokenAuthenticationResult, UserInfo } from "./authentication.js";
import { parseGoYamlConfiguration } from "../util/go-yaml.js";

export type TokenWebhookReviewVersion = "v1" | "v1beta1";

interface TokenWebhookTarget {
  url: URL;
  ca?: Buffer;
  serverName?: string;
  insecureSkipTlsVerify: boolean;
  clientCertificate?: Buffer;
  clientKey?: Buffer;
  token?: string;
  tokenFile?: string;
  username?: string;
  password?: string;
  execCredentialProvider?: ExecCredentialProvider;
}

interface ExecCredentialProvider {
  command: string;
  args: string[];
  env: Record<string, string>;
  apiVersion: "client.authentication.k8s.io/v1" | "client.authentication.k8s.io/v1beta1";
  provideClusterInfo: boolean;
  clusterInfo?: Record<string, unknown>;
}

interface ExecCredentials {
  token?: string;
  clientCertificate?: Buffer;
  clientKey?: Buffer;
  expiresAt?: number;
}

class WebhookHttpError extends Error {
  constructor(readonly statusCode: number) {
    super("token webhook returned HTTP " + statusCode);
    this.name = "WebhookHttpError";
  }
}

interface CacheEntry {
  expiresAt: number;
  result: TokenAuthenticationResult | undefined;
}

function optionalString(value: unknown, field: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string" || value === "") throw new Error(field + " must be a non-empty string");
  return value;
}

function decodeBase64(value: string, field: string): Buffer {
  const normalized = value.replace(/\s+/g, "");
  const decoded = Buffer.from(normalized, "base64");
  if (
    decoded.length === 0 ||
    decoded.toString("base64").replace(/=+$/, "") !== normalized.replace(/=+$/, "")
  ) {
    throw new Error(field + " must contain valid base64 data");
  }
  return decoded;
}

function readKubeconfigBytes(
  entry: Record<string, unknown>,
  dataField: string,
  fileField: string,
  baseDirectory: string,
): Buffer | undefined {
  const encoded = optionalString(entry[dataField], dataField);
  if (encoded !== undefined) return decodeBase64(encoded, dataField);
  const file = optionalString(entry[fileField], fileField);
  if (file === undefined) return undefined;
  return readFileSync(resolve(baseDirectory, file));
}

function namedEntry(
  entries: unknown,
  name: string,
  field: string,
): Record<string, unknown> {
  if (!Array.isArray(entries)) throw new Error("token webhook kubeconfig " + field + " must be an array");
  const entry = entries.find((candidate) => isRecord(candidate) && candidate.name === name);
  if (!isRecord(entry)) throw new Error("token webhook kubeconfig has no " + field + " entry named " + name);
  return entry;
}

function loadExecCredentialProvider(
  value: unknown,
  baseDirectory: string,
  clusterInfo: Record<string, unknown>,
): ExecCredentialProvider {
  if (!isRecord(value)) throw new Error("token webhook kubeconfig user.exec must be an object");
  const command = optionalString(value.command, "user.exec.command");
  const apiVersion = optionalString(value.apiVersion, "user.exec.apiVersion");
  if (command === undefined || apiVersion === undefined) {
    throw new Error("token webhook kubeconfig exec credentials require command and apiVersion");
  }
  if (apiVersion !== "client.authentication.k8s.io/v1" && apiVersion !== "client.authentication.k8s.io/v1beta1") {
    throw new Error("token webhook kubeconfig exec apiVersion must be client.authentication.k8s.io/v1 or v1beta1");
  }
  const argsValue = value.args ?? [];
  if (!Array.isArray(argsValue) || argsValue.some((argument) => typeof argument !== "string")) {
    throw new Error("token webhook kubeconfig user.exec.args must be an array of strings");
  }
  const env: Record<string, string> = {};
  const envValue = value.env ?? [];
  if (!Array.isArray(envValue)) throw new Error("token webhook kubeconfig user.exec.env must be an array");
  for (const [index, variable] of envValue.entries()) {
    if (!isRecord(variable) || typeof variable.name !== "string" || variable.name === "" || typeof variable.value !== "string") {
      throw new Error("token webhook kubeconfig user.exec.env[" + index + "] requires string name and value fields");
    }
    env[variable.name] = variable.value;
  }
  const interactiveMode = value.interactiveMode;
  if (apiVersion === "client.authentication.k8s.io/v1" && interactiveMode === undefined) {
    throw new Error("token webhook kubeconfig user.exec.interactiveMode is required for client.authentication.k8s.io/v1");
  }
  if (
    interactiveMode !== undefined &&
    interactiveMode !== "Never" &&
    interactiveMode !== "IfAvailable" &&
    interactiveMode !== "Always"
  ) {
    throw new Error("token webhook kubeconfig user.exec.interactiveMode must be Never, IfAvailable, or Always");
  }
  if (interactiveMode === "Always") {
    throw new Error("token webhook exec credentials run without interactive input");
  }
  if (value.provideClusterInfo !== undefined && typeof value.provideClusterInfo !== "boolean") {
    throw new Error("token webhook kubeconfig user.exec.provideClusterInfo must be a boolean");
  }
  const resolvedCommand = command.includes("/") && !isAbsolute(command)
    ? resolve(baseDirectory, command)
    : command;
  return {
    command: resolvedCommand,
    args: argsValue as string[],
    env,
    apiVersion,
    provideClusterInfo: value.provideClusterInfo === true,
    ...(value.provideClusterInfo === true ? { clusterInfo } : {}),
  };
}

function clusterExecConfig(cluster: Record<string, unknown>): unknown {
  if (!Array.isArray(cluster.extensions)) return undefined;
  const extension = cluster.extensions.find((entry) =>
    isRecord(entry) && entry.name === "client.authentication.k8s.io/exec",
  );
  if (!isRecord(extension) || extension.extension === undefined) return undefined;
  return extension.extension;
}

function loadTokenWebhookTarget(configFile: string): TokenWebhookTarget {
  let config: unknown;
  try {
    config = parseGoYamlConfiguration(readFileSync(configFile, "utf8"));
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid YAML";
    throw new Error("could not read token webhook kubeconfig " + configFile + ": " + detail, { cause: error });
  }
  if (!isRecord(config) || config.apiVersion !== "v1" || config.kind !== "Config") {
    throw new Error("token webhook kubeconfig must be a v1 Config object");
  }

  const currentContext = optionalString(config["current-context"], "current-context");
  if (currentContext === undefined) throw new Error("token webhook kubeconfig requires current-context");
  const contextEntry = namedEntry(config.contexts, currentContext, "contexts");
  const context = contextEntry.context;
  if (!isRecord(context)) throw new Error("token webhook kubeconfig context must be an object");
  const clusterName = optionalString(context.cluster, "context.cluster");
  if (clusterName === undefined) throw new Error("token webhook kubeconfig context requires a cluster");
  const clusterEntry = namedEntry(config.clusters, clusterName, "clusters");
  const cluster = clusterEntry.cluster;
  if (!isRecord(cluster)) throw new Error("token webhook kubeconfig cluster must be an object");
  const server = optionalString(cluster.server, "cluster.server");
  if (server === undefined) throw new Error("token webhook kubeconfig cluster requires a server");

  let url: URL;
  try {
    url = new URL(server);
  } catch {
    throw new Error("token webhook kubeconfig cluster.server must be a valid URL");
  }
  if (!(["http:", "https:"].includes(url.protocol)) || url.hostname === "" || url.username !== "" || url.password !== "" || url.hash !== "") {
    throw new Error("token webhook kubeconfig cluster.server must be an HTTP or HTTPS URL without credentials or a fragment");
  }

  const baseDirectory = dirname(resolve(configFile));
  const ca = readKubeconfigBytes(cluster, "certificate-authority-data", "certificate-authority", baseDirectory);
  const serverName = optionalString(cluster["tls-server-name"], "cluster.tls-server-name");
  const skipTlsValue = cluster["insecure-skip-tls-verify"];
  if (skipTlsValue !== undefined && typeof skipTlsValue !== "boolean") {
    throw new Error("cluster.insecure-skip-tls-verify must be a boolean");
  }
  const insecureSkipTlsVerify = skipTlsValue === true;
  if (url.protocol === "http:" && (ca !== undefined || serverName !== undefined || insecureSkipTlsVerify)) {
    throw new Error("TLS settings in the token webhook kubeconfig require an HTTPS server");
  }

  const clusterInfo: Record<string, unknown> = {
    server,
    ...(ca === undefined ? {} : { "certificate-authority-data": ca.toString("base64") }),
    ...(serverName === undefined ? {} : { "tls-server-name": serverName }),
    ...(insecureSkipTlsVerify ? { "insecure-skip-tls-verify": true } : {}),
    ...(clusterExecConfig(cluster) === undefined ? {} : { config: clusterExecConfig(cluster) }),
  };

  const userName = optionalString(context.user, "context.user");
  let user: Record<string, unknown> = {};
  if (userName !== undefined) {
    const userEntry = namedEntry(config.users, userName, "users");
    if (!isRecord(userEntry.user)) throw new Error("token webhook kubeconfig user must be an object");
    user = userEntry.user;
  }
  if (user["auth-provider"] !== undefined) throw new Error("token webhook kubeconfig auth-provider credentials are not supported");
  const execCredentialProvider = user.exec === undefined
    ? undefined
    : loadExecCredentialProvider(user.exec, baseDirectory, clusterInfo);

  let clientCertificate: Buffer | undefined;
  let clientKey: Buffer | undefined;
  try {
    clientCertificate = readKubeconfigBytes(user, "client-certificate-data", "client-certificate", baseDirectory);
    clientKey = readKubeconfigBytes(user, "client-key-data", "client-key", baseDirectory);
  } catch (error) {
    const detail = error instanceof Error ? error.message : "invalid certificate configuration";
    throw new Error("could not read token webhook client certificate: " + detail, { cause: error });
  }
  if ((clientCertificate === undefined) !== (clientKey === undefined)) {
    throw new Error("token webhook kubeconfig requires both client-certificate and client-key");
  }

  const token = optionalString(user.token, "user.token");
  const configuredTokenFile = optionalString(user["tokenFile"], "user.tokenFile");
  const tokenFile = configuredTokenFile === undefined ? undefined : resolve(baseDirectory, configuredTokenFile);

  const username = optionalString(user.username, "user.username");
  const password = optionalString(user.password, "user.password");
  if ((username === undefined) !== (password === undefined)) {
    throw new Error("token webhook kubeconfig basic authentication requires both username and password");
  }
  if (
    execCredentialProvider !== undefined &&
    (token !== undefined || tokenFile !== undefined || username !== undefined || clientCertificate !== undefined)
  ) {
    throw new Error("token webhook kubeconfig exec credentials are combined with static user credentials");
  }
  if (url.protocol === "http:" && clientCertificate !== undefined) {
    throw new Error("token webhook client certificates require an HTTPS server");
  }

  return {
    url,
    ...(ca === undefined ? {} : { ca }),
    ...(serverName === undefined ? {} : { serverName }),
    insecureSkipTlsVerify,
    ...(clientCertificate === undefined ? {} : { clientCertificate }),
    ...(clientKey === undefined ? {} : { clientKey }),
    ...(token === undefined ? {} : { token }),
    ...(tokenFile === undefined ? {} : { tokenFile }),
    ...(username === undefined ? {} : { username }),
    ...(password === undefined ? {} : { password }),
    ...(execCredentialProvider === undefined ? {} : { execCredentialProvider }),
  };
}

function cloneResult(result: TokenAuthenticationResult | undefined): TokenAuthenticationResult | undefined {
  if (result === undefined) return undefined;
  return {
    user: {
      ...result.user,
      groups: [...result.user.groups],
      ...(result.user.extra === undefined ? {} : { extra: structuredClone(result.user.extra) }),
    },
    audiences: [...result.audiences],
  };
}

function stringArray(value: unknown, field: string): string[] {
  if (!Array.isArray(value) || value.some((entry) => typeof entry !== "string")) {
    throw new Error("token webhook response " + field + " must be a string array");
  }
  return [...new Set(value as string[])];
}

function userInfo(value: unknown): UserInfo {
  if (!isRecord(value) || typeof value.username !== "string" || value.username === "") {
    throw new Error("token webhook response status.user.username is required");
  }
  const groups = value.groups === undefined ? [] : stringArray(value.groups, "status.user.groups");
  let extra: Record<string, string[]> | undefined;
  if (value.extra !== undefined) {
    if (!isRecord(value.extra)) throw new Error("token webhook response status.user.extra must be an object");
    extra = {};
    for (const [key, entries] of Object.entries(value.extra)) {
      extra[key] = stringArray(entries, "status.user.extra." + key);
    }
  }
  if (value.uid !== undefined && typeof value.uid !== "string") {
    throw new Error("token webhook response status.user.uid must be a string");
  }
  return {
    username: value.username,
    ...(typeof value.uid === "string" && value.uid !== "" ? { uid: value.uid } : {}),
    groups: [...new Set([...groups, "system:authenticated"])],
    ...(extra === undefined ? {} : { extra }),
  };
}

export interface TokenWebhookAuthenticatorOptions {
  configFile: string;
  apiAudiences?: string[];
  cacheTtlMs?: number;
  timeoutMs?: number;
  version?: TokenWebhookReviewVersion;
}

export class TokenWebhookAuthenticator {
  private readonly target: TokenWebhookTarget;
  private readonly apiAudiences: string[];
  private readonly cacheTtlMs: number;
  private readonly timeoutMs: number;
  private readonly version: TokenWebhookReviewVersion;
  private readonly cache = new Map<string, CacheEntry>();
  private readonly inFlight = new Map<string, Promise<TokenAuthenticationResult | undefined>>();
  private execCredentialCache: ExecCredentials | undefined;
  private execCredentialRefresh: Promise<ExecCredentials> | undefined;

  constructor(options: TokenWebhookAuthenticatorOptions) {
    this.target = loadTokenWebhookTarget(options.configFile);
    this.apiAudiences = [...new Set(options.apiAudiences ?? [])];
    this.cacheTtlMs = options.cacheTtlMs ?? 120_000;
    this.timeoutMs = options.timeoutMs ?? 10_000;
    this.version = options.version ?? "v1beta1";
    if (!Number.isSafeInteger(this.cacheTtlMs) || this.cacheTtlMs < 0) {
      throw new Error("token webhook cache TTL must be a non-negative integer in milliseconds");
    }
    if (!Number.isSafeInteger(this.timeoutMs) || this.timeoutMs < 1 || this.timeoutMs > 60_000) {
      throw new Error("token webhook timeout must be between 1 and 60000 milliseconds");
    }
  }

  async authenticate(token: string, requestedAudiences?: string[]): Promise<TokenAuthenticationResult | undefined> {
    const audiences = [...new Set((requestedAudiences?.length ? requestedAudiences : this.apiAudiences))];
    const cacheKey = createHash("sha256").update(token).update("\0").update(JSON.stringify(audiences)).digest("hex");
    const cached = this.cache.get(cacheKey);
    if (cached !== undefined) {
      if (cached.expiresAt > Date.now()) {
        this.cache.delete(cacheKey);
        this.cache.set(cacheKey, cached);
        return cloneResult(cached.result);
      }
      this.cache.delete(cacheKey);
    }

    const pending = this.inFlight.get(cacheKey);
    if (pending !== undefined) return cloneResult(await pending);

    const operation = this.authenticateUncached(token, audiences)
      .then((result) => {
        if (this.cacheTtlMs > 0) {
          this.cache.delete(cacheKey);
          this.cache.set(cacheKey, { expiresAt: Date.now() + this.cacheTtlMs, result: cloneResult(result) });
          while (this.cache.size > 10_000) {
            const oldest = this.cache.keys().next().value as string | undefined;
            if (oldest === undefined) break;
            this.cache.delete(oldest);
          }
        }
        return result;
      })
      .finally(() => this.inFlight.delete(cacheKey));
    this.inFlight.set(cacheKey, operation);
    return cloneResult(await operation);
  }

  async postJson(body: Record<string, unknown>): Promise<unknown> {
    return this.postTokenReview(body);
  }

  private async authenticateUncached(token: string, audiences: string[]): Promise<TokenAuthenticationResult | undefined> {
    const reviewVersion = "authentication.k8s.io/" + this.version;
    const review = await this.postTokenReview({
      apiVersion: reviewVersion,
      kind: "TokenReview",
      spec: {
        token,
        ...(audiences.length === 0 ? {} : { audiences }),
      },
    });
    if (
      !isRecord(review) ||
      review.apiVersion !== reviewVersion ||
      review.kind !== "TokenReview" ||
      !isRecord(review.status) ||
      typeof review.status.authenticated !== "boolean"
    ) {
      throw new ApiError("ServiceUnavailable", "token authentication webhook returned an invalid TokenReview");
    }
    if (!review.status.authenticated) return undefined;

    let responseAudiences: string[];
    try {
      responseAudiences = review.status.audiences === undefined
        ? []
        : stringArray(review.status.audiences, "status.audiences");
    } catch {
      throw new ApiError("ServiceUnavailable", "token authentication webhook returned an invalid TokenReview");
    }

    let acceptedAudiences: string[];
    if (responseAudiences.length > 0) {
      acceptedAudiences = audiences.length === 0
        ? responseAudiences
        : responseAudiences.filter((audience) => audiences.includes(audience));
      if (acceptedAudiences.length === 0) return undefined;
    } else {
      acceptedAudiences = audiences.length === 0
        ? this.apiAudiences
        : audiences.filter((audience) => this.apiAudiences.includes(audience));
      if (audiences.length > 0 && acceptedAudiences.length === 0) return undefined;
    }

    try {
      return { user: userInfo(review.status.user), audiences: [...new Set(acceptedAudiences)] };
    } catch {
      throw new ApiError("ServiceUnavailable", "token authentication webhook returned an invalid TokenReview user");
    }
  }

  private async postTokenReview(body: Record<string, unknown>): Promise<unknown> {
    try {
      return await this.sendTokenReview(body, await this.outboundCredentials());
    } catch (error) {
      if (error instanceof WebhookHttpError && error.statusCode === 401 && this.target.execCredentialProvider !== undefined) {
        this.execCredentialCache = undefined;
        try {
          return await this.sendTokenReview(body, await this.execCredentials());
        } catch {
          throw new ApiError("ServiceUnavailable", "token authentication webhook is unavailable");
        }
      }
      if (error instanceof ApiError) throw error;
      throw new ApiError("ServiceUnavailable", "token authentication webhook is unavailable");
    }
  }

  private async outboundCredentials(): Promise<ExecCredentials> {
    if (this.target.execCredentialProvider !== undefined) return this.execCredentials();
    let token = this.target.token;
    if (this.target.tokenFile !== undefined) {
      try {
        const fileToken = readFileSync(this.target.tokenFile, "utf8").trim();
        if (fileToken !== "") token = fileToken;
      } catch {
        if (token === undefined) throw new ApiError("ServiceUnavailable", "token webhook credentials are unavailable");
      }
    }
    return {
      ...(token === undefined ? {} : { token }),
      ...(this.target.clientCertificate === undefined ? {} : { clientCertificate: this.target.clientCertificate }),
      ...(this.target.clientKey === undefined ? {} : { clientKey: this.target.clientKey }),
    };
  }

  private async execCredentials(): Promise<ExecCredentials> {
    const cached = this.execCredentialCache;
    if (cached !== undefined && (cached.expiresAt === undefined || cached.expiresAt > Date.now())) return cached;
    if (this.execCredentialRefresh !== undefined) return this.execCredentialRefresh;
    const provider = this.target.execCredentialProvider;
    if (provider === undefined) return {};

    const refresh = this.runExecCredentialProvider(provider)
      .then((credentials) => {
        this.execCredentialCache = credentials;
        return credentials;
      })
      .finally(() => {
        this.execCredentialRefresh = undefined;
      });
    this.execCredentialRefresh = refresh;
    return refresh;
  }

  private async runExecCredentialProvider(provider: ExecCredentialProvider): Promise<ExecCredentials> {
    const execInfo = {
      apiVersion: provider.apiVersion,
      kind: "ExecCredential",
      spec: {
        interactive: false,
        ...(provider.provideClusterInfo ? { cluster: provider.clusterInfo } : {}),
      },
    };
    const env: NodeJS.ProcessEnv = { ...process.env, ...provider.env, KUBERNETES_EXEC_INFO: JSON.stringify(execInfo) };
    let output: string;
    try {
      output = await new Promise<string>((resolvePromise, rejectPromise) => {
        executeFile(provider.command, provider.args, {
          env,
          encoding: "utf8",
          timeout: 10_000,
          maxBuffer: 1_048_576,
          windowsHide: true,
        }, (error, stdout) => {
          if (error !== null) {
            rejectPromise(error);
            return;
          }
          resolvePromise(stdout);
        });
      });
    } catch {
      throw new ApiError("ServiceUnavailable", "token webhook exec credential provider failed");
    }

    let response: unknown;
    try {
      response = JSON.parse(output) as unknown;
    } catch {
      throw new ApiError("ServiceUnavailable", "token webhook exec credential provider returned invalid JSON");
    }
    if (!isRecord(response) || response.apiVersion !== provider.apiVersion || response.kind !== "ExecCredential" || !isRecord(response.status)) {
      throw new ApiError("ServiceUnavailable", "token webhook exec credential provider returned an invalid ExecCredential");
    }
    const status = response.status;
    let token: string | undefined;
    let clientCertificateData: string | undefined;
    let clientKeyData: string | undefined;
    try {
      token = optionalString(status.token, "ExecCredential.status.token");
      clientCertificateData = optionalString(status.clientCertificateData, "ExecCredential.status.clientCertificateData");
      clientKeyData = optionalString(status.clientKeyData, "ExecCredential.status.clientKeyData");
    } catch {
      throw new ApiError("ServiceUnavailable", "token webhook exec credential provider returned invalid credentials");
    }
    if ((clientCertificateData === undefined) !== (clientKeyData === undefined)) {
      throw new ApiError("ServiceUnavailable", "token webhook exec credential provider returned an incomplete TLS identity");
    }
    if (token === undefined && clientCertificateData === undefined) {
      throw new ApiError("ServiceUnavailable", "token webhook exec credential provider returned no credentials");
    }

    let expiresAt: number | undefined;
    if (status.expirationTimestamp !== undefined) {
      if (typeof status.expirationTimestamp !== "string") {
        throw new ApiError("ServiceUnavailable", "token webhook exec credential expirationTimestamp is invalid");
      }
      expiresAt = Date.parse(status.expirationTimestamp);
      if (!Number.isFinite(expiresAt) || expiresAt <= Date.now()) {
        throw new ApiError("ServiceUnavailable", "token webhook exec credential has expired");
      }
    }
    return {
      ...(token === undefined ? {} : { token }),
      ...(clientCertificateData === undefined ? {} : { clientCertificate: Buffer.from(clientCertificateData) }),
      ...(clientKeyData === undefined ? {} : { clientKey: Buffer.from(clientKeyData) }),
      ...(expiresAt === undefined ? {} : { expiresAt }),
    };
  }

  private async sendTokenReview(body: Record<string, unknown>, credentials: ExecCredentials): Promise<unknown> {
    const requestBody = Buffer.from(JSON.stringify(body));
    const headers: Record<string, string> = {
      accept: "application/json",
      "content-type": "application/json",
      "content-length": String(requestBody.byteLength),
    };
    if (credentials.token !== undefined) {
      headers.authorization = "Bearer " + credentials.token;
    } else if (this.target.token === undefined && this.target.username !== undefined && this.target.password !== undefined) {
      headers.authorization = "Basic " + Buffer.from(this.target.username + ":" + this.target.password).toString("base64");
    }
    const certificate = credentials.clientCertificate ?? this.target.clientCertificate;
    const key = credentials.clientKey ?? this.target.clientKey;
    if (this.target.url.protocol === "http:" && certificate !== undefined) {
      throw new ApiError("ServiceUnavailable", "token webhook client certificates require an HTTPS server");
    }

    try {
      const responseBody = await new Promise<Buffer>((resolvePromise, rejectPromise) => {
        const onResponse = (response: IncomingMessage): void => {
          const status = response.statusCode ?? 0;
          const declaredLength = Number(response.headers["content-length"] ?? 0);
          if (status < 200 || status >= 300) {
            response.resume();
            rejectPromise(new WebhookHttpError(status));
            return;
          }
          if (Number.isFinite(declaredLength) && declaredLength > 1_048_576) {
            response.destroy(new Error("token webhook response is too large"));
            rejectPromise(new Error("token webhook response is too large"));
            return;
          }
          const chunks: Buffer[] = [];
          let size = 0;
          response.on("data", (chunk: Buffer | string) => {
            const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
            size += buffer.byteLength;
            if (size > 1_048_576) {
              response.destroy(new Error("token webhook response is too large"));
              rejectPromise(new Error("token webhook response is too large"));
              return;
            }
            chunks.push(buffer);
          });
          response.on("end", () => resolvePromise(Buffer.concat(chunks)));
          response.on("aborted", () => rejectPromise(new Error("token webhook response ended early")));
          response.on("error", rejectPromise);
        };
        const commonOptions = {
          method: "POST",
          headers,
          signal: AbortSignal.timeout(this.timeoutMs),
        };
        const request = this.target.url.protocol === "https:"
          ? httpsRequest(this.target.url, {
            ...commonOptions,
            ...(this.target.ca === undefined ? {} : { ca: this.target.ca }),
            ...(certificate === undefined ? {} : { cert: certificate }),
            ...(key === undefined ? {} : { key }),
            ...(this.target.serverName === undefined ? {} : { servername: this.target.serverName }),
            rejectUnauthorized: !this.target.insecureSkipTlsVerify,
          }, onResponse)
          : httpRequest(this.target.url, commonOptions, onResponse);
        request.on("error", rejectPromise);
        request.end(requestBody);
      });
      return JSON.parse(responseBody.toString("utf8")) as unknown;
    } catch (error) {
      if (error instanceof WebhookHttpError) throw error;
      throw error;
    }
  }
}

export class KubeconfigWebhookClient {
  private readonly client: TokenWebhookAuthenticator;

  constructor(configFile: string, timeoutMs = 10_000) {
    this.client = new TokenWebhookAuthenticator({ configFile, timeoutMs, cacheTtlMs: 0 });
  }

  postJson(body: Record<string, unknown>): Promise<unknown> {
    return this.client.postJson(body);
  }
}
