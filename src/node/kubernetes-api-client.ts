import { isRecord } from "../api/types.js";
import type { KubernetesObject } from "../api/types.js";
import { KubernetesApiError } from '../error-definitions.js';
import { listPages } from "./list-pages.js";

export { KubernetesApiError } from '../error-definitions.js';

export interface KubernetesList<T = KubernetesObject> {
  apiVersion?: string;
  kind?: string;
  metadata?: { resourceVersion?: string; continue?: string; remainingItemCount?: number; [key: string]: unknown };
  items: T[];
}

export interface KubernetesWatchEvent {
  type: "ADDED" | "MODIFIED" | "DELETED" | "BOOKMARK" | "ERROR" | string;
  object: unknown;
}

export type KubernetesListWatchEvent<T = KubernetesObject> =
  | { type: "SNAPSHOT"; resourceVersion: string; items: T[] }
  | { type: "ADDED" | "MODIFIED" | "DELETED"; resourceVersion: string; object: T }
  | { type: "BOOKMARK"; resourceVersion: string };

interface KubernetesStatusBody {
  kind?: unknown;
  code?: unknown;
  reason?: unknown;
  message?: unknown;
  details?: unknown;
}

function statusError(statusCode: number, value: unknown): KubernetesApiError {
  const status = isRecord(value) ? value as KubernetesStatusBody : {};
  const reason = typeof status.reason === "string" ? status.reason : "Unknown";
  const message = typeof status.message === "string" ? status.message : `API request failed with HTTP ${statusCode}`;
  const causes = isRecord(status.details) && Array.isArray(status.details.causes)
    ? status.details.causes.filter(isRecord).flatMap((cause) => {
        const field = typeof cause.field === "string" ? cause.field : "";
        const detail = typeof cause.message === "string" ? cause.message : "";
        return field || detail ? [`${field}${field && detail ? ": " : ""}${detail}`] : [];
      }) : [];
  return new KubernetesApiError(statusCode, reason, causes.length ? `${message}: ${causes.join("; ")}` : message);
}

async function readJson(response: Response): Promise<unknown> {
  const body = await response.text();
  if (body === "") return {};
  try {
    return JSON.parse(body) as unknown;
  } catch {
    // A proxy may send plain text or HTML. Keep the HTTP status for retry and expiry handling.
    if (!response.ok) return {};
    throw new Error(`Kubernetes API returned invalid JSON with HTTP ${response.status}`);
  }
}

function watchResourceVersion(value: unknown): string | undefined {
  if (!isRecord(value) || !isRecord(value.metadata)) return undefined;
  return typeof value.metadata.resourceVersion === "string" ? value.metadata.resourceVersion : undefined;
}

function isWatchEvent(value: unknown): value is KubernetesWatchEvent {
  return isRecord(value) && typeof value.type === "string" && Object.hasOwn(value, "object");
}

function parseWatchEvent(line: string, atEof = false): KubernetesWatchEvent {
  let value: unknown;
  try {
    value = JSON.parse(line);
  } catch (error) {
    // A clean EOF can still cut through an event. A newline ends a complete record.
    if (atEof && line.startsWith("{")) throw new TypeError("Kubernetes watch ended mid-event", { cause: error });
    throw error;
  }
  if (!isWatchEvent(value)) throw new Error("Kubernetes API returned an invalid watch event");
  if (value.type === "ERROR") {
    const status = value.object;
    throw statusError(isRecord(status) && typeof status.code === "number" ? status.code : 500, status);
  }
  return value;
}

function isRetryable(error: unknown): boolean {
  if (error instanceof KubernetesApiError) return error.statusCode === 429 || error.statusCode >= 500;
  return error instanceof TypeError || error instanceof DOMException;
}

function waitForRetry(delayMs: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolvePromise) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", finish);
      resolvePromise();
    };
    const timer = setTimeout(finish, delayMs);
    signal.addEventListener("abort", finish, { once: true });
  });
}

export interface KubernetesApiClientOptions {
  requestTimeoutMs?: number;
  /** Transport for requests, watches and reconnects made by this client. */
  fetch?: (url: URL, init: RequestInit) => Promise<Response>;
}

export class KubernetesApiClient {
  private readonly requestTimeoutMs: number;
  private readonly transport: KubernetesApiClientOptions["fetch"];
  private readonly baseUrl: URL;

  constructor(
    endpoint: string,
    private readonly bearerToken: string,
    options: number | KubernetesApiClientOptions = 15_000,
  ) {
    const requestTimeoutMs = typeof options === "number" ? options : options.requestTimeoutMs ?? 15_000;
    this.requestTimeoutMs = requestTimeoutMs;
    this.transport = typeof options === "number" ? undefined : options.fetch;
    if (this.transport !== undefined && typeof this.transport !== "function") throw new Error("Kubernetes API fetch must be a function");
    const baseUrl = new URL(endpoint);
    if (baseUrl.protocol !== "http:" && baseUrl.protocol !== "https:") {
      throw new Error("Kubernetes API endpoint must use HTTP or HTTPS");
    }
    if (baseUrl.username !== "" || baseUrl.password !== "" || baseUrl.search !== "" || baseUrl.hash !== "") {
      throw new Error("Kubernetes API endpoint must not include credentials, a query, or a fragment");
    }
    baseUrl.pathname = "/";
    this.baseUrl = baseUrl;
    if (bearerToken.trim() === "") throw new Error("Kubernetes node API bearer token must not be empty");
    if (!Number.isSafeInteger(requestTimeoutMs) || requestTimeoutMs <= 0) {
      throw new Error("Kubernetes API request timeout must be a positive integer number of milliseconds");
    }
  }

  async get<T = KubernetesObject>(path: string, signal?: AbortSignal): Promise<T> {
    return this.request<T>(path, { method: "GET" }, signal);
  }

  async list<T = KubernetesObject>(path: string, signal?: AbortSignal): Promise<KubernetesList<T>> {
    return this.get<KubernetesList<T>>(path, signal);
  }

  /**
   * Read one snapshot on demand. Set limit in the path to override the default of 500.
   * If the snapshot expires, discard partial results and restart the list on HTTP 410.
   */
  listPages<T = KubernetesObject>(path: string, signal?: AbortSignal): AsyncGenerator<KubernetesList<T>> {
    return listPages<T>(this, path, signal);
  }

  /**
   * Replace local state on each SNAPSHOT, then apply changes by key. Reconnects
   * can replay changes at the last revision. Expired revisions trigger a new snapshot.
   */
  async *listAndWatch<T = KubernetesObject>(path: string, signal: AbortSignal): AsyncGenerator<KubernetesListWatchEvent<T>> {
    const url = this.url(path);
    const selectors = Object.fromEntries(url.searchParams);
    const keys = Object.keys(selectors);
    if (url.searchParams.size !== keys.length || keys.some(key => !["limit", "labelSelector", "fieldSelector"].includes(key))) {
      throw new Error("listAndWatch accepts only limit, labelSelector and fieldSelector once each");
    }
    delete selectors.limit;

    let retryDelayMs = 250;
    while (!signal.aborted) {
      try {
        let resourceVersion: string | undefined;
        // Release the snapshot before the long-lived watch starts.
        {
          const items: T[] = [];
          for await (const page of this.listPages<T>(path, signal)) {
            resourceVersion = page.metadata?.resourceVersion;
            for (const item of page.items) items.push(item);
          }
          if (signal.aborted) return;
          if (typeof resourceVersion !== "string" || !resourceVersion) throw new Error("List is missing its resource version");
          yield { type: "SNAPSHOT", resourceVersion, items };
        }
        const query = { ...selectors, resourceVersion };
        for await (const event of this.watch(url.pathname, query, signal, { restartOnExpired: true, replayLastRevision: true })) {
          if (signal.aborted) return;
          const version = watchResourceVersion(event.object);
          if (!version) throw new Error("Watch event is missing its resource version");
          retryDelayMs = 250;
          if (event.type === "BOOKMARK") {
            yield { type: "BOOKMARK", resourceVersion: version };
          } else if (event.type === "ADDED" || event.type === "MODIFIED" || event.type === "DELETED") {
            yield { type: event.type, resourceVersion: version, object: event.object as T };
          } else {
            throw new Error("Unexpected Kubernetes watch event: " + event.type);
          }
        }
        return;
      } catch (error) {
        if (signal.aborted) return;
        if (!(error instanceof KubernetesApiError) || error.statusCode !== 410) throw error;
        await waitForRetry(retryDelayMs, signal);
        retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
      }
    }
  }

  async create<T = KubernetesObject>(path: string, value: unknown, signal?: AbortSignal): Promise<T> {
    return this.request<T>(path, { method: "POST", body: JSON.stringify(value) }, signal);
  }

  async delete<T = KubernetesObject>(path: string, options: unknown = {}, signal?: AbortSignal): Promise<T> {
    return this.request<T>(path, {
      method: "DELETE",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(options),
    }, signal);
  }

  async patch<T = KubernetesObject>(path: string, value: unknown, signal?: AbortSignal): Promise<T> {
    return this.request<T>(path, {
      method: "PATCH",
      headers: { "content-type": "application/merge-patch+json" },
      body: JSON.stringify(value),
    }, signal);
  }

  /** Apply one resource from an object or a rendered JSON or YAML document. */
  async apply<T = KubernetesObject>(path: string, value: unknown, fieldManager: string, signal?: AbortSignal): Promise<T> {
    // The API accepts the first YAML document. Catch a whole chart sent to one
    // resource URL while keeping single-line JSON on the direct path.
    if (typeof value === "string" && /[\r\n]\uFEFF?(?:---|\.\.\.)(?=\s|$)/.test(value)) {
      const { hasMultipleYamlDocuments } = await import("../util/go-yaml.js");
      if (hasMultipleYamlDocuments(value)) throw new Error("Apply one Kubernetes resource per request");
    }
    const url = this.url(path);
    url.searchParams.set("fieldManager", fieldManager);
    return this.request<T>(url.pathname + url.search, {
      method: "PATCH",
      headers: { "content-type": "application/apply-patch+yaml" },
      body: typeof value === "string" ? value : JSON.stringify(value),
    }, signal);
  }

  async patchStatus<T = KubernetesObject>(
    path: string,
    resourceVersion: string | undefined,
    status: Record<string, unknown>,
    signal?: AbortSignal,
  ): Promise<T> {
    const url = this.url(path);
    url.pathname = url.pathname.replace(/\/+$/, "") + "/status";
    return this.patch<T>(url.pathname + url.search, {
      metadata: resourceVersion === undefined ? {} : { resourceVersion },
      status,
    }, signal);
  }

  async *watch(
    path: string,
    query: Record<string, string>,
    signal: AbortSignal,
    options: { restartOnExpired?: boolean; replayLastRevision?: boolean; onRetry?: (error: unknown) => void } = {},
  ): AsyncGenerator<KubernetesWatchEvent> {
    const base = this.url(path);
    for (const [key, value] of Object.entries(query)) base.searchParams.set(key, value);
    base.searchParams.set("watch", "true");
    base.searchParams.set("allowWatchBookmarks", "true");
    base.searchParams.set("timeoutSeconds", "300");
    let resourceVersion = base.searchParams.get("resourceVersion") ?? undefined;
    if (options.replayLastRevision && !resourceVersion) throw new Error("Replaying watch revisions requires a starting resource version");
    const initial = base.searchParams.get("sendInitialEvents");
    const sendInitialEvents = initial === null ? undefined : initial !== "0" && initial.toLowerCase() !== "false";
    let awaitingSnapshot = sendInitialEvents ?? (!resourceVersion || resourceVersion === "0");
    let retryDelayMs = 250;

    while (!signal.aborted) {
      let observedVersion = resourceVersion;
      const observe = (event: KubernetesWatchEvent): void => {
        retryDelayMs = 250;
        const next = watchResourceVersion(event.object);
        if (!next) return;
        // Synthetic ADDED events carry individual object versions in key order.
        // Only the bookmark checkpoints the entire initial snapshot.
        if (awaitingSnapshot) {
          if (event.type !== "BOOKMARK") return;
          awaitingSnapshot = false;
        }
        if (!options.replayLastRevision || event.type === "BOOKMARK") resourceVersion = next;
        // Several objects can share a revision. Replay the last revision on
        // reconnect until a later revision or bookmark confirms it is complete.
        else if (next !== observedVersion) resourceVersion = observedVersion;
        observedVersion = next;
      };
      const url = new URL(base);
      const parameters = url.searchParams;
      if (sendInitialEvents && !awaitingSnapshot) {
        parameters.delete("sendInitialEvents");
        parameters.delete("resourceVersionMatch");
      }
      if (resourceVersion !== undefined) parameters.set("resourceVersion", resourceVersion);
      else parameters.delete("resourceVersion");

      try {
        const response = await (this.transport ?? fetch)(url, {
          headers: this.headers({ accept: "application/json;stream=watch" }),
          signal,
          cache: "no-store",
        });
        if (response.status === 410) {
          await response.body?.cancel();
          throw new KubernetesApiError(410, "Expired", "Kubernetes watch resource version expired");
        }
        if (!response.ok) {
          throw statusError(response.status, await readJson(response));
        }
        if (response.body === null) throw new Error("Kubernetes watch response has no body");

        // Only scan newly arrived text. A ConfigMap can span thousands of chunks.
        const decoder = new TextDecoder("utf-8", { fatal: true });
        const fragments: string[] = [];
        for await (const chunk of response.body) {
          if (signal.aborted) return;
          let text: string;
          try {
            text = decoder.decode(chunk, { stream: true });
          } catch (cause) {
            throw new Error("Kubernetes watch returned invalid UTF-8", { cause });
          }
          let start = 0;
          for (let end = text.indexOf("\n"); end >= 0; end = text.indexOf("\n", start)) {
            let line = text.slice(start, end);
            start = end + 1;
            if (fragments.length > 0) {
              fragments.push(line);
              line = fragments.join("");
              fragments.length = 0;
            }
            line = line.trim();
            if (line !== "") {
              const event = parseWatchEvent(line);
              observe(event);
              yield event;
              if (signal.aborted) return;
            }
          }
          if (start < text.length) fragments.push(text.slice(start));
        }
        // An incomplete code point at EOF is a truncated stream. Retry like partial JSON.
        fragments.push(decoder.decode());
        const tail = fragments.join("").trim();
        if (!signal.aborted && tail !== "") {
          const event = parseWatchEvent(tail, true);
          observe(event);
          yield event;
        }
      } catch (error) {
        if (signal.aborted) return;
        if (error instanceof KubernetesApiError && error.statusCode === 410) {
          if (options.restartOnExpired) throw error;
          resourceVersion = undefined;
          awaitingSnapshot = sendInitialEvents ?? true;
          retryDelayMs = 250;
        } else if (!isRetryable(error)) throw error;
        else options.onRetry?.(error);
        await waitForRetry(retryDelayMs, signal);
        retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
        continue;
      }

      if (!signal.aborted) await waitForRetry(retryDelayMs, signal);
      retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
    }
  }

  private async request<T>(path: string, init: RequestInit, signal?: AbortSignal): Promise<T> {
    const timeout = AbortSignal.timeout(this.requestTimeoutMs);
    const requestSignal = signal === undefined ? timeout : AbortSignal.any([signal, timeout]);
    const response = await (this.transport ?? fetch)(this.url(path), {
      ...init,
      headers: this.headers(init.headers),
      signal: requestSignal,
      cache: "no-store",
    });
    const value = await readJson(response);
    if (!response.ok) throw statusError(response.status, value);
    return value as T;
  }

  private url(path: string): URL {
    const relativePath = path.replace(/^\/+/, "");
    return new URL(relativePath, this.baseUrl);
  }

  private headers(extra?: HeadersInit): Headers {
    const headers = new Headers(extra);
    headers.set("authorization", "Bearer " + this.bearerToken);
    headers.set("accept", headers.get("accept") ?? "application/json");
    if (!headers.has("content-type")) headers.set("content-type", "application/json");
    return headers;
  }
}
