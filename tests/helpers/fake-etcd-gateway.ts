import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

type JsonObject = Record<string, unknown>;

interface StoredValue {
  key: string;
  value?: string;
  create_revision: string;
  mod_revision: string;
  lease?: string;
}

interface Watcher {
  key: string;
  rangeEnd: string;
  startRevision: bigint;
  response: ServerResponse;
}

interface PlannedResponse {
  path: string;
  status: number;
  body: JsonObject | string;
}

function object(value: unknown): JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? value as JsonObject : {};
}

function array(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function decode(value: unknown): string {
  return typeof value === "string" ? Buffer.from(value, "base64").toString("utf8") : "";
}

function encode(value: string): string {
  return Buffer.from(value, "utf8").toString("base64");
}

function compareKeys(left: string, right: string): number {
  return Buffer.compare(Buffer.from(left, "utf8"), Buffer.from(right, "utf8"));
}

async function readJson(request: IncomingMessage): Promise<JsonObject> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(Buffer.from(chunk));
  return object(JSON.parse(Buffer.concat(chunks).toString("utf8")) as unknown);
}

export class FakeEtcdGateway {
  private readonly server: Server;
  private readonly values = new Map<string, StoredValue>();
  private readonly versions = new Map<string, Array<{ revision: bigint; value?: StoredValue }>>();
  private readonly watchers = new Set<Watcher>();
  private readonly plannedResponses: PlannedResponse[] = [];
  private readonly authorizations: string[] = [];
  private revision = 1n;
  private nextLease = 100;
  private watchCountValue = 0;
  private missingLeaseFailures = 0;
  private transactionConflicts = 0;

  constructor() {
    this.server = createServer((request, response) => {
      void this.handle(request, response).catch((error: unknown) => {
        this.writeJson(response, 500, { message: error instanceof Error ? error.message : String(error) });
      });
    });
  }

  get watchCount(): number {
    return this.watchCountValue;
  }

  get activeWatchCount(): number {
    return this.watchers.size;
  }

  async listen(): Promise<string> {
    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => reject(error);
      this.server.once("error", onError);
      this.server.listen(0, "127.0.0.1", () => {
        this.server.removeListener("error", onError);
        resolve();
      });
    });
    const address = this.server.address() as AddressInfo | null;
    if (address === null || typeof address === "string") throw new Error("fake etcd gateway did not bind a TCP port");
    return `http://127.0.0.1:${address.port}`;
  }

  async close(): Promise<void> {
    for (const watcher of this.watchers) watcher.response.end();
    this.server.closeAllConnections();
    await new Promise<void>((resolve, reject) => {
      this.server.close((error) => error ? reject(error) : resolve());
    });
  }

  failNext(path: string, status: number, body: JsonObject | string): void {
    this.plannedResponses.push({ path, status, body });
  }

  failMissingEventLeaseOnce(count = 1): void {
    this.missingLeaseFailures += count;
  }

  failNextTransactionPrecondition(): void {
    this.transactionConflicts += 1;
  }

  seed(key: string, value: string | undefined, revision = "1"): void {
    const parsedRevision = BigInt(revision);
    if (parsedRevision > this.revision) this.revision = parsedRevision;
    const stored: StoredValue = {
      key,
      ...(value === undefined ? {} : { value }),
      create_revision: revision,
      mod_revision: revision,
    };
    this.values.set(key, stored);
    this.recordVersion(key, parsedRevision, stored);
  }

  value(key: string): StoredValue | undefined {
    const stored = this.values.get(key);
    return stored === undefined ? undefined : { ...stored };
  }

  countRequests(path: string): number {
    return this.requestCounts.get(path) ?? 0;
  }

  authorizationHeaders(): string[] {
    return [...this.authorizations];
  }

  async waitForWatchCount(count: number, timeoutMs = 2_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (this.watchCountValue < count) {
      if (Date.now() >= deadline) throw new Error(`fake etcd received ${this.watchCountValue} watches, expected ${count}`);
      await new Promise<void>((resolve) => setTimeout(resolve, 5));
    }
  }

  closeWatches(): void {
    for (const watcher of this.watchers) watcher.response.end();
  }

  compactWatches(revision: string): void {
    for (const watcher of this.watchers) {
      watcher.response.write(JSON.stringify({ result: { canceled: true, compact_revision: revision } }) + "\n");
    }
  }

  sendWatchMessage(message: JsonObject): void {
    this.sendWatchMessages([message]);
  }

  sendWatchMessages(messages: JsonObject[]): void {
    const line = messages.map((message) => JSON.stringify(message)).join("\n") + "\n";
    for (const watcher of this.watchers) watcher.response.write(line);
  }

  sendWatchText(text: string): void {
    const line = text.endsWith("\n") ? text : text + "\n";
    for (const watcher of this.watchers) watcher.response.write(line);
  }

  private readonly requestCounts = new Map<string, number>();

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const path = request.url ?? "";
    this.requestCounts.set(path, (this.requestCounts.get(path) ?? 0) + 1);
    if (typeof request.headers.authorization === "string") this.authorizations.push(request.headers.authorization);
    const body = await readJson(request);
    const plannedIndex = this.plannedResponses.findIndex((planned) => planned.path === path);
    if (plannedIndex >= 0) {
      const planned = this.plannedResponses.splice(plannedIndex, 1)[0];
      if (planned !== undefined) this.writeJson(response, planned.status, planned.body);
      return;
    }
    if (path === "/v3/kv/range") {
      this.range(body, response);
      return;
    }
    if (path === "/v3/kv/txn") {
      this.transaction(body, response);
      return;
    }
    if (path === "/v3/lease/grant") {
      this.writeJson(response, 200, { ID: String(this.nextLease++) });
      return;
    }
    if (path === "/v3/watch") {
      this.openWatch(body, response);
      return;
    }
    this.writeJson(response, 404, { message: "unknown fake etcd endpoint" });
  }

  private range(body: JsonObject, response: ServerResponse): void {
    const requestedRevision = typeof body.revision === "string" ? body.revision : undefined;
    if (requestedRevision !== undefined && /^\d+$/.test(requestedRevision) && BigInt(requestedRevision) > this.revision) {
      this.writeJson(response, 400, { message: "etcdserver: mvcc: required revision is a future revision" });
      return;
    }
    const key = decode(body.key);
    const end = typeof body.range_end === "string" ? decode(body.range_end) : undefined;
    const values = requestedRevision === undefined ? [...this.values.values()] : [...this.versions.values()].flatMap((versions) => {
      const version = versions.findLast((entry) => entry.revision <= BigInt(requestedRevision));
      return version?.value === undefined ? [] : [version.value];
    });
    const matches = values.filter((entry) => end === undefined
      ? entry.key === key
      : entry.key >= key && (end === "\u0000" || entry.key < end));
    matches.sort((left, right) => compareKeys(left.key, right.key));
    const limit = typeof body.limit === "string" ? Number(body.limit) : 0;
    const page = limit > 0 ? matches.slice(0, limit) : matches;
    const result: JsonObject = {
      header: { revision: this.revision.toString() },
      count: String(matches.length),
      more: page.length < matches.length,
    };
    if (body.count_only !== true) result.kvs = page.map((entry) => this.toKeyValue(entry));
    this.writeJson(response, 200, result);
  }

  private transaction(body: JsonObject, response: ServerResponse): void {
    const success = array(body.success).map(object);
    const usesLease = success.some((operation) => {
      const put = object(operation.request_put);
      return put.lease !== undefined;
    });
    if (usesLease && this.missingLeaseFailures > 0) {
      this.missingLeaseFailures -= 1;
      this.writeJson(response, 400, { message: "etcdserver: requested lease not found" });
      return;
    }

    const comparisons = array(body.compare).map(object);
    const succeeded = this.transactionConflicts > 0
      ? this.failTransactionPrecondition(comparisons)
      : comparisons.every((comparison) => {
      const key = decode(comparison.key);
      const existing = this.values.get(key);
      if (comparison.target === "CREATE") {
        return (existing?.create_revision ?? "0") === String(comparison.create_revision ?? "0");
      }
      if (comparison.target === "MOD") return existing?.mod_revision === String(comparison.mod_revision);
      if (comparison.target === "VERSION") return false;
      return false;
    });
    if (this.transactionConflicts > 0) this.transactionConflicts -= 1;
    if (!succeeded) {
      this.writeJson(response, 200, { header: { revision: this.revision.toString() }, succeeded: false });
      return;
    }

    const hasMutation = success.some((operation) => operation.request_put !== undefined || operation.request_delete_range !== undefined);
    if (hasMutation) this.revision += 1n;
    for (const operation of success) {
      const put = object(operation.request_put);
      if (Object.keys(put).length > 0) {
        const key = decode(put.key);
        const previous = this.values.get(key);
        const stored: StoredValue = {
          key,
          value: String(put.value ?? ""),
          create_revision: previous?.create_revision ?? this.revision.toString(),
          mod_revision: this.revision.toString(),
          ...(put.lease === undefined ? {} : { lease: String(put.lease) }),
        };
        this.values.set(key, stored);
        this.recordVersion(key, this.revision, stored);
        this.publish(key, stored, previous, this.revision);
        continue;
      }
      const deletion = object(operation.request_delete_range);
      if (Object.keys(deletion).length > 0) {
        const key = decode(deletion.key);
        const previous = this.values.get(key);
        if (previous !== undefined) {
          this.values.delete(key);
          this.recordVersion(key, this.revision);
          this.publish(key, undefined, previous, this.revision);
        }
      }
    }
    const responses = success.map((operation) => {
      if (operation.request_range === undefined) return operation.request_put === undefined ? { response_delete_range: {} } : { response_put: {} };
      const stored = this.values.get(decode(object(operation.request_range).key));
      return { response_range: stored === undefined ? {} : { kvs: [this.toKeyValue(stored)], count: "1" } };
    });
    this.writeJson(response, 200, { header: { revision: this.revision.toString() }, succeeded: true, responses });
  }

  private openWatch(body: JsonObject, response: ServerResponse): void {
    const request = object(body.create_request);
    const watcher: Watcher = {
      key: decode(request.key),
      rangeEnd: decode(request.range_end),
      startRevision: typeof request.start_revision === "string" ? BigInt(request.start_revision) : 0n,
      response,
    };
    this.watchers.add(watcher);
    this.watchCountValue += 1;
    response.writeHead(200, { "content-type": "application/json" });
    response.write(JSON.stringify({ result: { created: true, header: { revision: this.revision.toString() } } }) + "\n");
    response.once("close", () => this.watchers.delete(watcher));
    if (watcher.startRevision > 0n) this.replay(watcher);
  }

  // Like etcd, send the retained events from the start revision before any live ones.
  private replay(watcher: Watcher): void {
    const events: Array<{ revision: bigint; event: JsonObject }> = [];
    for (const [key, versions] of this.versions) {
      if (key < watcher.key || key >= watcher.rangeEnd) continue;
      versions.forEach(({ revision, value }, index) => {
        if (revision >= watcher.startRevision) events.push({ revision, event: this.watchEvent(key, value, versions[index - 1]?.value, revision) });
      });
    }
    events.sort((left, right) => left.revision < right.revision ? -1 : left.revision > right.revision ? 1 : 0);
    if (events.length === 0) return;
    watcher.response.write(JSON.stringify({ result: { header: { revision: this.revision.toString() }, events: events.map(({ event }) => event) } }) + "\n");
  }

  private publish(key: string, current: StoredValue | undefined, previous: StoredValue | undefined, revision: bigint): void {
    const event = this.watchEvent(key, current, previous, revision);
    for (const watcher of this.watchers) {
      if (revision < watcher.startRevision || key < watcher.key || key >= watcher.rangeEnd) continue;
      watcher.response.write(JSON.stringify({ result: { header: { revision: revision.toString() }, events: [event] } }) + "\n");
    }
  }

  private watchEvent(key: string, current: StoredValue | undefined, previous: StoredValue | undefined, revision: bigint): JsonObject {
    return current === undefined
      ? { type: "DELETE", kv: { key: encode(key), mod_revision: revision.toString() }, ...(previous === undefined ? {} : { prev_kv: this.toKeyValue(previous) }) }
      : { type: "PUT", kv: this.toKeyValue(current), ...(previous === undefined ? {} : { prev_kv: this.toKeyValue(previous) }) };
  }

  private recordVersion(key: string, revision: bigint, value?: StoredValue): void {
    const versions = this.versions.get(key) ?? [];
    versions.push({ revision, value });
    this.versions.set(key, versions);
  }

  private toKeyValue(value: StoredValue): JsonObject {
    return {
      key: encode(value.key),
      ...(value.value === undefined ? {} : { value: value.value }),
      create_revision: value.create_revision,
      mod_revision: value.mod_revision,
    };
  }

  private failTransactionPrecondition(comparisons: JsonObject[]): boolean {
    return comparisons.length === 0;
  }

  private writeJson(response: ServerResponse, status: number, value: JsonObject | string): void {
    if (response.destroyed) return;
    response.writeHead(status, { "content-type": "application/json" });
    response.end(typeof value === "string" ? value : JSON.stringify(value));
  }
}
