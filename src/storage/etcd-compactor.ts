export const defaultEtcdCompactionIntervalMs = 5 * 60 * 1_000;

type EtcdRequest = (path: string, body: Record<string, unknown>, signal: AbortSignal) => Promise<unknown>;

interface CompactState {
  version: bigint;
  revision: bigint;
}

interface CompactTransaction {
  header?: { revision?: string };
  succeeded?: boolean;
  responses?: Array<{ response_range?: { kvs?: Array<{ version?: string }> } }>;
}

const compactKey = Buffer.from("compact_rev_key").toString("base64");

function parseRevision(value: string | undefined): bigint {
  if (value === undefined || !/^\d+$/.test(value)) throw new Error("etcd returned an invalid compaction revision");
  return BigInt(value);
}

export function validateEtcdCompactionInterval(value = defaultEtcdCompactionIntervalMs): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > 2_147_483_647) {
    throw new Error("etcd compaction interval must be between 0 and 2147483647 milliseconds");
  }
  return value;
}

export async function compactEtcd(request: EtcdRequest, state: CompactState, signal: AbortSignal): Promise<void> {
  const transaction = await request("/v3/kv/txn", {
    compare: [{ key: compactKey, target: "VERSION", version: state.version.toString(), result: "EQUAL" }],
    success: [{ request_put: { key: compactKey, value: Buffer.from(state.revision.toString()).toString("base64") } }],
    failure: [{ request_range: { key: compactKey } }],
  }, signal) as CompactTransaction;
  const currentRevision = parseRevision(transaction.header?.revision);
  if (transaction.succeeded !== true) {
    const key = transaction.responses?.[0]?.response_range?.kvs?.[0];
    state.version = key === undefined ? 0n : parseRevision(key.version);
    state.revision = currentRevision;
    return;
  }
  const previousRevision = state.revision;
  state.version += 1n;
  state.revision = currentRevision;
  if (previousRevision !== 0n) {
    await request("/v3/kv/compaction", { revision: previousRevision.toString() }, signal);
  }
}

export class EtcdCompactor {
  private readonly interval: number;
  private readonly abort = new AbortController();
  private readonly state: CompactState = { version: 0n, revision: 0n };
  private timer: NodeJS.Timeout | undefined;
  private running: Promise<void> | undefined;
  private started = false;

  constructor(private readonly request: EtcdRequest, intervalMs?: number) {
    this.interval = validateEtcdCompactionInterval(intervalMs);
  }

  start(): void {
    if (this.started || this.abort.signal.aborted) return;
    this.started = true;
    this.schedule();
  }

  async close(): Promise<void> {
    this.abort.abort();
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    await this.running;
  }

  private schedule(): void {
    if (this.interval === 0 || this.abort.signal.aborted) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.running = this.run();
    }, this.interval);
    this.timer.unref();
  }

  private async run(): Promise<void> {
    try {
      await compactEtcd(this.request, this.state, this.abort.signal);
    } catch (error) {
      if (!this.abort.signal.aborted) console.error("etcd compaction failed", error);
    } finally {
      this.schedule();
    }
  }
}
