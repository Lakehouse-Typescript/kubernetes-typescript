interface WatchStream {
  abort(error: Error): void;
  // Set once etcd has answered the request for the stream.
  open: boolean;
}

interface EndpointState {
  readonly url: string;
  available: boolean;
  failures: number;
  lastSuccessAt: number;
  recheck?: NodeJS.Timeout;
  readonly watches: Set<WatchStream>;
  watchCheck?: NodeJS.Timeout;
  checking: boolean;
}

export interface EtcdEndpointPoolOptions {
  // Complete a linearizable read, so a member that lost its quorum also fails.
  probe(endpoint: string, signal: AbortSignal): Promise<void>;
  probeIntervalMs: number;
  probeTimeoutMs: number;
}

const maxRecheckDelayMs = 15_000;

// Prefer endpoints that answer. A stopped or partitioned member keeps accepting
// connections, so requests and watches on it would otherwise wait for a timeout.
export class EtcdEndpointPool {
  private readonly states: EndpointState[];
  private readonly closing = new AbortController();
  private next = 0;

  constructor(endpoints: readonly string[], private readonly options: EtcdEndpointPoolOptions) {
    this.states = endpoints.map((url) => ({
      url, available: true, failures: 0, lastSuccessAt: Number.NEGATIVE_INFINITY, watches: new Set(), checking: false,
    }));
  }

  // Unavailable endpoints stay at the end as a last resort. All of them fail for a moment while a
  // leader is elected. Try the one that answered last first, since a dead one costs a full timeout.
  candidates(): string[] {
    const start = this.next++ % this.states.length;
    const rotated = [...this.states.slice(start), ...this.states.slice(0, start)];
    const unavailable = rotated.filter((state) => !state.available)
      .sort((left, right) => left.lastSuccessAt === right.lastSuccessAt ? 0 : right.lastSuccessAt - left.lastSuccessAt);
    return [...rotated.filter((state) => state.available), ...unavailable].map((state) => state.url);
  }

  // Rotation alone can place every stream on one member, because each watch also sends reads.
  watchCandidate(): string {
    const [first, ...others] = this.candidates().map((url) => this.state(url)!);
    return others.reduce((best, state) => state.available && state.watches.size < best.watches.size ? state : best, first!).url;
  }

  succeeded(endpoint: string): void {
    const state = this.state(endpoint);
    if (state === undefined) return;
    state.lastSuccessAt = Date.now();
    state.failures = 0;
    clearTimeout(state.recheck);
    state.recheck = undefined;
    if (state.available) return;
    state.available = true;
    // Streams that were waiting for a dead endpoint as a last resort can use this one.
    for (const other of this.states) {
      if (!other.available) this.abortWatches(other, new Error("another etcd endpoint is available"), (stream) => !stream.open);
    }
  }

  failed(endpoint: string): void {
    const state = this.state(endpoint);
    if (state === undefined || this.closing.signal.aborted) return;
    if (state.watches.size > 0) void this.checkWatches(state);
    if (this.states.length === 1) return;
    state.available = false;
    if (state.recheck !== undefined) return;
    state.recheck = setTimeout(() => {
      state.recheck = undefined;
      void this.probe(state).then((alive) => alive ? this.succeeded(endpoint) : this.failed(endpoint));
    }, Math.min(1_000 * 2 ** state.failures++, maxRecheckDelayMs));
    state.recheck.unref();
  }

  // Check the endpoint while a stream uses it. An idle stream looks the same as a dead one.
  watch(endpoint: string, abort: WatchStream["abort"]): { opened(): void; release(): void } {
    const state = this.state(endpoint);
    const stream: WatchStream = { abort, open: false };
    const opened = (): void => { stream.open = true; };
    if (state === undefined || this.closing.signal.aborted) return { opened, release: () => undefined };
    state.watches.add(stream);
    this.scheduleWatchCheck(state);
    return { opened, release: () => {
      state.watches.delete(stream);
      if (state.watches.size > 0) return;
      clearTimeout(state.watchCheck);
      state.watchCheck = undefined;
    } };
  }

  close(): void {
    this.closing.abort();
    for (const state of this.states) {
      clearTimeout(state.recheck);
      clearTimeout(state.watchCheck);
      state.watches.clear();
    }
  }

  private state(endpoint: string): EndpointState | undefined {
    return this.states.find((state) => state.url === endpoint);
  }

  private abortWatches(state: EndpointState, error: Error, matches: (stream: WatchStream) => boolean = () => true): void {
    for (const stream of [...state.watches]) {
      if (!matches(stream)) continue;
      state.watches.delete(stream);
      stream.abort(error);
    }
  }

  private scheduleWatchCheck(state: EndpointState): void {
    if (state.watchCheck !== undefined || state.watches.size === 0 || this.closing.signal.aborted) return;
    const interval = this.options.probeIntervalMs;
    // Requests show that the endpoint serves consistent reads. Probe only once they stop.
    const remaining = state.lastSuccessAt + interval - Date.now();
    state.watchCheck = setTimeout(() => {
      state.watchCheck = undefined;
      if (Date.now() - state.lastSuccessAt < interval) this.scheduleWatchCheck(state);
      else void this.checkWatches(state);
    }, remaining > 0 && remaining < interval ? remaining : interval);
    state.watchCheck.unref();
  }

  private async checkWatches(state: EndpointState): Promise<void> {
    if (state.checking) return;
    state.checking = true;
    try {
      if (await this.probe(state)) this.succeeded(state.url);
      else if (!this.closing.signal.aborted) {
        this.abortWatches(state, new Error("etcd endpoint stopped responding"));
        this.failed(state.url);
      }
    } finally {
      state.checking = false;
      this.scheduleWatchCheck(state);
    }
  }

  private async probe(state: EndpointState): Promise<boolean> {
    try {
      await this.options.probe(state.url, AbortSignal.any([this.closing.signal, AbortSignal.timeout(this.options.probeTimeoutMs)]));
      return true;
    } catch {
      return false;
    }
  }
}
