import { ApiError } from "../api/errors.js";

export class KeyedReconcileQueue {
  private readonly ready = new Set<string>();
  private readonly dirty = new Set<string>();
  private readonly processing = new Set<string>();
  private readonly retries = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly failures = new Map<string, number>();
  private readonly waiters = new Set<() => void>();
  private scheduled = false;

  constructor(
    private readonly signal: AbortSignal,
    private readonly concurrency: number,
    private readonly reconcile: (key: string) => Promise<void>,
    private readonly onError: (error: unknown) => void,
  ) {
    if (!Number.isSafeInteger(concurrency) || concurrency < 1) throw new RangeError("concurrency must be a positive integer");
    if (!signal.aborted) signal.addEventListener("abort", () => this.stop(), { once: true });
  }

  request(key: string): void {
    if (this.signal.aborted) return;
    const retry = this.retries.get(key);
    if (retry !== undefined) {
      clearTimeout(retry);
      this.retries.delete(key);
    }
    this.dirty.add(key);
    if (!this.processing.has(key)) this.ready.add(key);
    this.schedule();
  }

  settled(): Promise<void> {
    if (this.isIdle()) return Promise.resolve();
    return new Promise((resolve) => this.waiters.add(resolve));
  }

  private schedule(): void {
    if (this.scheduled || this.signal.aborted) return;
    this.scheduled = true;
    setImmediate(() => {
      this.scheduled = false;
      this.pump();
    });
  }

  private pump(): void {
    while (!this.signal.aborted && this.processing.size < this.concurrency && this.ready.size > 0) {
      const key = this.ready.values().next().value as string;
      this.ready.delete(key);
      this.dirty.delete(key);
      this.processing.add(key);
      void this.process(key);
    }
    this.notifyIdle();
  }

  private async process(key: string): Promise<void> {
    let failed = false;
    try {
      await this.reconcile(key);
      this.failures.delete(key);
    } catch (error) {
      failed = true;
      if (!this.signal.aborted) {
        this.failures.set(key, (this.failures.get(key) ?? 0) + 1);
        if (!(error instanceof ApiError) || error.reason !== "Conflict") {
          try {
            this.onError(error);
          } catch (reportingError) {
            console.error("controller error handler failed", reportingError);
          }
        }
      }
    } finally {
      this.processing.delete(key);
      if (!this.signal.aborted) {
        if (this.dirty.has(key)) {
          this.ready.add(key);
        } else if (failed) {
          const delay = Math.min(250 * 2 ** Math.min((this.failures.get(key) ?? 1) - 1, 5), 5_000);
          this.retries.set(key, setTimeout(() => {
            this.retries.delete(key);
            this.request(key);
          }, delay));
        }
        if (this.ready.size > 0) this.schedule();
      }
      this.notifyIdle();
    }
  }

  private stop(): void {
    this.ready.clear();
    this.dirty.clear();
    for (const retry of this.retries.values()) clearTimeout(retry);
    this.retries.clear();
    this.failures.clear();
    this.notifyIdle();
  }

  private isIdle(): boolean {
    return this.ready.size === 0 && this.processing.size === 0 && this.retries.size === 0;
  }

  private notifyIdle(): void {
    if (!this.isIdle()) return;
    for (const resolve of this.waiters) resolve();
    this.waiters.clear();
  }
}
