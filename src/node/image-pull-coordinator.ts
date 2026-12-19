export interface ImagePullOptions {
  serialize?: boolean;
  maxParallel?: number;
  qps?: number;
  burst?: number;
}

interface PullFailure {
  retryAt: number;
  wakeAt: number;
  delay: number;
  message: string;
  updatedAt: number;
}

export interface ImagePullFailure {
  reason: "ErrImagePull" | "ImagePullBackOff";
  message: string;
}

interface Waiter {
  grant: () => void;
  abort: () => void;
}

export class ImagePullCoordinator {
  private readonly limit: number;
  private readonly qps: number;
  private readonly burst: number;
  private tokens: number;
  private lastRefill: number;
  private running = 0;
  private readonly waiters: Waiter[] = [];
  private readonly failures = new Map<string, { uid: string; state: PullFailure }>();

  constructor(options: ImagePullOptions = {}, private readonly now: () => number = Date.now) {
    const max = options.maxParallel;
    if (max !== undefined && (!Number.isSafeInteger(max) || max < 1)) {
      throw new Error("Maximum parallel image pulls must be a positive integer");
    }
    const serialize = options.serialize ?? (max === undefined || max < 2);
    if (serialize && max !== undefined && max > 1) {
      throw new Error("Maximum parallel image pulls cannot exceed one when serialization is enabled");
    }
    this.limit = serialize ? 1 : max ?? Infinity;
    this.qps = options.qps ?? 5;
    this.burst = options.burst ?? 10;
    if (![this.qps, this.burst].every((value) => Number.isSafeInteger(value) && value >= 0)) {
      throw new Error("Image pull QPS and burst must be non-negative integers");
    }
    this.tokens = this.burst;
    this.lastRefill = this.now();
  }

  private key(uid: string, image: string): string { return JSON.stringify([uid, image]); }

  private async acquire(signal?: AbortSignal): Promise<() => void> {
    signal?.throwIfAborted();
    if (this.running < this.limit && this.waiters.length === 0) {
      this.running++;
      return () => this.release();
    }
    return new Promise((resolve, reject) => {
      const waiter: Waiter = {
        grant: () => {
          signal?.removeEventListener("abort", waiter.abort);
          this.running++;
          resolve(() => this.release());
        },
        abort: () => {
          const index = this.waiters.indexOf(waiter);
          if (index >= 0) this.waiters.splice(index, 1);
          reject(signal?.reason ?? new Error("Image pull was aborted"));
        },
      };
      this.waiters.push(waiter);
      signal?.addEventListener("abort", waiter.abort, { once: true });
    });
  }

  private release(): void {
    this.running--;
    while (this.running < this.limit && this.waiters.length > 0) this.waiters.shift()?.grant();
  }

  private takeToken(): void {
    if (this.qps === 0) return;
    const now = this.now();
    this.tokens = Math.min(this.burst, this.tokens + Math.max(0, now - this.lastRefill) * this.qps / 1_000);
    this.lastRefill = now;
    if (this.tokens < 1) throw new Error("Image pull QPS exceeded");
    this.tokens--;
  }

  async attempt(
    uid: string, image: string, pull: () => Promise<void>, signal?: AbortSignal,
  ): Promise<ImagePullFailure | undefined> {
    const key = this.key(uid, image);
    const previous = this.failures.get(key)?.state;
    const now = this.now();
    if (previous !== undefined && now < previous.retryAt) {
      return { reason: "ImagePullBackOff", message: 'Back-off pulling image "' + image + '": ' + previous.message };
    }
    const release = await this.acquire(signal);
    try {
      signal?.throwIfAborted();
      this.takeToken();
      await pull();
      this.failures.delete(key);
      return undefined;
    } catch (error) {
      if (signal?.aborted) throw error;
      const failedAt = this.now();
      const delay = previous === undefined || failedAt - previous.updatedAt > 600_000
        ? 10_000 : Math.min(previous.delay * 2, 300_000);
      const message = error instanceof Error ? error.message : String(error);
      this.failures.set(key, { uid, state: {
        retryAt: failedAt + delay, wakeAt: failedAt + delay, delay, message, updatedAt: failedAt,
      } });
      return { reason: "ErrImagePull", message };
    } finally { release(); }
  }

  duePods(): Set<string> {
    const now = this.now();
    const pods = new Set<string>();
    for (const [key, entry] of this.failures) {
      if (now - entry.state.updatedAt > 600_000) { this.failures.delete(key); continue; }
      if (now >= entry.state.wakeAt) {
        pods.add(entry.uid);
        entry.state.wakeAt = now + 1_000;
      }
    }
    return pods;
  }

  clear(uid: string, image: string): void { this.failures.delete(this.key(uid, image)); }

  clearPod(uid: string): void {
    for (const [key, entry] of this.failures) if (entry.uid === uid) this.failures.delete(key);
  }
}
