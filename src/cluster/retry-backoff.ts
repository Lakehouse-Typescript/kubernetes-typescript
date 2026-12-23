interface BackoffEntry {
  delayMs: number;
  updatedAt: number;
}

// Mirrors client-go flowcontrol.Backoff: the delay doubles for every repeat and is forgotten once the
// key has been quiet for twice the maximum delay.
export class RetryBackoff {
  private readonly entries = new Map<string, BackoffEntry>();
  private collectAt = 0;

  constructor(private readonly initialMs: number, private readonly maximumMs: number,
    private readonly now: () => number = () => performance.now()) {}

  remaining(key: string): number {
    const entry = this.entries.get(key);
    return entry === undefined ? 0 : Math.max(0, entry.updatedAt + entry.delayMs - this.now());
  }

  next(key: string): number {
    const now = this.now();
    this.collect(now);
    const entry = this.entries.get(key);
    const delayMs = entry === undefined || this.expired(entry, now) ? this.initialMs : Math.min(entry.delayMs * 2, this.maximumMs);
    this.entries.set(key, { delayMs, updatedAt: now });
    return delayMs;
  }

  forget(key: string): void {
    this.entries.delete(key);
  }

  private expired(entry: BackoffEntry, now: number): boolean {
    return now - entry.updatedAt > this.maximumMs * 2;
  }

  private collect(now: number): void {
    if (now < this.collectAt) return;
    this.collectAt = now + this.maximumMs;
    for (const [key, entry] of this.entries) if (this.expired(entry, now)) this.entries.delete(key);
  }
}
