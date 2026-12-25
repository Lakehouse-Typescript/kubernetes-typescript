export class AsyncQueue<T> implements AsyncIterable<T> {
  private readonly maxBufferedEvents: number;
  private readonly values: Array<{ value: T; bytes: number } | undefined> = [];
  private first = 0;
  private size = 0;
  private bufferedBytes = 0;
  private readonly waiters: Array<{
    resolve: (result: IteratorResult<T>) => void;
    reject: (error: unknown) => void;
  }> = [];
  private ended = false;
  private failure: unknown;

  constructor(private readonly options: {
    maxBufferedEvents?: number;
    maxBufferedBytes?: number;
    sizeOf?: (value: T) => number;
    copy?: (value: T) => T;
  } = {}) {
    this.maxBufferedEvents = options.maxBufferedEvents ?? 4_096;
  }

  get queuedEvents(): number { return this.size; }
  get queuedBytes(): number { return this.bufferedBytes; }

  push(value: T): boolean {
    if (this.ended) return false;
    const waiter = this.waiters.shift();
    if (waiter !== undefined) {
      waiter.resolve({ value, done: false });
      return true;
    }
    if (this.size >= this.maxBufferedEvents) return false;
    const bytes = this.options.sizeOf?.(value) ?? 0;
    if (!Number.isFinite(bytes) || bytes < 0 || this.bufferedBytes + bytes > (this.options.maxBufferedBytes ?? Infinity)) return false;
    this.values[(this.first + this.size) % this.maxBufferedEvents] = { value, bytes };
    this.bufferedBytes += bytes;
    this.size++;
    return true;
  }

  close(): void {
    if (this.ended) return;
    this.ended = true;
    for (const waiter of this.waiters.splice(0)) waiter.resolve({ value: undefined, done: true });
  }

  fail(error: unknown): void {
    if (this.ended) return;
    this.ended = true;
    this.failure = error;
    for (const waiter of this.waiters.splice(0)) waiter.reject(error);
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: async () => {
        if (this.size > 0) {
          const entry = this.values[this.first]!;
          this.values[this.first] = undefined;
          this.first = (this.first + 1) % this.maxBufferedEvents;
          this.size--;
          this.bufferedBytes -= entry.bytes;
          if (this.size === 0) {
            this.values.length = 0;
            this.first = 0;
          }
          return { value: this.options.copy?.(entry.value) ?? entry.value, done: false };
        }
        if (this.failure !== undefined) throw this.failure;
        if (this.ended) return { value: undefined, done: true };
        const result = await new Promise<IteratorResult<T>>((resolve, reject) => this.waiters.push({ resolve, reject }));
        return result.done ? result : { value: this.options.copy?.(result.value) ?? result.value, done: false };
      },
    };
  }
}
