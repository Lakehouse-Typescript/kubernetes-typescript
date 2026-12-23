import { setImmediate as nextTurn } from "node:timers/promises";

// Only callers queued before a read starts can share its result. A later request
// may follow an external policy write, even while this read is still in flight.
export class AdmissionReadBatch<T> {
  private readonly pending = new Map<string, Promise<T>>();

  read(key: string, load: () => Promise<T>): Promise<T> {
    const pending = this.pending.get(key);
    if (pending !== undefined) return pending;
    const result = nextTurn().then(() => {
      this.pending.delete(key);
      return load();
    });
    this.pending.set(key, result);
    return result;
  }
}
