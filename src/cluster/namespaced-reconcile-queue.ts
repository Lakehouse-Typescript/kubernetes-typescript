import { waitForAbort } from "../storage/watch-loop.js";
import type { StoreChange } from "../storage/object-store.js";
import { setImmediate as yieldToEventLoop } from "node:timers/promises";
import { ApiError } from "../api/errors.js";

export class NamespacedReconcileQueue {
  private all = false;
  private readonly namespaces = new Set<string>();
  private running: Promise<void> | undefined;

  constructor(
    private readonly signal: AbortSignal,
    private readonly reconcile: (namespace: string | undefined) => Promise<void>,
    private readonly onError: (error: unknown) => void,
  ) {}

  request(namespace?: string): Promise<void> {
    if (this.signal.aborted) return Promise.resolve();
    if (namespace === undefined || namespace === "") {
      this.all = true;
      this.namespaces.clear();
    } else if (!this.all) {
      this.namespaces.add(namespace);
    }
    return this.start();
  }

  requestChange(change: StoreChange): void {
    void this.request(change.object.metadata.namespace);
  }

  requestInitial(changes: StoreChange[]): void {
    for (const change of changes) this.requestChange(change);
  }

  settled(): Promise<void> {
    return this.running ?? Promise.resolve();
  }

  private start(): Promise<void> {
    if (this.running !== undefined) return this.running;
    this.running = Promise.resolve().then(() => this.drain()).finally(() => {
      this.running = undefined;
      if (!this.signal.aborted && (this.all || this.namespaces.size > 0)) void this.start();
    });
    return this.running;
  }

  private async drain(): Promise<void> {
    let retryDelayMs = 250;
    while (!this.signal.aborted && (this.all || this.namespaces.size > 0)) {
      const namespace = this.all ? undefined : this.namespaces.values().next().value;
      if (this.all) {
        this.all = false;
        this.namespaces.clear();
      } else if (namespace !== undefined) {
        this.namespaces.delete(namespace);
      }
      try {
        await this.reconcile(namespace);
        retryDelayMs = 250;
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict") {
          try {
            this.onError(error);
          } catch (reportingError) {
            console.error("controller error handler failed", reportingError);
          }
        }
        if (namespace === undefined) this.all = true;
        else if (!this.all) this.namespaces.add(namespace);
        await waitForAbort(this.signal, retryDelayMs);
        retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
      }
      if (!this.signal.aborted && (this.all || this.namespaces.size > 0)) await yieldToEventLoop();
    }
  }
}
