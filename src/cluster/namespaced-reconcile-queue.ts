import type { StoreChange } from "../storage/object-store.js";
import { setImmediate as yieldToEventLoop } from "node:timers/promises";
import { ApiError } from "../api/errors.js";

const initialRetryDelayMs = 250;
const maximumRetryDelayMs = 5_000;
const maximumTimerDelayMs = 2_147_483_647;
const everyNamespace = "";

export class NamespacedReconcileQueue {
  private all = false;
  private readonly namespaces = new Map<string, Set<string> | undefined>();
  private readonly failures = new Map<string, number>();
  private readonly retries = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly delayed = new Map<string, { due: number; timer: ReturnType<typeof setTimeout> }>();
  private readonly deferred = new Set<string>();
  private running: Promise<void> | undefined;
  private wake: (() => void) | undefined;

  constructor(
    private readonly signal: AbortSignal,
    private readonly reconcile: (namespace: string | undefined, targets?: ReadonlySet<string>) => Promise<void>,
    private readonly onError: (error: unknown) => void,
  ) {
    if (!signal.aborted) signal.addEventListener("abort", () => this.stop(), { once: true });
  }

  get stopped(): boolean {
    return this.signal.aborted;
  }

  request(namespace: string = everyNamespace, target?: string): Promise<void> {
    if (this.signal.aborted) return Promise.resolve();
    // A failing namespace waits for its retry, so its own partial writes cannot turn it into a hot loop.
    if (this.retries.has(namespace)) {
      this.deferred.add(namespace);
    } else {
      if (namespace === everyNamespace) {
        this.all = true;
        this.namespaces.clear();
      } else if (!this.all) {
        // A full pass always supersedes targeted requests, in either arrival order.
        if (!target) this.namespaces.set(namespace, undefined);
        else if (!this.namespaces.has(namespace)) this.namespaces.set(namespace, new Set([target]));
        else this.namespaces.get(namespace)?.add(target);
      }
      this.wake?.();
    }
    return this.start();
  }

  // Requests a namespace once a deadline inside it is due. The earliest pending deadline wins.
  requestAfter(namespace: string, delayMs: number): void {
    if (this.signal.aborted) return;
    const delay = Math.min(maximumTimerDelayMs, Math.max(0, Math.ceil(delayMs)));
    const due = performance.now() + delay;
    const pending = this.delayed.get(namespace);
    if (pending !== undefined) {
      if (pending.due <= due) return;
      clearTimeout(pending.timer);
    }
    this.delayed.set(namespace, { due, timer: setTimeout(() => {
      this.delayed.delete(namespace);
      void this.request(namespace);
    }, delay) });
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

  private pending(): boolean {
    return this.all || this.namespaces.size > 0;
  }

  private start(): Promise<void> {
    if (this.running !== undefined) return this.running;
    this.running = Promise.resolve().then(() => this.drain()).finally(() => {
      this.running = undefined;
      if (!this.signal.aborted && this.pending()) void this.start();
    });
    return this.running;
  }

  private async drain(): Promise<void> {
    while (!this.signal.aborted) {
      if (!this.pending()) {
        if (this.retries.size === 0) return;
        await new Promise<void>((resolve) => { this.wake = resolve; });
        this.wake = undefined;
        continue;
      }
      const namespace = this.all ? everyNamespace : this.namespaces.keys().next().value as string;
      const targets = this.namespaces.get(namespace);
      if (this.all) {
        // Only changes received after this full pass starts still need a retry.
        this.deferred.clear();
        this.all = false;
        this.namespaces.clear();
      } else {
        this.namespaces.delete(namespace);
      }
      try {
        await this.reconcile(namespace === everyNamespace ? undefined : namespace, targets);
        this.succeeded(namespace);
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict") {
          try {
            this.onError(error);
          } catch (reportingError) {
            console.error("controller error handler failed", reportingError);
          }
        }
        this.retry(namespace);
      }
      if (!this.signal.aborted && this.pending()) await yieldToEventLoop();
    }
  }

  private succeeded(namespace: string): void {
    if (namespace !== everyNamespace) {
      this.failures.delete(namespace);
      return;
    }
    this.failures.clear();
    for (const timer of this.retries.values()) clearTimeout(timer);
    this.retries.clear();
    for (const key of this.deferred) this.namespaces.set(key, undefined);
    this.deferred.clear();
  }

  // Each namespace backs off alone, so one that keeps failing does not hold up the others.
  private retry(namespace: string): void {
    if (this.signal.aborted) return;
    const failures = this.failures.get(namespace) ?? 0;
    this.failures.set(namespace, failures + 1);
    this.namespaces.delete(namespace);
    const delay = Math.min(initialRetryDelayMs * 2 ** Math.min(failures, 5), maximumRetryDelayMs);
    this.retries.set(namespace, setTimeout(() => {
      this.retries.delete(namespace);
      this.deferred.delete(namespace);
      void this.request(namespace);
    }, delay));
  }

  private stop(): void {
    for (const timer of this.retries.values()) clearTimeout(timer);
    for (const { timer } of this.delayed.values()) clearTimeout(timer);
    this.retries.clear();
    this.delayed.clear();
    this.deferred.clear();
    this.failures.clear();
    this.wake?.();
  }
}
