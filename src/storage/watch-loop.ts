import type { ObjectStore, StoreChange, WatchOptions } from "./object-store.js";
import { withAbortSignal } from "./abortable.js";

export function openWatch(store: ObjectStore, options: WatchOptions, signal: AbortSignal) {
  signal.throwIfAborted();
  return withAbortSignal(store.watch({ ...options, signal }), signal, (subscription) => subscription.close());
}

export interface WatchLoopCallbacks {
  onChange(change: StoreChange): Promise<void> | void;
  onInitial?(changes: StoreChange[], revision: string | undefined): Promise<void> | void;
  onReconnect?(): Promise<void> | void;
  onError(error: unknown): Promise<void> | void;
}

export async function runWatchLoop(
  store: ObjectStore,
  options: WatchOptions,
  signal: AbortSignal,
  callbacks: WatchLoopCallbacks,
): Promise<void> {
  let retryDelayMs = 250;
  let connected = false;
  while (!signal.aborted) {
    let subscription: Awaited<ReturnType<ObjectStore["watch"]>> | undefined;
    try {
      subscription = await openWatch(store, options, signal);
      if (signal.aborted) {
        subscription.close();
        return;
      }
      const closeOnAbort = (): void => subscription?.close();
      signal.addEventListener("abort", closeOnAbort, { once: true });
      try {
        if (connected && callbacks.onReconnect !== undefined) await withAbortSignal(Promise.resolve(callbacks.onReconnect()), signal);
        connected = true;
        if (callbacks.onInitial !== undefined) {
          await withAbortSignal(Promise.resolve(callbacks.onInitial(subscription.initial, subscription.resourceVersion)), signal);
        } else {
          for (const change of subscription.initial) {
            if (signal.aborted) return;
            await withAbortSignal(Promise.resolve(callbacks.onChange(change)), signal);
          }
        }
        // The watch may stay open for hours. Release the snapshot once delivered.
        subscription.initial = [];
        for await (const change of subscription.events) {
          if (signal.aborted) return;
          if (change.type === "BOOKMARK") continue;
          await withAbortSignal(Promise.resolve(callbacks.onChange(change)), signal);
          retryDelayMs = 250;
        }
      } finally {
        signal.removeEventListener("abort", closeOnAbort);
        subscription.close();
      }
    } catch (error) {
      if (signal.aborted) return;
      try {
        await withAbortSignal(Promise.resolve(callbacks.onError(error)), signal);
      } catch (reportingError) {
        console.error("watch loop error handler failed", reportingError);
      }
    } finally {
      subscription?.close();
    }
    if (signal.aborted) return;
    await waitForAbort(signal, retryDelayMs);
    if (signal.aborted) return;
    retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
  }
}

export function waitForAbort(signal: AbortSignal, delayMs: number): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", finish);
      resolve();
    };
    const timer = setTimeout(finish, delayMs);
    signal.addEventListener("abort", finish, { once: true });
  });
}
