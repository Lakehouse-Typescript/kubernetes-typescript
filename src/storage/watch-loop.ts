import type { ObjectStore, StoreChange, WatchOptions } from "./object-store.js";

export interface WatchLoopCallbacks {
  onChange(change: StoreChange): Promise<void> | void;
  onInitial?(changes: StoreChange[]): Promise<void> | void;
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
      subscription = await store.watch(options);
      if (signal.aborted) {
        subscription.close();
        return;
      }
      const closeOnAbort = (): void => subscription?.close();
      signal.addEventListener("abort", closeOnAbort, { once: true });
      try {
        if (connected) await callbacks.onReconnect?.();
        connected = true;
        if (callbacks.onInitial !== undefined) {
          await callbacks.onInitial(subscription.initial);
        } else {
          for (const change of subscription.initial) {
            if (signal.aborted) return;
            await callbacks.onChange(change);
          }
        }
        for await (const change of subscription.events) {
          if (signal.aborted) return;
          if (change.type === "BOOKMARK") continue;
          await callbacks.onChange(change);
          retryDelayMs = 250;
        }
      } finally {
        signal.removeEventListener("abort", closeOnAbort);
        subscription.close();
      }
    } catch (error) {
      if (signal.aborted) return;
      try {
        await callbacks.onError(error);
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
