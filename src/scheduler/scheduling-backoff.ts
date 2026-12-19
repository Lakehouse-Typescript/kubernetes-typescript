import type { StoreChange } from "../storage/object-store.js";
import {
  schedulingEventChanged,
  schedulingEventMayHelp,
  type SchedulingFailureContext,
} from "./scheduling-queue-hints.js";

interface FailedAttempt {
  attempts: number;
  eligibleAt: number;
  flushAt: number;
  wake: boolean;
  context?: SchedulingFailureContext;
}

export class SchedulingBackoff {
  private readonly failures = new Map<string, FailedAttempt>();
  private eventVersion = 0;
  private timer: NodeJS.Timeout | undefined;

  constructor(
    private readonly initialMs: number,
    private readonly maximumMs: number,
    private readonly onReady: () => void,
  ) {
    if (!Number.isSafeInteger(initialMs) || !Number.isSafeInteger(maximumMs) ||
        initialMs < 1 || maximumMs < initialMs || maximumMs > 2_147_483_647) {
      throw new Error("scheduler backoff requires positive durations with maximum at least initial");
    }
  }

  ready(key: string): boolean {
    const failure = this.failures.get(key);
    return failure === undefined || (failure.wake && Date.now() >= failure.eligibleAt);
  }

  snapshotVersion(): number {
    return this.eventVersion;
  }

  begin(key: string, snapshotVersion = this.eventVersion): number {
    const failure = this.failures.get(key);
    if (failure !== undefined) failure.wake = false;
    return snapshotVersion;
  }

  fail(key: string, eventVersion: number, retry = false, context?: SchedulingFailureContext): void {
    const attempts = (this.failures.get(key)?.attempts ?? 0) + 1;
    const delay = Math.min(this.maximumMs, this.initialMs * 2 ** Math.min(attempts - 1, 30));
    const now = Date.now();
    this.failures.set(key, {
      attempts, eligibleAt: now + delay, flushAt: now + 300_000, wake: retry || eventVersion !== this.eventVersion,
      ...(context === undefined ? {} : { context: {
        pod: context.pod, plugins: new Set(context.plugins),
        ...(context.groupKeys === undefined ? {} : { groupKeys: new Set(context.groupKeys) }),
      } }),
    });
    this.arm();
  }

  forget(key: string): void {
    if (this.failures.delete(key)) this.arm();
  }

  retain(keys: Set<string>): void {
    let changed = false;
    for (const key of this.failures.keys()) if (!keys.has(key)) {
      this.failures.delete(key);
      changed = true;
    }
    if (changed) this.arm();
  }

  notify(resource: string, change: StoreChange): boolean {
    if (!schedulingEventChanged(resource, change)) return false;
    this.eventVersion++;
    for (const failure of this.failures.values()) {
      if (schedulingEventMayHelp(failure.context, resource, change)) failure.wake = true;
    }
    this.arm();
    return true;
  }

  reconnect(): void {
    this.eventVersion++;
    for (const failure of this.failures.values()) failure.wake = true;
    this.arm();
  }

  close(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    this.failures.clear();
  }

  private arm(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    let earliest = Infinity;
    for (const failure of this.failures.values()) earliest = Math.min(earliest, failure.wake ? failure.eligibleAt : failure.flushAt);
    if (!Number.isFinite(earliest)) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      const now = Date.now();
      for (const failure of this.failures.values()) if (failure.flushAt <= now) failure.wake = true;
      if (![...this.failures.values()].some((failure) => failure.wake && failure.eligibleAt <= now)) this.arm();
      this.onReady();
    }, Math.max(0, earliest - Date.now()));
  }
}
