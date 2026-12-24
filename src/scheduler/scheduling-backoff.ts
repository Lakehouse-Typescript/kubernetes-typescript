import type { StoreChange } from "../storage/object-store.js";
import {
  podIdentity,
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

// Events a failed attempt can look back on. An attempt that missed more retries without a look.
const maximumEvents = 256;

export class SchedulingBackoff {
  private readonly failures = new Map<string, FailedAttempt>();
  // Failures that wait for an event, grouped by the plugins that rejected the Pod: an event helps all or none of them.
  private readonly waiting = new Map<string, Map<string, FailedAttempt>>();
  private readonly events: Array<{ resource: string; change: StoreChange }> = [];
  private eventVersion = 0;
  private timer: NodeJS.Timeout | undefined;
  private timerAt = Infinity;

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
    if (failure !== undefined) {
      failure.wake = false;
      this.wait(key, failure);
    }
    return snapshotVersion;
  }

  fail(key: string, eventVersion: number, retry = false, context?: SchedulingFailureContext): void {
    const previous = this.failures.get(key);
    if (previous !== undefined) this.stopWaiting(key, previous);
    const attempts = (previous?.attempts ?? 0) + 1;
    const delay = Math.min(this.maximumMs, this.initialMs * 2 ** Math.min(attempts - 1, 30));
    const now = Date.now();
    const failure: FailedAttempt = {
      attempts, eligibleAt: now + delay, flushAt: now + 300_000, wake: retry || this.helpedSince(eventVersion, context),
      ...(context === undefined ? {} : { context: {
        pod: context.pod, plugins: new Set(context.plugins),
        ...(context.groupKeys === undefined ? {} : { groupKeys: new Set(context.groupKeys) }),
      } }),
    };
    this.failures.set(key, failure);
    if (!failure.wake) this.wait(key, failure);
    this.arm(failure);
  }

  forget(key: string): void {
    const failure = this.failures.get(key);
    if (failure === undefined) return;
    this.stopWaiting(key, failure);
    this.failures.delete(key);
  }

  retain(keys: Set<string>): void {
    for (const key of this.failures.keys()) if (!keys.has(key)) this.forget(key);
  }

  notify(resource: string, change: StoreChange): boolean {
    if (!schedulingEventChanged(resource, change)) return false;
    this.eventVersion++;
    this.events.push({ resource, change });
    if (this.events.length > maximumEvents) this.events.shift();
    const own = resource === "pods" ? podIdentity(change.object) : undefined;
    for (const [plugins, group] of this.waiting) {
      if (plugins === "") {
        // The answer depends on the group of each Pod.
        for (const [key, failure] of group) {
          if (schedulingEventMayHelp(failure.context, resource, change)) this.wake(key, failure);
        }
        continue;
      }
      const [first] = group;
      const failure = own === undefined ? undefined : group.get(own);
      if (own !== undefined && failure !== undefined && schedulingEventMayHelp(failure.context, resource, change)) this.wake(own, failure);
      if (first === undefined) continue;
      // Any other Pod with the same plugins gives the answer for the whole group.
      const sample = first[0] !== own ? first[1] : group.size === 1 ? undefined : [...group].find(([key]) => key !== own)?.[1];
      if (sample !== undefined && schedulingEventMayHelp(sample.context, resource, change)) {
        for (const [key, member] of group) if (key !== own) this.wake(key, member);
      }
    }
    return true;
  }

  reconnect(): void {
    // Events may have been lost, so an attempt under way retries as well.
    this.eventVersion += maximumEvents + 1;
    this.events.length = 0;
    for (const [key, failure] of this.failures) this.wake(key, failure);
  }

  close(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
    this.timerAt = Infinity;
    this.failures.clear();
    this.waiting.clear();
    this.events.length = 0;
  }

  /** Whether something happened since that version that may let the Pod fit. */
  helpedSince(eventVersion: number, context: SchedulingFailureContext | undefined): boolean {
    const missed = this.eventVersion - eventVersion;
    if (missed > this.events.length) return true;
    for (let index = this.events.length - missed; index < this.events.length; index++) {
      const event = this.events[index];
      if (event !== undefined && schedulingEventMayHelp(context, event.resource, event.change)) return true;
    }
    return false;
  }

  private groupOf(failure: FailedAttempt): string {
    const context = failure.context;
    return context === undefined || context.groupKeys !== undefined ? "" : [...context.plugins].sort().join() || "-";
  }

  private wait(key: string, failure: FailedAttempt): void {
    const name = this.groupOf(failure), group = this.waiting.get(name);
    if (group === undefined) this.waiting.set(name, new Map([[key, failure]]));
    else group.set(key, failure);
  }

  private stopWaiting(key: string, failure: FailedAttempt): void {
    const name = this.groupOf(failure), group = this.waiting.get(name);
    if (group?.delete(key) === true && group.size === 0) this.waiting.delete(name);
  }

  private wake(key: string, failure: FailedAttempt): void {
    this.stopWaiting(key, failure);
    failure.wake = true;
    this.arm(failure);
  }

  private arm(failure: FailedAttempt): void {
    this.armAt(failure.wake ? failure.eligibleAt : failure.flushAt);
  }

  // A timer that is due too early finds nothing to do, which costs less than a search after each change.
  private armAt(deadline: number): void {
    if (deadline >= this.timerAt) return;
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timerAt = deadline;
    this.timer = setTimeout(() => this.expire(), Math.max(0, deadline - Date.now()));
  }

  private expire(): void {
    this.timer = undefined;
    this.timerAt = Infinity;
    const now = Date.now();
    let due = false, next = Infinity;
    for (const [key, failure] of this.failures) {
      if (!failure.wake && failure.flushAt <= now) {
        failure.wake = due = true;
        this.stopWaiting(key, failure);
      }
      const deadline = failure.wake ? failure.eligibleAt : failure.flushAt;
      if (deadline <= now) due = true;
      else next = Math.min(next, deadline);
    }
    if (Number.isFinite(next)) this.armAt(next);
    if (due) this.onReady();
  }
}
