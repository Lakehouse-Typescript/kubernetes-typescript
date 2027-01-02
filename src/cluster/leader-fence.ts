import { AsyncLocalStorage } from "node:async_hooks";
import { ApiError } from "../api/errors.js";
import type { ObjectStore } from "../storage/object-store.js";

export interface Leadership {
  // Throws once this instance may no longer hold its lease, and gives up the leadership in that case.
  assertLeading(): void;
}

export class LeadershipLostError extends ApiError {
  constructor(leaseName: string) {
    super("ServiceUnavailable", "this instance no longer holds the leader election lease " + leaseName);
    this.name = "LeadershipLostError";
  }
}

// Used when leader election is disabled.
export const permanentLeadership: Leadership = { assertLeading: () => undefined };

/**
 * The leadership of a component for its whole life. Controllers that check their configuration at start-up are built
 * before the first election. An election waits for the work of one term before it starts the next, so no write crosses terms.
 */
export class ComponentLeadership implements Leadership {
  private term: Leadership | undefined;

  constructor(private readonly component: string) {}

  begin(term: Leadership): void {
    this.term = term;
  }

  assertLeading(): void {
    if (this.term === undefined) throw new LeadershipLostError(this.component);
    this.term.assertLeading();
  }
}

interface LeaderCall {
  leadership: Leadership;
  open: boolean;
}

const calls = new AsyncLocalStorage<LeaderCall>();

// Admission and other reads run between a controller's call and its storage request, and the process can be
// paused there. The call is therefore checked again in fenceBackingStore. It is closed when it settles, so
// timers that the API server started for it are not held to the leadership of this instance.
export function fenceWrite<Arguments extends unknown[], Result>(
  leadership: Leadership,
  write: (...values: Arguments) => Promise<Result>,
): (...values: Arguments) => Promise<Result> {
  return async (...values) => {
    leadership.assertLeading();
    const call: LeaderCall = { leadership, open: true };
    try {
      return await calls.run(call, () => write(...values));
    } finally {
      call.open = false;
    }
  };
}

// Wraps the store that the controllers of a leader use.
export function fenceControllerStore(store: ObjectStore, leadership: Leadership): ObjectStore {
  return interceptWrites(store, (write) => fenceWrite(leadership, write)());
}

// Wraps the storage backend of an instance that shares it with others.
export function fenceBackingStore(store: ObjectStore): ObjectStore {
  return interceptWrites(store, async (write) => {
    const call = calls.getStore();
    if (call?.open === true) call.leadership.assertLeading();
    return write();
  });
}

function interceptWrites(store: ObjectStore, around: <Result>(write: () => Promise<Result>) => Promise<Result>): ObjectStore {
  const methods: Required<ObjectStore> = {
    preferredBootstrapBatchSize: store.preferredBootstrapBatchSize ?? 1,
    initialize: () => store.initialize!(),
    close: () => store.close!(),
    currentRevision: (...values) => store.currentRevision(...values),
    get: (...values) => store.get(...values),
    getCachedVersion: (...values) => store.getCachedVersion!(...values),
    getCachedCollectionVersion: (...values) => store.getCachedCollectionVersion!(...values),
    list: (...values) => store.list(...values),
    listAtRevision: (...values) => store.listAtRevision(...values),
    listPage: (...values) => store.listPage(...values),
    openListSnapshot: (...values) => store.openListSnapshot!(...values),
    count: (...values) => store.count!(...values),
    estimatedAverageObjectSize: (...values) => store.estimatedAverageObjectSize!(...values),
    watch: (...values) => store.watch(...values),
    create: (...values) => around(() => store.create(...values)),
    update: (...values) => around(() => store.update(...values)),
    delete: (...values) => around(() => store.delete(...values)),
    transact: (...values) => around(() => store.transact(...values)),
  };
  // Callers test for optional methods, so the ones this store lacks stay absent.
  return Object.fromEntries(Object.entries(methods)
    .filter(([name]) => store[name as keyof ObjectStore] !== undefined)) as unknown as ObjectStore;
}

export function isLeadershipLostError<Value extends LeadershipLostError["code"]>(
  error: unknown, code: Value, ...others: Value[]
): error is LeadershipLostError & { readonly code: Value };
export function isLeadershipLostError(error: unknown, ...codes: LeadershipLostError["code"][]): error is LeadershipLostError;
export function isLeadershipLostError(error: unknown, ...codes: LeadershipLostError["code"][]): error is LeadershipLostError {
  return error instanceof LeadershipLostError &&
    (codes.length === 0 || codes.includes(error.code));
}
