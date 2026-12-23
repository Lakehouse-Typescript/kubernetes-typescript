const maximumBatchSize = 16;

// Batches double while every call in them succeeds, like upstream slowStartBatch: a write that quota or
// admission rejects for every replica then fails about once per pass and not once per replica.
// Returns false when proceed stopped the work early.
export async function slowStartBatch(
  count: number,
  run: (index: number) => Promise<void>,
  proceed?: () => Promise<boolean>,
): Promise<boolean> {
  return runBatches(count, 1, run, proceed);
}

export async function parallelBatch(
  count: number,
  run: (index: number) => Promise<void>,
  proceed?: () => Promise<boolean>,
): Promise<boolean> {
  return runBatches(count, maximumBatchSize, run, proceed);
}

async function runBatches(
  count: number,
  initialSize: number,
  run: (index: number) => Promise<void>,
  proceed: (() => Promise<boolean>) | undefined,
): Promise<boolean> {
  let position = 0, size = initialSize;
  while (position < count) {
    const first = position, length = Math.min(size, count - position);
    const results = await Promise.allSettled(Array.from({ length }, (_, offset) => run(first + offset)));
    const failure = results.find((result) => result.status === "rejected");
    if (failure !== undefined) throw failure.reason;
    position += length;
    size = Math.min(size * 2, maximumBatchSize);
    if (position < count && proceed !== undefined && !(await proceed())) return false;
  }
  return true;
}

// Runs a fixed number of workers over the items, so one slow item delays only the worker that holds it.
export async function forEachConcurrently<T>(items: Iterable<T>, concurrency: number, run: (item: T) => Promise<void>): Promise<void> {
  const iterator = items[Symbol.iterator]();
  const worker = async (): Promise<void> => {
    for (let next = iterator.next(); next.done !== true; next = iterator.next()) await run(next.value);
  };
  await Promise.all(Array.from({ length: concurrency }, worker));
}
