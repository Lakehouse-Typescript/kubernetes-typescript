import { performance } from "node:perf_hooks";
import { setImmediate as nextTurn } from "node:timers/promises";

const sliceMs = 10;

// Copying a large collection can take hundreds of milliseconds. Return to the
// event loop between slices so other requests, probes and watches keep running.
export async function mapInSlices<T, R>(values: readonly T[], map: (value: T) => R, signal?: AbortSignal): Promise<R[]> {
  const results = new Array<R>(values.length);
  let started = performance.now();
  for (let index = 0; index < values.length; index++) {
    if ((index & 63) === 63 && performance.now() - started >= sliceMs) {
      await nextTurn();
      signal?.throwIfAborted();
      started = performance.now();
    }
    results[index] = map(values[index]!);
  }
  return results;
}
