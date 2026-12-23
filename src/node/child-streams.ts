import type { ChildProcessWithoutNullStreams } from "node:child_process";

/** Without free descriptors a spawned child has no streams, whatever its type says, and only its error event follows. */
export function hasStreams(child: ChildProcessWithoutNullStreams): boolean {
  return (child as Partial<ChildProcessWithoutNullStreams>).stdout !== undefined;
}
