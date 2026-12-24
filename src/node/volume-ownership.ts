import { constants, type Stats } from "node:fs";
import { chmod, chown, lchown, lstat, open, readdir, type FileHandle } from "node:fs/promises";

// Absent from node:fs constants. An O_PATH handle pins an inode without opening it, so a FIFO cannot block and a device sees no open.
const O_PATH = 0o10000000;
const pinnedFlags = O_PATH | constants.O_NOFOLLOW;
const metadataConcurrency = 8;
// Every level holds a descriptor, and the tree belongs to the workload. Deeper trees also exceed the longest path of Linux.
const maxDepth = 2_048;

interface Walk {
  group: number;
  readOnly: boolean;
  failures: number;
  firstFailure?: unknown;
}

function isMissing(error: unknown): boolean {
  return error instanceof Error && "code" in error && error.code === "ENOENT";
}

function pinnedPath(handle: FileHandle): string {
  return `/proc/self/fd/${handle.fd}`;
}

function groupMode(info: Stats, readOnly: boolean): number {
  return info.mode & 0o7777 | (readOnly ? 0o440 : 0o660) | (info.isDirectory() ? 0o2110 : 0);
}

function isApplied(info: Stats, walk: Walk): boolean {
  return info.gid === walk.group && (info.isSymbolicLink() || (info.mode & 0o7777) === groupMode(info, walk.readOnly));
}

async function attempt(walk: Walk, change: () => Promise<void>): Promise<void> {
  try { await change(); }
  catch (error) {
    if (isMissing(error)) return;
    walk.failures++;
    walk.firstFailure ??= error;
  }
}

async function applyToHandle(handle: FileHandle, info: Stats, walk: Walk): Promise<void> {
  if (isApplied(info, walk)) return;
  const path = pinnedPath(handle);
  await attempt(walk, () => chown(path, -1, walk.group));
  await attempt(walk, () => chmod(path, groupMode(info, walk.readOnly)));
}

async function openPinned(path: string | Buffer): Promise<FileHandle | undefined> {
  try { return await open(path, pinnedFlags); }
  catch (error) {
    if (isMissing(error)) return undefined;
    throw error;
  }
}

/** Applies ownership to one entry. Returns true for a directory, which still has to be walked. */
async function applyToEntry(path: Buffer, walk: Walk): Promise<boolean> {
  let known: Stats;
  try { known = await lstat(path); }
  catch (error) {
    if (isMissing(error)) return false;
    throw error;
  }
  if (known.isDirectory()) return true;
  if (isApplied(known, walk)) return false;
  const handle = await openPinned(path);
  if (handle === undefined) return false;
  try {
    // The entry can have been replaced since lstat, so only the pinned inode decides.
    const info = await handle.stat();
    if (info.isDirectory()) return true;
    if (info.isSymbolicLink()) await attempt(walk, () => lchown(path, -1, walk.group));
    else await applyToHandle(handle, info, walk);
    return false;
  } finally { await handle.close(); }
}

async function applyToDirectory(directory: FileHandle, depth: number, walk: Walk): Promise<void> {
  if (depth > maxDepth) throw new Error(`volume directories are nested more than ${maxDepth} levels deep`);
  const path = pinnedPath(directory);
  // Names are bytes. One that is not valid UTF-8 cannot be opened again as a string.
  const entries = (await readdir(path, { encoding: "buffer" })).map((name) => Buffer.concat([Buffer.from(path + "/"), name]));
  for (let offset = 0; offset < entries.length; offset += metadataConcurrency) {
    const batch = entries.slice(offset, offset + metadataConcurrency);
    // All of them end before the descriptor in their path can be closed and reused.
    const results = await Promise.allSettled(batch.map((entry) => applyToEntry(entry, walk)));
    for (const result of results) if (result.status === "rejected") throw result.reason;
    for (const [index, entry] of batch.entries()) {
      const result = results[index];
      if (result?.status !== "fulfilled" || !result.value) continue;
      const child = await openPinned(entry);
      if (child === undefined) continue;
      try {
        // Only the pinned inode decides, as above.
        const info = await child.stat();
        if (info.isDirectory()) await applyToDirectory(child, depth + 1, walk);
        else await applyToEntry(entry, walk);
      } finally { await child.close(); }
    }
  }
  await applyToHandle(directory, await directory.stat(), walk);
}

/**
 * Gives a volume to its fsGroup. A container may already be writing to the volume, so entries are changed through
 * handles instead of paths: a file swapped for a symlink must not hand a host file to the group.
 */
export async function setVolumeOwnership(root: string, group: number, readOnly = false): Promise<void> {
  if (process.platform !== "linux") return;
  const walk: Walk = { group, readOnly, failures: 0 };
  // The root path itself is chosen by the node, and may be a link to a mount.
  const handle = await open(root, O_PATH);
  try {
    const info = await handle.stat();
    if (info.isDirectory()) await applyToDirectory(handle, 0, walk);
    else await applyToHandle(handle, info, walk);
  } finally { await handle.close(); }
  if (walk.failures > 0) {
    console.error(`Volume ownership could not be changed for ${walk.failures} operations under ${root}`, walk.firstFailure);
  }
}

/** Whether fsGroupChangePolicy OnRootMismatch may skip the walk. */
export function volumeRootMatches(info: Stats, group: number): boolean {
  return info.isDirectory() && info.gid === group && (info.mode & 0o2770) === 0o2770;
}
