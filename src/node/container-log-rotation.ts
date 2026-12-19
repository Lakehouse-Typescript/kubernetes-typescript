import { createReadStream, createWriteStream } from "node:fs";
import { lstat, readdir, rename, rm, stat } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { randomUUID } from "node:crypto";
import { pipeline } from "node:stream/promises";
import { createGzip } from "node:zlib";

export async function rotateContainerLog(
  path: string, maxSize: number, maxFiles: number, reopen: () => Promise<void>, signal?: AbortSignal,
): Promise<boolean> {
  if (!Number.isSafeInteger(maxSize) || maxSize < 1 || !Number.isSafeInteger(maxFiles) || maxFiles < 2) {
    throw new Error("Container log rotation requires a positive size and at least two files");
  }
  let info;
  try { info = await lstat(path); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
    throw error;
  }
  if (!info.isFile() || info.size < maxSize || signal?.aborted) return false;
  const prefix = basename(path) + ".";
  const stamp = new Date().toISOString().replace(/[-:]/g, "").replace("T", "-").replace(".", "").replace("Z", "");
  const rotated = path + "." + stamp;
  try {
    await stat(rotated);
    return false;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
  await rename(path, rotated);
  try { await reopen(); }
  catch (error) {
    try { await stat(path); }
    catch (statError) {
      if ((statError as NodeJS.ErrnoException).code === "ENOENT") await rename(rotated, path);
      else throw statError;
    }
    throw error;
  }
  const directory = dirname(path);
  const rotatedFiles = (await readdir(directory)).filter((name) =>
    name.startsWith(prefix) && /^\d{8}-\d{9}(?:\.gz)?$/.test(name.slice(prefix.length))).sort();
  const retained = rotatedFiles.slice(-Math.max(1, maxFiles - 1));
  for (const name of rotatedFiles.slice(0, Math.max(0, rotatedFiles.length - (maxFiles - 1)))) {
    await rm(join(directory, name), { force: true });
  }
  for (const name of retained) {
    const source = join(directory, name);
    if (source === rotated || name.endsWith(".gz") || signal?.aborted) continue;
    const temporary = source + "." + randomUUID() + ".tmp";
    try {
      const mode = (await stat(source)).mode;
      await pipeline(createReadStream(source), createGzip(), createWriteStream(temporary, { flags: "wx", mode }),
        ...(signal === undefined ? [] : [{ signal }]));
      await rename(temporary, source + ".gz");
      await rm(source);
    } finally { await rm(temporary, { force: true }); }
  }
  return true;
}
