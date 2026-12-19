import { constants } from "node:fs";
import { mkdir, open, realpath, type FileHandle } from "node:fs/promises";
import { isAbsolute, relative, resolve, sep } from "node:path";

function outsideRoot(path: string): boolean {
  return path === ".." || path.startsWith(`..${sep}`) || isAbsolute(path);
}

function hasCode(error: unknown, code: string): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === code;
}

export async function openSubPath(volumePath: string, subPath: string): Promise<FileHandle> {
  const invalidPath = (): Error => new Error(`volume subPath ${JSON.stringify(subPath)} must stay within its volume`);
  if (isAbsolute(subPath) || subPath.split(/[\\\\/]/).some((part) => part === "..")) throw invalidPath();
  const normalized = resolve(volumePath, subPath);
  if (outsideRoot(relative(volumePath, normalized))) throw invalidPath();
  const realRoot = await realpath(volumePath);
  const realTarget = await realpath(normalized);
  const realRelative = relative(realRoot, realTarget);
  if (outsideRoot(realRelative)) throw new Error(`volume subPath ${JSON.stringify(subPath)} resolves outside its volume`);

  const directoryFlags = constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW;
  let handle = await open(realRoot, directoryFlags);
  try {
    const components = realRelative.split(sep).filter((component) => component !== "" && component !== ".");
    for (const [index, component] of components.entries()) {
      const flags = index === components.length - 1
        ? constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK
        : directoryFlags;
      // Each directory is pinned while the next component is opened.
      const next = await open(`/proc/${process.pid}/fd/${handle.fd}/${component}`, flags);
      await handle.close();
      handle = next;
    }
    const metadata = await handle.stat();
    if (!metadata.isFile() && !metadata.isDirectory()) {
      throw new Error(`volume subPath ${JSON.stringify(subPath)} must resolve to a file or directory`);
    }
    return handle;
  } catch (error) {
    await handle.close();
    throw error;
  }
}

export async function openOrCreateSubPath(volumePath: string, subPath: string): Promise<FileHandle> {
  try {
    return await openSubPath(volumePath, subPath);
  } catch (error) {
    if (!hasCode(error, "ENOENT")) throw error;
  }
  if (isAbsolute(subPath) || subPath.split(/[\\/]/).some((part) => part === "..")) {
    throw new Error(`volume subPath ${JSON.stringify(subPath)} must stay within its volume`);
  }
  const root = await realpath(volumePath);
  const path = relative(root, resolve(root, subPath));
  if (outsideRoot(path)) throw new Error(`volume subPath ${JSON.stringify(subPath)} must stay within its volume`);
  const directoryFlags = constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW;
  let directory = await open(root, directoryFlags);
  try {
    const mode = (await directory.stat()).mode & 0o7777;
    for (const component of path.split(sep).filter((part) => part !== "" && part !== ".")) {
      const entry = `/proc/${process.pid}/fd/${directory.fd}/${component}`;
      let next: FileHandle;
      let created = false;
      try {
        next = await open(entry, directoryFlags);
      } catch (error) {
        if (hasCode(error, "ENOENT")) {
          try { await mkdir(entry, { mode }); created = true; }
          catch (mkdirError) { if (!hasCode(mkdirError, "EEXIST")) throw mkdirError; }
          if (created) next = await open(entry, directoryFlags);
          else next = await openSubPath(root, relative(root, await realpath(entry)));
        } else if (hasCode(error, "ENOTDIR") || hasCode(error, "ELOOP")) {
          const target = await realpath(entry);
          const targetPath = relative(root, target);
          if (outsideRoot(targetPath)) throw new Error(`volume subPath ${JSON.stringify(subPath)} resolves outside its volume`, { cause: error });
          next = await openSubPath(root, targetPath);
        } else throw error;
      }
      try {
        if (!(await next.stat()).isDirectory()) throw new Error(`volume subPath ${JSON.stringify(subPath)} requires a directory`);
        if (created) await next.chmod(mode);
      } catch (error) {
        await next.close();
        throw error;
      }
      await directory.close();
      directory = next;
    }
  } finally {
    await directory.close();
  }
  return openSubPath(volumePath, subPath);
}
