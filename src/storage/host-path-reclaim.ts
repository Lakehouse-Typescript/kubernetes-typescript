import { lstat, realpath, rm } from "node:fs/promises";
import { isAbsolute, relative, resolve, sep } from "node:path";

function withinDirectory(directory: string, path: string): boolean {
  const child = relative(directory, path);
  return child !== "" && child !== ".." && !child.startsWith(".." + sep) && !isAbsolute(child);
}

// Kubernetes' hostPath deleter is intended for local testing beneath /tmp.
export async function reclaimHostPath(path: string): Promise<void> {
  const target = resolve(path);
  if (!isAbsolute(path) || !withinDirectory("/tmp", target)) {
    throw new Error("hostPath deletion requires a path beneath /tmp");
  }
  try {
    const info = await lstat(target);
    if (info.isSymbolicLink()) throw new Error("hostPath deletion requires a regular path");
    const [root, actual] = await Promise.all([realpath("/tmp"), realpath(target)]);
    if (!withinDirectory(root, actual)) throw new Error("hostPath deletion requires a path beneath /tmp");
    await rm(target, { recursive: true, force: true });
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") return;
    throw error;
  }
}
