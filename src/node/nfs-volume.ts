import { execFile } from "node:child_process";
import { mkdir, readFile, rmdir } from "node:fs/promises";
import { isIP } from "node:net";
import { isAbsolute, relative, sep } from "node:path";
import { promisify } from "node:util";
import { FilesystemVolumeStats } from "./filesystem-volume-stats.js";

const execute = promisify(execFile);

interface NfsMountOperations {
  mountInfo(): Promise<string>;
  run(command: string, args: string[], signal?: AbortSignal): Promise<void>;
}

const linuxMountOperations: NfsMountOperations = {
  mountInfo: () => readFile("/proc/self/mountinfo", "utf8"),
  run: async (command, args, signal) => {
    await execute(command, args, { timeout: 60_000, ...(signal === undefined ? {} : { signal }) });
  },
};

function mountEntries(info: string): Array<{ path: string; type: string }> {
  return info.split("\n").flatMap((line) => {
    const [before, after] = line.split(" - ");
    const path = before?.split(" ")[4];
    const type = after?.split(" ")[0];
    if (path === undefined || type === undefined) return [];
    return [{ path: path.replace(/\\([0-7]{3})/g, (_, octal: string) => String.fromCharCode(parseInt(octal, 8))), type }];
  });
}

function within(root: string, path: string): boolean {
  const child = relative(root, path);
  return child === "" || (child !== ".." && !child.startsWith(`..${sep}`) && !isAbsolute(child));
}

export class NfsVolumeMounter {
  private readonly stats = new FilesystemVolumeStats();

  constructor(private readonly operations: NfsMountOperations = linuxMountOperations) {}

  async mount(
    source: Record<string, unknown>, target: string, options: string[], readOnly: boolean, signal?: AbortSignal,
  ): Promise<void> {
    if (process.platform !== "linux") throw new Error("Native NFS volumes require Linux");
    const server = source.server;
    const exportPath = source.path;
    if (typeof server !== "string" || server === "" || /[\s\0/[\]]/.test(server) ||
      (server.includes(":") && isIP(server) !== 6) || typeof exportPath !== "string" ||
      !exportPath.startsWith("/") || exportPath.includes("\0") || !isAbsolute(target)) {
      throw new Error("NFS volume requires a server, absolute export path, and absolute mount target");
    }
    const existing = mountEntries(await this.operations.mountInfo()).find((entry) => entry.path === target);
    if (existing !== undefined) {
      if (existing.type !== "nfs" && existing.type !== "nfs4") throw new Error(`NFS target ${target} is already mounted as ${existing.type}`);
      return;
    }
    await mkdir(target, { recursive: true, mode: 0o750 });
    const host = isIP(server) === 6 ? `[${server}]` : server;
    const mountOptions = [...options, ...(readOnly ? ["ro"] : [])];
    const args = ["-t", "nfs", ...(mountOptions.length === 0 ? [] : ["-o", mountOptions.join(",")]), "--", `${host}:${exportPath}`, target];
    try {
      await this.operations.run("mount", args, signal);
    } catch (error) {
      const mounted = mountEntries(await this.operations.mountInfo()).find((entry) => entry.path === target);
      if (mounted !== undefined && (mounted.type === "nfs" || mounted.type === "nfs4")) {
        await this.operations.run("umount", [target]);
      }
      await rmdir(target).catch(() => undefined);
      throw error;
    }
  }

  async mountedTargetsWithin(root: string): Promise<string[]> {
    if (process.platform !== "linux") return [];
    return mountEntries(await this.operations.mountInfo())
      .filter((entry) => (entry.type === "nfs" || entry.type === "nfs4") && within(root, entry.path))
      .map((entry) => entry.path);
  }

  async volumeStats(path: string): Promise<{
    capacityBytes: bigint; availableBytes: bigint; usedBytes: bigint; inodes: bigint; inodesFree: bigint; inodesUsed: bigint;
  }> {
    return this.stats.collect(path);
  }

  async unmountWithin(root: string, signal?: AbortSignal): Promise<void> {
    const mounts = (await this.mountedTargetsWithin(root)).sort((left, right) => right.length - left.length);
    for (const mount of mounts) await this.operations.run("umount", [mount], signal);
  }
}
