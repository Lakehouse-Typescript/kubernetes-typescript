import { execFile } from "node:child_process";
import { mkdir, readFile, rmdir, stat } from "node:fs/promises";
import { isAbsolute, join, relative, sep } from "node:path";
import { promisify } from "node:util";

const execute = promisify(execFile);

interface LocalVolumeFile {
  dev: bigint;
  ino: bigint;
  rdev: bigint;
  isDirectory(): boolean;
  isBlockDevice(): boolean;
}

export interface LocalVolumeOperations {
  mountInfo(): Promise<string>;
  stat(path: string): Promise<LocalVolumeFile>;
  mkdir(path: string): Promise<void>;
  removeDirectory(path: string): Promise<void>;
  run(command: string, args: string[], signal?: AbortSignal): Promise<string>;
}

const linuxOperations: LocalVolumeOperations = {
  mountInfo: () => readFile("/proc/self/mountinfo", "utf8"),
  stat: (path) => stat(path, { bigint: true }),
  mkdir: async (path) => { await mkdir(path, { recursive: true, mode: 0o750 }); },
  removeDirectory: async (path) => { await rmdir(path).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "ENOENT") throw error;
  }); },
  run: async (command, args, signal) => (await execute(command, args, {
    timeout: 120_000, ...(signal === undefined ? {} : { signal }),
  })).stdout,
};

interface MountEntry { path: string; device: string; root: string; type: string; options: string[] }

function mountEntries(info: string): MountEntry[] {
  const decode = (value: string) => value.replace(/\\([0-7]{3})/g, (_, octal: string) => String.fromCharCode(parseInt(octal, 8)));
  return info.split("\n").flatMap((line) => {
    const [before, after] = line.split(" - ");
    const fields = before?.split(" ") ?? [];
    const type = after?.split(" ")[0];
    if (fields[2] === undefined || fields[3] === undefined || fields[4] === undefined || fields[5] === undefined || type === undefined) return [];
    return [{ device: fields[2], root: decode(fields[3]), path: decode(fields[4]), type, options: fields[5].split(",") }];
  });
}

function within(root: string, path: string): boolean {
  const child = relative(root, path);
  return child === "" || (child !== ".." && !child.startsWith(`..${sep}`) && !isAbsolute(child));
}

function sameMount(a: MountEntry, b: MountEntry): boolean {
  return a.device === b.device && a.root === b.root;
}

function readOnlyBindFlags(mounts: MountEntry[], source: string, requested: string[]): string[] {
  // The read-only remount must retain restrictions locked by the parent mount namespace.
  let parent: MountEntry | undefined;
  for (const entry of mounts) {
    if (entry.path.length >= (parent?.path.length ?? 0) && within(entry.path, source)) parent = entry;
  }
  const flags = parent?.options.filter(option =>
    ["nosuid", "nodev", "noexec", "noatime", "nodiratime", "nosymfollow"].includes(option) && !requested.includes(option));
  return [...(flags ?? []), "ro"];
}

export class LocalVolumeMounter {
  private pending: Promise<unknown> = Promise.resolve();

  constructor(
    private readonly podDirectory: string,
    private readonly globalDirectory: string,
    private readonly operations: LocalVolumeOperations = linuxOperations,
    private readonly pluginDirectory = "kubernetes.io~local-volume",
  ) {}

  private async exclusive<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.pending.then(operation);
    this.pending = result.catch(() => undefined);
    return result;
  }

  private isPodMount(path: string): boolean {
    const parts = relative(this.podDirectory, path).split(sep);
    return parts.length === 5 && parts[0] !== ".." && parts[1] === "volumes" &&
      parts[2] === this.pluginDirectory && parts[4] === "mount";
  }

  async mountedTargetsWithin(root: string): Promise<string[]> {
    if (process.platform !== "linux") return [];
    return mountEntries(await this.operations.mountInfo()).filter((entry) =>
      this.isPodMount(entry.path) && within(root, entry.path)).map((entry) => entry.path);
  }

  async mount(input: {
    source: string; target: string; volumeName: string; block: boolean; readOnly: boolean;
    fsType?: string; globalReadOnly?: boolean; options: string[]; signal?: AbortSignal;
    setOwnership?: (path: string) => Promise<void>;
  }): Promise<string> {
    return this.exclusive(async () => {
      if (process.platform !== "linux") throw new Error("Local volumes require Linux");
      const { source, target, volumeName, block, readOnly, signal } = input;
      if (!isAbsolute(source) || source.split(sep).includes("..") || !this.isPodMount(target) ||
        !/^[a-z0-9][a-z0-9.-]*$/.test(volumeName)) throw new Error("Invalid local volume path or name");
      const globalReadOnly = input.globalReadOnly ?? readOnly;
      if (globalReadOnly && !readOnly) throw new Error("A read-only device cannot be mounted writable");
      const sourceInfo = await this.operations.stat(source);
      if (block) {
        if (!sourceInfo.isBlockDevice()) throw new Error(`Local volume ${volumeName} requires a block device`);
        return source;
      }
      if (!sourceInfo.isDirectory() && !sourceInfo.isBlockDevice()) throw new Error(`Local volume ${volumeName} requires a directory or block device`);
      let globalPath = source;
      let mounts = mountEntries(await this.operations.mountInfo());
      if (sourceInfo.isBlockDevice()) {
        globalPath = join(this.globalDirectory, volumeName);
        const existing = mounts.find((entry) => entry.path === globalPath);
        if (existing !== undefined) {
          if ((await this.operations.stat(globalPath)).dev !== sourceInfo.rdev) throw new Error(`Local volume ${volumeName} has a different device mounted`);
          if (!readOnly && existing.options.includes("ro")) throw new Error(`Local volume ${volumeName} is mounted read-only`);
        } else {
          if (input.fsType !== undefined && !/^[a-zA-Z0-9_+-]+$/.test(input.fsType)) throw new Error(`Invalid local volume filesystem type ${input.fsType}`);
          const fsType = await this.ensureFilesystem(source, input.fsType, globalReadOnly || readOnly, signal);
          await this.operations.mkdir(globalPath);
          const options = [...input.options, ...(globalReadOnly ? ["ro"] : [])];
          const args = [...(fsType === undefined ? [] : ["-t", fsType]), ...(options.length === 0 ? [] : ["-o", options.join(",")]), "--", source, globalPath];
          await this.operations.run("mount", args, signal);
          mounts = mountEntries(await this.operations.mountInfo());
          if (!mounts.some((entry) => entry.path === globalPath)) throw new Error(`Local device mount ${globalPath} was not observed`);
        }
      }
      const existing = mounts.find((entry) => entry.path === target);
      if (existing !== undefined) {
        const [actual, expected] = await Promise.all([this.operations.stat(target), this.operations.stat(globalPath)]);
        if (actual.dev !== expected.dev || actual.ino !== expected.ino || readOnly !== existing.options.includes("ro")) throw new Error(`Local volume target ${target} has a different mount`);
        return target;
      }
      const sourceStat = await this.operations.stat(globalPath);
      let shared = false;
      for (const entry of mounts.filter((mount) => this.isPodMount(mount.path) && !mount.options.includes("ro"))) {
        const mounted = await this.operations.stat(entry.path);
        if (mounted.dev === sourceStat.dev && mounted.ino === sourceStat.ino) { shared = true; break; }
      }
      await this.operations.mkdir(target);
      try {
        const options = ["bind", ...input.options];
        if (readOnly) options.push(...readOnlyBindFlags(mounts, globalPath, input.options));
        await this.operations.run("mount", ["-o", options.join(","), "--", globalPath, target], signal);
        if (!readOnly && !shared) await input.setOwnership?.(target);
      } catch (error) {
        if (mountEntries(await this.operations.mountInfo()).some((entry) => entry.path === target)) {
          await this.operations.run("umount", [target]);
        }
        throw error;
      }
      return target;
    });
  }

  async ensureFilesystem(device: string, fsType: string | undefined, readOnly: boolean, signal?: AbortSignal): Promise<string | undefined> {
    // A device with any recognizable signature must never be formatted.
    const signatures = await this.operations.run("wipefs", ["--no-act", "--noheadings", "--output", "TYPE", "--", device], signal);
    const types = [...new Set(signatures.trim().split(/\s+/).filter(Boolean))];
    if (types.length > 0) {
      const probe = await this.operations.run("blkid", ["-p", "-o", "export", "--", device], signal);
      const fields = new Map(probe.split("\n").flatMap((line) => {
        const separator = line.indexOf("=");
        return separator < 0 ? [] : [[line.slice(0, separator), line.slice(separator + 1)] as const];
      }));
      if (types.length !== 1 || fields.get("USAGE") !== "filesystem" || fields.get("TYPE") !== types[0] ||
        (fsType !== undefined && fields.get("TYPE") !== fsType)) throw new Error(`Local device ${device} has an incompatible signature: ${types.join(", ")}`);
      return fsType;
    }
    if (readOnly) throw new Error(`Local device ${device} is unformatted and read-only`);
    const format = fsType ?? "ext4";
    await this.operations.run("mkfs", ["-t", format, "--", device], signal);
    return format;
  }

  async cleanupPod(podRoot: string, signal?: AbortSignal): Promise<void> {
    if (process.platform !== "linux") return;
    await this.exclusive(async () => {
      const root = join(podRoot, "volumes", this.pluginDirectory);
      const mounts = mountEntries(await this.operations.mountInfo());
      for (const entry of mounts.filter((mount) => within(root, mount.path)).sort((a, b) => b.path.length - a.path.length)) {
        await this.operations.run("umount", [entry.path], signal);
      }
      const remaining = mountEntries(await this.operations.mountInfo());
      const podMounts = remaining.filter((entry) => within(this.podDirectory, entry.path));
      for (const entry of remaining.filter((mount) => within(this.globalDirectory, mount.path) &&
        relative(this.globalDirectory, mount.path).split(sep).length === 1 && mount.path !== this.globalDirectory)) {
        if (podMounts.some((mount) => sameMount(mount, entry))) continue;
        await this.operations.run("umount", [entry.path], signal);
        await this.operations.removeDirectory(entry.path);
      }
    });
  }
}
