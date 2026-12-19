import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { lstat, mkdir, readFile, readdir, realpath, rename, rm, stat, writeFile } from "node:fs/promises";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { LocalVolumeMounter } from "./local-volume.js";

const execute = promisify(execFile);
const plugin = "kubernetes.io~fc";
const stateFile = ".fc.json";

export interface FibreChannelOperations {
  list(path: string): Promise<string[]>;
  read(path: string): Promise<string>;
  realpath(path: string): Promise<string>;
  isBlockDevice(path: string): Promise<boolean>;
  write(path: string, value: string): Promise<void>;
  run(command: string, args: string[], signal?: AbortSignal): Promise<void>;
  pause(milliseconds: number, signal?: AbortSignal): Promise<void>;
}

const linuxOperations: FibreChannelOperations = {
  list: (path) => readdir(path),
  read: (path) => readFile(path, "utf8"),
  realpath,
  isBlockDevice: async (path) => (await stat(path)).isBlockDevice(),
  write: async (path, value) => { await writeFile(path, value); },
  run: async (command, args, signal) => {
    await execute(command, args, { timeout: 120_000, ...(signal === undefined ? {} : { signal }) });
  },
  pause: async (milliseconds, signal) => { await delay(milliseconds, undefined, signal === undefined ? {} : { signal }); },
};

interface FibreChannelSource {
  targetWWNs: string[];
  lun?: number;
  wwids: string[];
}

interface FibreChannelState {
  version: 1;
  source: FibreChannelSource;
  device: string;
  block: boolean;
}

export interface FibreChannelVolumeInput {
  source: Record<string, unknown>;
  podVolumeDirectory: string;
  block: boolean;
  readOnly: boolean;
  mountOptions?: string[];
  setOwnership?: (path: string) => Promise<void>;
  signal?: AbortSignal;
}

function isMissing(error: unknown): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === "ENOENT";
}

function deviceName(path: string): boolean {
  return /^\/dev\/(?:sd[a-z]+|dm-\d+)$/.test(path);
}

function sourceIdentifiers(value: Record<string, unknown>): FibreChannelSource {
  const values = (input: unknown): string[] => {
    if (input === undefined || input === null) return [];
    if (!Array.isArray(input) || input.some((entry) => typeof entry !== "string" || entry === "")) {
      throw new Error("Fibre Channel identifiers must be non-empty strings");
    }
    return input as string[];
  };
  const targetWWNs = [...new Set(values(value.targetWWNs).map((wwn) => wwn.replace(/^0x/i, "").toLowerCase()))].sort();
  const wwids = [...new Set(values(value.wwids).map((wwid) => wwid.replaceAll(" ", "_")))].sort();
  if ((targetWWNs.length === 0) === (wwids.length === 0) || targetWWNs.some((wwn) => !/^[a-f0-9]+$/.test(wwn)) ||
    wwids.some((wwid) => !/^[a-zA-Z0-9_.:+-]+$/.test(wwid))) throw new Error("Invalid Fibre Channel identifiers");
  if (targetWWNs.length > 0 && (typeof value.lun !== "number" || !Number.isInteger(value.lun) || value.lun < 0 || value.lun > 255)) {
    throw new Error("Fibre Channel targetWWNs require a LUN between 0 and 255");
  }
  return { targetWWNs, ...(targetWWNs.length === 0 ? {} : { lun: value.lun as number }), wwids };
}

function within(root: string, path: string): boolean {
  const child = relative(root, path);
  return child === "" || (child !== ".." && !child.startsWith(`..${sep}`) && !isAbsolute(child));
}

function globalName(device: string): string {
  return "fc-" + createHash("sha256").update(device).digest("hex").slice(0, 32);
}

export class FibreChannelVolumeMounter {
  private readonly mounts: LocalVolumeMounter;
  private readonly podDirectory: string;
  private pending: Promise<unknown> = Promise.resolve();

  constructor(
    podDirectory: string,
    globalDirectory: string,
    private readonly operations: FibreChannelOperations = linuxOperations,
    mounts?: LocalVolumeMounter,
  ) {
    this.podDirectory = resolve(podDirectory);
    this.mounts = mounts ?? new LocalVolumeMounter(this.podDirectory, globalDirectory, undefined, plugin);
  }

  private async exclusive<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.pending.catch(() => undefined).then(operation);
    this.pending = result;
    return result;
  }

  async mountedTargetsWithin(root: string): Promise<string[]> {
    try { await lstat(root); }
    catch (error) { if (isMissing(error)) return []; throw error; }
    return this.mounts.mountedTargetsWithin(root);
  }

  async prepare(input: FibreChannelVolumeInput): Promise<{ path: string; block: boolean; readOnly: boolean }> {
    return this.exclusive(async () => {
      if (process.platform !== "linux") throw new Error("Fibre Channel volumes require Linux");
      if (input.signal?.aborted) throw input.signal.reason ?? new Error("Operation aborted");
      const directory = resolve(input.podVolumeDirectory);
      const parts = relative(this.podDirectory, directory).split(sep);
      if (!isAbsolute(input.podVolumeDirectory) || parts.length !== 4 || parts[0] === ".." ||
        parts[1] !== "volumes" || parts[2] !== plugin || !/^[a-z0-9][a-z0-9.-]*$/.test(parts[3] ?? "")) {
        throw new Error("Invalid Fibre Channel Pod volume directory");
      }
      const source = sourceIdentifiers(input.source);
      const path = join(directory, stateFile);
      const previous = await this.readState(path);
      if (previous !== undefined && (JSON.stringify(previous.source) !== JSON.stringify(source) || previous.block !== input.block)) {
        throw new Error("Fibre Channel volume identity changed");
      }
      let devices = await this.findDevices(source);
      let device = previous !== undefined && devices.includes(previous.device) ? previous.device : devices.find((entry) => entry.startsWith("/dev/dm-"));
      if (device === undefined) {
        await this.rescan(input.signal);
        for (let attempt = 0; attempt < 20; attempt += 1) {
          devices = await this.findDevices(source);
          device = devices.find((entry) => entry.startsWith("/dev/dm-")) ?? devices[0];
          if (device !== undefined) break;
          if (attempt < 19) await this.operations.pause(500, input.signal);
        }
      }
      if (device === undefined) throw new Error("Fibre Channel device was not found");
      const state: FibreChannelState = { version: 1, source, device, block: input.block };
      if (previous === undefined || previous.device !== device) await this.writeState(path, state);
      const fsType = typeof input.source.fsType === "string" && input.source.fsType !== "" ? input.source.fsType : undefined;
      const globalReadOnly = input.source.readOnly === true || input.mountOptions?.includes("ro") === true;
      const readOnly = input.readOnly || globalReadOnly;
      const mounted = await this.mounts.mount({
        source: device, target: join(directory, "mount"), volumeName: globalName(device), block: input.block, readOnly,
        globalReadOnly, options: input.mountOptions ?? [], ...(fsType === undefined ? {} : { fsType }),
        ...(input.setOwnership === undefined ? {} : { setOwnership: input.setOwnership }),
        ...(input.signal === undefined ? {} : { signal: input.signal }),
      });
      return { path: mounted, block: input.block, readOnly };
    });
  }

  private async entries(path: string): Promise<string[]> {
    try { return (await this.operations.list(path)).sort(); }
    catch (error) { if (isMissing(error)) return []; throw error; }
  }

  private async findDevices(source: FibreChannelSource): Promise<string[]> {
    const directory = source.targetWWNs.length > 0 ? "/dev/disk/by-path" : "/dev/disk/by-id";
    const entries = await this.entries(directory);
    const devices = new Set<string>();
    for (const identifier of source.targetWWNs.length > 0 ? source.targetWWNs : source.wwids) {
      const suffix = `-fc-0x${identifier}-lun-${source.lun}`;
      const matches = entries.filter((entry) => source.targetWWNs.length > 0
        ? entry.toLowerCase() === suffix.slice(1) || entry.toLowerCase().endsWith(suffix)
        : entry === "scsi-" + identifier);
      for (const entry of matches) {
        try {
          const device = await this.operations.realpath(join(directory, entry));
          if (!deviceName(device) || !await this.operations.isBlockDevice(device)) continue;
          devices.add(device);
          if (!device.startsWith("/dev/sd")) continue;
          for (const holder of await this.entries(`/sys/block/${basename(device)}/holders`)) {
            if (!/^dm-\d+$/.test(holder)) continue;
            const uuid = await this.operations.read(`/sys/block/${holder}/dm/uuid`).catch((error: unknown) => {
              if (isMissing(error)) return "";
              throw error;
            });
            if (uuid.startsWith("mpath-") && await this.operations.isBlockDevice(`/dev/${holder}`)) devices.add(`/dev/${holder}`);
          }
        } catch (error) { if (!isMissing(error)) throw error; }
      }
    }
    return [...devices];
  }

  private async rescan(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) throw signal.reason ?? new Error("Operation aborted");
    const hosts = (await this.entries("/sys/class/scsi_host")).filter((name) => /^host\d+$/.test(name));
    await Promise.all(hosts.map((host) => this.operations.write(`/sys/class/scsi_host/${host}/scan`, "- - -")));
  }

  private async readState(path: string): Promise<FibreChannelState | undefined> {
    try {
      const info = await lstat(path);
      if (!info.isFile()) throw new Error("Invalid Fibre Channel state file");
      const value: unknown = JSON.parse(await readFile(path, "utf8"));
      if (typeof value !== "object" || value === null || !("version" in value) || value.version !== 1 ||
        !("device" in value) || typeof value.device !== "string" || !deviceName(value.device) ||
        !("block" in value) || typeof value.block !== "boolean" || !("source" in value) ||
        typeof value.source !== "object" || value.source === null) throw new Error("Invalid Fibre Channel state");
      return { version: 1, device: value.device, block: value.block, source: sourceIdentifiers(value.source as Record<string, unknown>) };
    } catch (error) { if (isMissing(error)) return undefined; throw error; }
  }

  private async writeState(path: string, state: FibreChannelState): Promise<void> {
    await mkdir(dirname(path), { recursive: true, mode: 0o750 });
    const temporary = `${path}.${randomUUID()}.tmp`;
    try {
      await writeFile(temporary, JSON.stringify(state), { mode: 0o600, flag: "wx" });
      await rename(temporary, path);
    } finally { await rm(temporary, { force: true }); }
  }

  private async states(root: string): Promise<Array<{ path: string; state: FibreChannelState }>> {
    const directory = join(root, "volumes", plugin);
    const names = await readdir(directory, { withFileTypes: true }).catch((error: unknown) => {
      if (isMissing(error)) return [];
      throw error;
    });
    const states: Array<{ path: string; state: FibreChannelState }> = [];
    for (const name of names) {
      if (!name.isDirectory()) continue;
      const path = join(directory, name.name, stateFile);
      const state = await this.readState(path);
      if (state !== undefined) states.push({ path, state });
    }
    return states;
  }

  async cleanupPod(podRoot: string, signal?: AbortSignal): Promise<void> {
    if (process.platform !== "linux") return;
    await this.exclusive(async () => {
      const root = resolve(podRoot);
      if (!within(this.podDirectory, root) || relative(this.podDirectory, root).split(sep).length !== 1 || root === this.podDirectory) {
        throw new Error("Invalid Fibre Channel Pod directory");
      }
      const current = await this.states(root);
      if (current.length === 0) return;
      await this.mounts.cleanupPod(root, signal);
      const others: FibreChannelState[] = [];
      const pods = await readdir(this.podDirectory, { withFileTypes: true }).catch((error: unknown) => {
        if (isMissing(error)) return [];
        throw error;
      });
      for (const pod of pods) {
        const path = join(this.podDirectory, pod.name);
        if (pod.isDirectory() && path !== root) others.push(...(await this.states(path)).map((entry) => entry.state));
      }
      for (const device of new Set(current.map((entry) => entry.state.device))) {
        if (others.some((state) => state.device === device)) continue;
        const referenced = await Promise.all(others.map((state) => this.findDevices(state.source)));
        if (referenced.some((devices) => devices.includes(device))) continue;
        const state = current.find((entry) => entry.state.device === device)!.state;
        if ((await this.findDevices(state.source)).includes(device)) await this.detach(device, signal);
      }
      for (const entry of current) await rm(entry.path, { force: true });
    });
  }

  private async detach(device: string, signal?: AbortSignal): Promise<void> {
    if (!deviceName(device)) throw new Error("Invalid Fibre Channel device");
    const name = basename(device);
    const slaves = name.startsWith("dm-") ? (await this.entries(`/sys/block/${name}/slaves`)).filter((entry) => /^sd[a-z]+$/.test(entry)) : [name];
    if (slaves.length === 0) throw new Error("Fibre Channel multipath device has no SCSI paths");
    const mountInfo = await this.operations.read("/proc/self/mountinfo");
    const sources = new Set(mountInfo.split("\n").flatMap((line) => {
      const source = line.split(" - ")[1]?.split(" ")[1]?.replace(/\\([0-7]{3})/g,
        (_, octal: string) => String.fromCharCode(parseInt(octal, 8)));
      return source?.startsWith("/dev/") === true ? [source] : [];
    }));
    for (const source of sources) {
      const mounted = await this.operations.realpath(source).catch((error: unknown) => {
        if (isMissing(error)) return undefined;
        throw error;
      });
      if (mounted === device || slaves.some((slave) => mounted === `/dev/${slave}`)) {
        throw new Error("Fibre Channel device is still mounted");
      }
    }
    for (const slave of slaves) {
      if (!name.startsWith("dm-") && (await this.entries(`/sys/block/${slave}/holders`)).length > 0) return;
    }
    if (name.startsWith("dm-")) await this.operations.run("multipath", ["-f", device], signal);
    for (const slave of slaves) {
      await this.operations.run("blockdev", ["--flushbufs", `/dev/${slave}`], signal);
      try { await this.operations.write(`/sys/block/${slave}/device/delete`, "1"); }
      catch (error) { if (!isMissing(error)) throw error; }
    }
  }
}
