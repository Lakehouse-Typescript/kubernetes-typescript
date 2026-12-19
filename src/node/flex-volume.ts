import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { lstat, mkdir, readFile, readdir, rename, rm, rmdir, stat, symlink, writeFile } from "node:fs/promises";
import { dirname, isAbsolute, join, resolve, sep } from "node:path";
import { promisify } from "node:util";
import { record } from "../api/json.js";
import {
  flexDriverDirectory, FlexVolumeDrivers, flexUniqueName, flexVolumeOptions, type FlexVolumeSpec,
} from "../storage/flex-volume.js";
import { LocalVolumeMounter } from "./local-volume.js";

const execute = promisify(execFile);
const stateDirectory = "kubernetes.io~flexvolume";

interface FlexState {
  version: 1;
  driver: string;
  name: string;
  attach: boolean;
  readOnly: boolean;
  mountAttempted: boolean;
  mounted: boolean;
  podUnmounted: boolean;
  devicePath?: string;
}

export interface FlexMountInput {
  spec: FlexVolumeSpec;
  podUID: string;
  volumeName: string;
  podName: string;
  namespace: string;
  serviceAccount: string;
  fsGroup?: number;
  secrets?: Record<string, string>;
  attachedDevice?: (uniqueName: string) => Promise<string | undefined>;
  setOwnership?: (path: string) => Promise<void>;
  signal?: AbortSignal;
}

export interface FlexMountOperations {
  isMount(path: string): Promise<boolean>;
  run(command: string, args: string[], signal?: AbortSignal): Promise<void>;
  filesystemType?(device: string, signal?: AbortSignal): Promise<string>;
}

function missing(error: unknown): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === "ENOENT";
}

function safeName(value: string): void {
  if (!/^[a-z0-9][a-z0-9.-]*$/.test(value) || value === "." || value === "..") throw new Error("Invalid FlexVolume name");
}

const hostOperations: FlexMountOperations = {
  isMount: async (path) => {
    if (process.platform === "win32") {
      return (await lstat(path).catch((error: unknown) => { if (missing(error)) return undefined; throw error; }))?.isSymbolicLink() === true;
    }
    if (process.platform !== "linux") throw new Error("FlexVolume mounts require Linux or Windows");
    const info = await readFile("/proc/self/mountinfo", "utf8");
    return info.split("\n").some((line) => {
      const point = line.split(" - ")[0]?.split(" ")[4];
      return point?.replace(/\\([0-7]{3})/g, (_, octal: string) => String.fromCharCode(parseInt(octal, 8))) === path;
    });
  },
  run: async (command, args, signal) => {
    await execute(command, args, { timeout: 120_000, ...(signal === undefined ? {} : { signal }) });
  },
  filesystemType: async (device, signal) => {
    try {
      return (await execute("blkid", ["-p", "-s", "TYPE", "-o", "value", "--", device], {
        timeout: 120_000, ...(signal === undefined ? {} : { signal }),
      })).stdout.trim();
    } catch (error) {
      if (typeof error === "object" && error !== null && "code" in error && error.code === 2) return "";
      throw error;
    }
  },
};

export class FlexVolumeMounter {
  private readonly podDirectory: string;
  private readonly pluginDirectory: string;
  private readonly filesystems: LocalVolumeMounter;
  private readonly expanded = new Map<string, bigint>();
  private pending: Promise<unknown> = Promise.resolve();

  constructor(podDirectory: string, private readonly drivers = new FlexVolumeDrivers(),
    private readonly operations: FlexMountOperations = hostOperations) {
    this.podDirectory = resolve(podDirectory);
    this.pluginDirectory = resolve(this.podDirectory, "..", "plugins", "kubernetes.io", "flexvolume");
    this.filesystems = new LocalVolumeMounter(this.podDirectory, this.pluginDirectory);
  }

  private exclusive<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.pending.catch(() => undefined).then(operation);
    this.pending = result;
    return result;
  }

  private podRoot(uid: string): string {
    safeName(uid);
    return join(this.podDirectory, uid);
  }

  private statePath(uid: string, volumeName: string): string {
    safeName(volumeName);
    return join(this.podRoot(uid), "plugins", stateDirectory, volumeName + ".json");
  }

  private target(uid: string, driver: string, name: string): string {
    safeName(name);
    return join(this.podRoot(uid), "volumes", flexDriverDirectory(driver), name);
  }

  private deviceMountPath(driver: string, name: string): string {
    safeName(name);
    flexDriverDirectory(driver);
    return join(this.pluginDirectory, ...driver.split("/"), "mounts", name);
  }

  private async readState(path: string): Promise<FlexState | undefined> {
    try {
      const info = await lstat(path);
      if (!info.isFile()) throw new Error("Invalid FlexVolume state");
      const state = record(JSON.parse(await readFile(path, "utf8")));
      if (state?.version !== 1 || typeof state.driver !== "string" || typeof state.name !== "string" ||
        typeof state.attach !== "boolean" || typeof state.readOnly !== "boolean" ||
        typeof state.mountAttempted !== "boolean" || typeof state.mounted !== "boolean" || typeof state.podUnmounted !== "boolean") {
        throw new Error("Invalid FlexVolume state");
      }
      flexDriverDirectory(state.driver);
      safeName(state.name);
      return state as unknown as FlexState;
    } catch (error) { if (missing(error)) return undefined; throw error; }
  }

  private async writeState(path: string, state: FlexState): Promise<void> {
    await mkdir(dirname(path), { recursive: true, mode: 0o750 });
    const temporary = path + "." + randomUUID() + ".tmp";
    try {
      await writeFile(temporary, JSON.stringify(state), { mode: 0o600, flag: "wx" });
      await rename(temporary, path);
    } finally { await rm(temporary, { force: true }); }
  }

  private async states(uid?: string): Promise<Array<{ uid: string; path: string; state: FlexState }>> {
    const pods = uid === undefined
      ? (await readdir(this.podDirectory, { withFileTypes: true }).catch((error: unknown) => {
        if (missing(error)) return []; throw error;
      })).filter((entry) => entry.isDirectory() && /^[a-z0-9][a-z0-9.-]*$/.test(entry.name)).map((entry) => entry.name)
      : [uid];
    const result: Array<{ uid: string; path: string; state: FlexState }> = [];
    for (const pod of pods) {
      const directory = join(this.podRoot(pod), "plugins", stateDirectory);
      const entries = await readdir(directory, { withFileTypes: true }).catch((error: unknown) => {
        if (missing(error)) return []; throw error;
      });
      for (const entry of entries) {
        if (!entry.isFile() || !/^[a-z0-9][a-z0-9.-]*\.json$/.test(entry.name)) continue;
        const path = join(directory, entry.name);
        const state = await this.readState(path);
        if (state !== undefined) result.push({ uid: pod, path, state });
      }
    }
    return result;
  }

  async volumesInUse(): Promise<string[]> {
    return [...new Set((await this.states()).filter(({ state }) => state.attach)
      .map(({ state }) => flexUniqueName(state.driver, state.name)))].sort();
  }

  async metricVolumes(uid: string): Promise<Array<{ name: string; path: string }>> {
    const result: Array<{ name: string; path: string }> = [];
    for (const entry of await this.states(uid)) {
      if (!entry.state.mounted || entry.state.podUnmounted) continue;
      const driver = await this.drivers.get(entry.state.driver);
      if (!(await driver.initialize()).supportsMetrics) continue;
      const name = entry.path.slice(entry.path.lastIndexOf(sep) + 1, -5);
      result.push({ name, path: this.target(uid, entry.state.driver, name) });
    }
    return result;
  }

  async prepare(input: FlexMountInput): Promise<{ path: string; readOnly: boolean; selinuxRelabel: boolean; supportsMetrics: boolean }> {
    return this.exclusive(async () => {
      if (input.signal?.aborted) throw input.signal.reason ?? new Error("Operation aborted");
      safeName(input.volumeName);
      const { spec, podUID, signal } = input;
      const driver = await this.drivers.get(spec.driver);
      const capabilities = await driver.initialize(signal);
      const name = await driver.volumeName(spec, signal);
      const target = this.target(podUID, spec.driver, input.volumeName);
      const statePath = this.statePath(podUID, input.volumeName);
      let state = await this.readState(statePath);
      if (state !== undefined && (state.driver !== spec.driver || state.name !== name || state.readOnly !== spec.readOnly)) {
        throw new Error("FlexVolume source changed while mounted");
      }
      if (state === undefined) {
        state = { version: 1, driver: spec.driver, name, attach: capabilities.attach, readOnly: spec.readOnly,
          mountAttempted: false, mounted: false, podUnmounted: false };
        await this.writeState(statePath, state);
      }
      if (await this.operations.isMount(target)) {
        if (!state.mounted) await this.writeState(statePath, { ...state, mounted: true });
        return { path: target, readOnly: spec.readOnly, selinuxRelabel: capabilities.selinuxRelabel, supportsMetrics: capabilities.supportsMetrics };
      }
      if (state.attach) {
        const device = await input.attachedDevice?.(flexUniqueName(spec.driver, name));
        if (device === undefined) throw new Error("FlexVolume is waiting for attachment");
        const waiting = await driver.call("waitforattach", [device, JSON.stringify(flexVolumeOptions(spec))], signal, 120_000);
        const devicePath = waiting === undefined ? device : waiting.device ?? "";
        state = { ...state, devicePath };
        await this.writeState(statePath, state);
        const global = this.deviceMountPath(spec.driver, name);
        if (!await this.operations.isMount(global)) {
          await mkdir(global, { recursive: true, mode: 0o750 });
          const mounted = await driver.call("mountdevice", [global, devicePath, JSON.stringify(flexVolumeOptions(spec))], signal);
          if (mounted === undefined && devicePath !== "") {
            if (process.platform !== "linux" || !isAbsolute(devicePath) || !(await stat(devicePath)).isBlockDevice()) {
              throw new Error("FlexVolume default device mount requires a Linux block device");
            }
            const fsType = typeof spec.source.fsType === "string" && spec.source.fsType !== "" ? spec.source.fsType : undefined;
            if (fsType !== undefined && !/^[a-zA-Z0-9_+-]+$/.test(fsType)) throw new Error("Invalid FlexVolume filesystem type");
            const format = await this.filesystems.ensureFilesystem(devicePath, fsType, spec.readOnly, signal);
            await this.operations.run("mount", [...(format === undefined ? [] : ["-t", format]),
              ...(spec.readOnly ? ["-o", "ro"] : []), "--", devicePath, global], signal);
          }
        }
      }
      await mkdir(target, { recursive: true, mode: 0o750 });
      const extra: Record<string, string> = {
        "kubernetes.io/pod.name": input.podName,
        "kubernetes.io/pod.namespace": input.namespace,
        "kubernetes.io/pod.uid": podUID,
        "kubernetes.io/serviceAccount.name": input.serviceAccount,
      };
      if (input.fsGroup !== undefined) extra["kubernetes.io/mounterArgs.FsGroup"] = String(input.fsGroup);
      for (const [key, value] of Object.entries(input.secrets ?? {})) extra["kubernetes.io/secret/" + key] = value;
      state = { ...state, mountAttempted: true, podUnmounted: false };
      await this.writeState(statePath, state);
      const mounted = await driver.call("mount", [target, JSON.stringify(flexVolumeOptions(spec, extra))], signal);
      if (mounted === undefined) {
        if (!state.attach) throw new Error("FlexVolume driver does not support mount");
        const global = this.deviceMountPath(spec.driver, name);
        if (process.platform === "win32") {
          await rmdir(target);
          await symlink(global, target, "junction");
        } else {
          await this.operations.run("mount", ["-o", spec.readOnly ? "bind,ro" : "bind", "--", global, target], signal);
        }
      }
      if (!spec.readOnly && capabilities.fsGroup) await input.setOwnership?.(target);
      await this.writeState(statePath, { ...state, mounted: true });
      return { path: target, readOnly: spec.readOnly, selinuxRelabel: capabilities.selinuxRelabel, supportsMetrics: capabilities.supportsMetrics };
    });
  }

  async expand(input: { spec: FlexVolumeSpec; podUID: string; volumeName: string; volumeUID: string;
    oldSize: bigint; newSize: bigint; signal?: AbortSignal }): Promise<void> {
    await this.exclusive(async () => {
      const { spec, podUID, volumeName, volumeUID, oldSize, newSize, signal } = input;
      if (signal?.aborted) throw signal.reason ?? new Error("Operation aborted");
      if ((this.expanded.get(volumeUID) ?? 0n) >= newSize) return;
      const driver = await this.drivers.get(spec.driver);
      if (!(await driver.initialize(signal)).requiresFSResize) return;
      const state = await this.readState(this.statePath(podUID, volumeName));
      if (state === undefined || !state.mounted || state.podUnmounted) throw new Error("FlexVolume is not mounted");
      const target = this.target(podUID, spec.driver, volumeName), device = state.devicePath ?? "";
      const result = await driver.call("expandfs", [JSON.stringify(flexVolumeOptions(spec)), device, target,
        newSize.toString(), oldSize.toString()], signal);
      if (result === undefined) {
        if (process.platform !== "linux" || !isAbsolute(device) || this.operations.filesystemType === undefined) {
          throw new Error("FlexVolume default filesystem expansion requires a Linux block device");
        }
        const type = await this.operations.filesystemType(device, signal);
        if (type === "ext3" || type === "ext4") await this.operations.run("resize2fs", [device], signal);
        else if (type === "xfs") await this.operations.run("xfs_growfs", ["-d", target], signal);
        else if (type === "btrfs") await this.operations.run("btrfs", ["filesystem", "resize", "max", target], signal);
        else if (type !== "") throw new Error(`FlexVolume filesystem ${type} cannot be expanded`);
      }
      this.expanded.set(volumeUID, newSize);
    });
  }

  async cleanupPod(uid: string, signal?: AbortSignal): Promise<void> {
    await this.exclusive(async () => {
      for (const entry of await this.states(uid)) {
        let { state } = entry;
        const volumeName = entry.path.slice(entry.path.lastIndexOf(sep) + 1, -5);
        const target = this.target(uid, state.driver, volumeName);
        const driver = await this.drivers.get(state.driver);
        await driver.initialize(signal);
        if (state.mountAttempted && !state.podUnmounted) {
          const exists = await lstat(target).catch((error: unknown) => { if (missing(error)) return undefined; throw error; });
          if (exists !== undefined) {
            const result = await driver.call("unmount", [target], signal);
            if (result === undefined && await this.operations.isMount(target)) {
              if (process.platform === "win32") await rm(target);
              else await this.operations.run("umount", [target], signal);
            }
            await rmdir(target).catch((error: unknown) => { if (!missing(error)) throw error; });
          }
          state = { ...state, podUnmounted: true };
          await this.writeState(entry.path, state);
        }
        if (state.attach) {
          const shared = (await this.states()).some((other) => other.path !== entry.path && other.state.attach &&
            other.state.driver === state.driver && other.state.name === state.name && !other.state.podUnmounted);
          const global = this.deviceMountPath(state.driver, state.name);
          if (!shared && await this.operations.isMount(global)) {
            const result = await driver.call("unmountdevice", [global], signal);
            if (result === undefined) {
              if (process.platform === "win32") await rm(global);
              else await this.operations.run("umount", [global], signal);
            }
            await rmdir(global).catch((error: unknown) => { if (!missing(error)) throw error; });
          }
        }
        await rm(entry.path, { force: true });
      }
    });
  }
}
