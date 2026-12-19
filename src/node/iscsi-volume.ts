import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { isIP } from "node:net";
import { chmod, mkdir, readFile, readdir, realpath, rename, rm, stat, writeFile } from "node:fs/promises";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { promisify } from "node:util";

const execute = promisify(execFile);
const deviceDirectory = "/dev/disk/by-path";
const iscsiSessionDirectory = "/sys/class/iscsi_session";
const iscsiPluginDirectory = "kubernetes.io~iscsi";
const iscsiStateFile = ".iscsi.json";
const iscsiCommandTimeoutMs = 120_000;
const deviceDiscoveryTimeoutMs = 30_000;
const multipathDiscoveryTimeoutMs = 10_000;

interface MountEntry {
  path: string;
  device: string;
  root: string;
  type: string;
  source: string;
  options: string[];
}

interface IscsiSessionRef {
  portal: string;
  iqn: string;
  iface: string;
  ownedInterface: boolean;
}

interface IscsiVolumeState {
  version: 1;
  mountKey: string;
  globalMountPath: string;
  targetPath: string;
  block: boolean;
  sessions: IscsiSessionRef[];
}

export interface IscsiVolumeOperations {
  mountInfo(): Promise<string>;
  readFile(path: string): Promise<string>;
  readLinkDirectory(path: string): Promise<string[]>;
  realpath(path: string): Promise<string>;
  isBlockDevice(path: string): Promise<boolean>;
  makeDirectory(path: string): Promise<void>;
  removePath(path: string): Promise<void>;
  rename(from: string, to: string): Promise<void>;
  setMode(path: string, mode: number): Promise<void>;
  run(command: string, args: string[], signal?: AbortSignal): Promise<string>;
  writeFile(path: string, value: string, mode?: number): Promise<void>;
  pause(milliseconds: number, signal?: AbortSignal): Promise<void>;
}

const linuxOperations: IscsiVolumeOperations = {
  mountInfo: () => readFile("/proc/self/mountinfo", "utf8"),
  readFile: (path) => readFile(path, "utf8"),
  readLinkDirectory: async (path) => (await readdir(path)).sort(),
  realpath,
  isBlockDevice: async (path) => (await stat(path)).isBlockDevice(),
  makeDirectory: async (path) => { await mkdir(path, { recursive: true, mode: 0o750 }); },
  removePath: async (path) => { await rm(path, { recursive: true, force: true }); },
  rename,
  setMode: chmod,
  run: async (command, args, signal) => (await execute(command, args, {
    timeout: iscsiCommandTimeoutMs,
    maxBuffer: 4 * 1024 * 1024,
    ...(signal === undefined ? {} : { signal }),
  })).stdout,
  writeFile: async (path, value, mode) => { await writeFile(path, value, mode === undefined ? undefined : { mode }); },
  pause: async (milliseconds, signal) => new Promise((resolvePause, reject) => {
    if (signal?.aborted) {
      reject(signal.reason ?? new Error("Operation aborted"));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolvePause();
    }, milliseconds);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new Error("Operation aborted"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  }),
};

function decodeMountField(value: string): string {
  return value.replace(/\\([0-7]{3})/g, (_, octal: string) => String.fromCharCode(parseInt(octal, 8)));
}

function mountEntries(info: string): MountEntry[] {
  return info.split("\n").flatMap((line) => {
    const [before, after] = line.split(" - ");
    const fields = before?.split(" ") ?? [];
    const afterFields = after?.split(" ") ?? [];
    if (fields[2] === undefined || fields[3] === undefined || fields[4] === undefined || fields[5] === undefined ||
      afterFields[0] === undefined || afterFields[1] === undefined) return [];
    return [{
      device: fields[2],
      root: decodeMountField(fields[3]),
      path: decodeMountField(fields[4]),
      options: fields[5].split(","),
      type: afterFields[0],
      source: decodeMountField(afterFields[1]),
    }];
  });
}

function within(root: string, path: string): boolean {
  const child = relative(root, path);
  return child === "" || (child !== ".." && !child.startsWith(`..${sep}`) && !isAbsolute(child));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isErrno(error: unknown, code: string): boolean {
  return isRecord(error) && error.code === code;
}

function cleanName(value: unknown, label: string, allowEmpty = false): string {
  if (typeof value !== "string" || (!allowEmpty && value === "") || /[\0\s/]/.test(value)) {
    throw new Error(`iSCSI ${label} is invalid`);
  }
  return value;
}

function normalizedPortal(value: unknown): string {
  if (typeof value !== "string" || value === "" || /[\0\s/]/.test(value)) {
    throw new Error("iSCSI target portal is invalid");
  }
  let address: string;
  let port = 3260;
  if (value.startsWith("[")) {
    const match = /^\[([0-9a-fA-F:.]+)\](?::(\d+))?$/.exec(value);
    if (match === null || isIP(match[1] ?? "") !== 6) throw new Error("iSCSI target portal is invalid");
    address = match[1] ?? "";
    if (match[2] !== undefined) port = Number(match[2]);
    address = `[${address}]`;
  } else if (isIP(value) === 6) {
    address = `[${value}]`;
  } else {
    const separator = value.lastIndexOf(":");
    const host = separator < 0 ? value : value.slice(0, separator);
    if (isIP(host) !== 4) throw new Error("iSCSI target portal must use an IP address");
    address = host;
    if (separator >= 0) {
      const rawPort = value.slice(separator + 1);
      if (!/^\d+$/.test(rawPort)) throw new Error("iSCSI target portal port is invalid");
      port = Number(rawPort);
    }
  }
  if (!Number.isInteger(port) || port < 1 || port > 65_535) throw new Error("iSCSI target portal port is invalid");
  return `${address}:${port}`;
}

function parsePortal(value: string): { address: string; port: string; pathAddress: string } {
  const match = /^\[([^\]]+)\]:(\d+)$/.exec(value);
  if (match !== null) return { address: match[1] ?? "", port: match[2] ?? "3260", pathAddress: match[1] ?? "" };
  const separator = value.lastIndexOf(":");
  return { address: value.slice(0, separator), port: value.slice(separator + 1), pathAddress: value.slice(0, separator) };
}

function mountOptionList(options: string[]): string[] {
  return options.map((option) => {
    if (option === "" || /[\0,\s]/.test(option)) throw new Error("iSCSI mount option is invalid");
    return option;
  });
}

function optionalNumber(value: unknown, fallback: number): number {
  if (value === undefined || value === null) return fallback;
  const parsed = typeof value === "number" ? value : Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > 2_147_483_647) throw new Error("iSCSI LUN must be a non-negative 32-bit integer");
  return parsed;
}

function sessionKey(session: IscsiSessionRef): string {
  return `${session.iqn}\0${session.portal}\0${session.iface}`;
}

function stateFromJson(value: unknown): IscsiVolumeState | undefined {
  if (!isRecord(value) || value.version !== 1 || typeof value.mountKey !== "string" ||
    typeof value.globalMountPath !== "string" || typeof value.targetPath !== "string" || typeof value.block !== "boolean" ||
    !Array.isArray(value.sessions)) return undefined;
  const sessions = value.sessions.flatMap((entry): IscsiSessionRef[] => {
    if (!isRecord(entry) || typeof entry.portal !== "string" || typeof entry.iqn !== "string" ||
      typeof entry.iface !== "string" || typeof entry.ownedInterface !== "boolean") return [];
    return [{ portal: entry.portal, iqn: entry.iqn, iface: entry.iface, ownedInterface: entry.ownedInterface }];
  });
  if (sessions.length !== value.sessions.length) return undefined;
  return {
    version: 1,
    mountKey: value.mountKey,
    globalMountPath: value.globalMountPath,
    targetPath: value.targetPath,
    block: value.block,
    sessions,
  };
}

export interface IscsiVolumeInput {
  source: Record<string, unknown>;
  secret: Record<string, string>;
  podVolumeDirectory: string;
  targetPath: string;
  block: boolean;
  readOnly: boolean;
  mountOptions?: string[];
  setOwnership?: (path: string) => Promise<void>;
  signal?: AbortSignal;
}

export interface PreparedIscsiVolume {
  path: string;
  block: boolean;
  readOnly: boolean;
}

export class IscsiVolumeMounter {
  private readonly pendingOperations = new Map<string, Promise<unknown>>();
  private readonly podDataDirectory: string;
  private readonly globalMountDirectory: string;

  constructor(
    podDataDirectory: string,
    globalMountDirectory: string,
    private readonly operations: IscsiVolumeOperations = linuxOperations,
  ) {
    this.podDataDirectory = resolve(podDataDirectory);
    this.globalMountDirectory = resolve(globalMountDirectory);
  }

  async mountedTargetsWithin(root: string): Promise<string[]> {
    if (process.platform !== "linux") return [];
    const targetRoot = resolve(root);
    return mountEntries(await this.operations.mountInfo())
      .filter((entry) => within(targetRoot, entry.path))
      .map((entry) => entry.path);
  }

  private async exclusive<T>(key: string, operation: () => Promise<T>): Promise<T> {
    const previous = this.pendingOperations.get(key) ?? Promise.resolve();
    const result = previous.catch(() => undefined).then(operation);
    this.pendingOperations.set(key, result);
    try {
      return await result;
    } finally {
      if (this.pendingOperations.get(key) === result) this.pendingOperations.delete(key);
    }
  }

  async prepare(input: IscsiVolumeInput): Promise<PreparedIscsiVolume> {
    if (process.platform !== "linux") throw new Error("Native iSCSI volumes require Linux");
    if (!isAbsolute(input.podVolumeDirectory) || !within(this.podDataDirectory, resolve(input.podVolumeDirectory)) ||
      !isAbsolute(input.targetPath) || !within(resolve(input.podVolumeDirectory), resolve(input.targetPath))) {
      throw new Error("iSCSI volume paths must stay within their managed directories");
    }
    const targetPortal = normalizedPortal(input.source.targetPortal);
    const portalValues = input.source.portals === undefined ? [] : input.source.portals;
    if (!Array.isArray(portalValues) || portalValues.some((entry) => typeof entry !== "string")) {
      throw new Error("iSCSI target portals must be an array of IP addresses");
    }
    const portals = [...new Set([targetPortal, ...portalValues.map(normalizedPortal)])];
    const iqn = cleanName(input.source.iqn, "target name");
    if (!/^(?:iqn\.[^\0\s/]+|eui\.[a-fA-F0-9]{16}|naa\.[a-fA-F0-9]{16,})$/.test(iqn)) {
      throw new Error("iSCSI target name must be a valid qualified name");
    }
    const lun = optionalNumber(input.source.lun, 0);
    const requestedInterfaceValue = input.source.iscsiInterface;
    const requestedInterface = requestedInterfaceValue === undefined || requestedInterfaceValue === "" ? "default"
      : cleanName(requestedInterfaceValue, "interface");
    const initiatorNameValue = input.source.initiatorName;
    const initiatorName = initiatorNameValue === undefined ? "" : cleanName(initiatorNameValue, "initiator name");
    if (initiatorName !== "" && !/^(?:iqn\.[^\0\s/]+|eui\.[a-fA-F0-9]{16}|naa\.[a-fA-F0-9]{16,})$/.test(initiatorName)) {
      throw new Error("iSCSI initiator name must be a valid qualified name");
    }
    const iface = initiatorName === ""
      ? requestedInterface
      : `k8s-${createHash("sha256").update(`${requestedInterface}\0${initiatorName}\0${iqn}\0${lun}`).digest("hex").slice(0, 20)}`;
    const ownedInterface = initiatorName !== "";
    const chapDiscovery = input.source.chapAuthDiscovery === true;
    const chapSession = input.source.chapAuthSession === true;
    if ((chapDiscovery || chapSession) && Object.keys(input.secret).length === 0) {
      throw new Error("iSCSI CHAP authentication requires a referenced Secret");
    }
    const fsTypeValue = input.source.fsType;
    const fsType = fsTypeValue === undefined || fsTypeValue === "" ? "ext4" : cleanName(fsTypeValue, "filesystem type");
    if (!/^[A-Za-z0-9_+-]+$/.test(fsType)) throw new Error("iSCSI filesystem type is invalid");
    const mountOptions = mountOptionList(input.mountOptions ?? []);
    const sourceReadOnly = input.readOnly || input.source.readOnly === true;
    const globalReadOnly = input.source.readOnly === true || mountOptions.includes("ro");
    const targetReadOnly = sourceReadOnly || mountOptions.includes("ro");
    const effectiveOptions = mountOptions.filter((option) => option !== "rw" && option !== "ro");
    if (globalReadOnly) effectiveOptions.push("ro");
    else if (mountOptions.includes("rw")) effectiveOptions.push("rw");
    const mountKey = createHash("sha256")
      .update(`${iqn}\0${lun}\0${iface}\0${portals.join(",")}\0${fsType}\0${effectiveOptions.join(",")}`)
      .digest("hex");
    const globalMountPath = join(this.globalMountDirectory, mountKey);
    const targetPath = resolve(input.targetPath);
    const sessions = portals.map((portal) => ({ portal, iqn, iface, ownedInterface }));
    const state: IscsiVolumeState = { version: 1, mountKey, globalMountPath, targetPath, block: input.block, sessions };
    const statePath = join(input.podVolumeDirectory, iscsiStateFile);
    const targetOperationKey = `${iqn}\0${iface}`;

    return this.exclusive(targetOperationKey, async () => {
      await this.persistState(statePath, state);
      await this.ensureInterface(requestedInterface, iface, initiatorName, input.signal);
      const device = await this.attach(iqn, lun, portals, iface, chapDiscovery, chapSession, input.secret, input.signal);
      if (input.block) return { path: device, block: true, readOnly: sourceReadOnly };
      const mountedPath = await this.mountFilesystem({
        device,
        fsType,
        options: effectiveOptions,
        globalReadOnly,
        targetReadOnly,
        globalMountPath,
        targetPath,
        ...(input.setOwnership === undefined ? {} : { setOwnership: input.setOwnership }),
        signal: input.signal,
      });
      return { path: mountedPath, block: false, readOnly: targetReadOnly };
    });
  }

  private async persistState(path: string, state: IscsiVolumeState): Promise<void> {
    await this.operations.makeDirectory(dirname(path));
    const temporary = `${path}.${randomUUID()}.tmp`;
    try {
      await this.operations.writeFile(temporary, JSON.stringify(state), 0o600);
      await this.operations.setMode(temporary, 0o600);
      await this.operations.rename(temporary, path);
    } catch (error) {
      await this.operations.removePath(temporary).catch(() => undefined);
      throw error;
    }
  }

  private async ensureInterface(base: string, iface: string, initiatorName: string, signal?: AbortSignal): Promise<void> {
    if (initiatorName === "") return;
    const existing = await this.operations.run("iscsiadm", ["-m", "iface", "-I", iface, "-o", "show"], signal).catch(() => undefined);
    if (existing !== undefined) {
      const configured = /^iface\.initiatorname\s*=\s*(\S+)\s*$/m.exec(existing)?.[1];
      if (configured !== initiatorName) throw new Error("iSCSI interface already exists with a different initiator name");
      return;
    }
    let baseSettings: string;
    try {
      baseSettings = await this.operations.run("iscsiadm", ["-m", "iface", "-I", base, "-o", "show"], signal);
    } catch {
      throw new Error("iSCSI base interface could not be read");
    }
    try {
      await this.operations.run("iscsiadm", ["-m", "iface", "-I", iface, "-o", "new"], signal);
    } catch {
      const racedSettings = await this.operations.run("iscsiadm", ["-m", "iface", "-I", iface, "-o", "show"], signal).catch(() => undefined);
      if (racedSettings === undefined || /^iface\.initiatorname\s*=\s*(\S+)\s*$/m.exec(racedSettings)?.[1] !== initiatorName) {
        throw new Error("iSCSI interface could not be created");
      }
      return;
    }
    const settings = new Map<string, string>();
    for (const line of baseSettings.split("\n")) {
      const match = /^(iface\.[^\s=]+)\s*=\s*(\S+)\s*$/.exec(line);
      if (match !== null && match[1] !== "iface.iscsi_ifacename" && match[2] !== "<empty>") {
        settings.set(match[1]!, match[2]!);
      }
    }
    settings.set("iface.initiatorname", initiatorName);
    try {
      for (const [key, value] of [...settings].sort(([left], [right]) => left.localeCompare(right))) {
        await this.operations.run("iscsiadm", ["-m", "iface", "-I", iface, "-o", "update", "-n", key, "-v", value], signal);
      }
    } catch {
      await this.operations.run("iscsiadm", ["-m", "iface", "-I", iface, "-o", "delete"], signal).catch(() => undefined);
      throw new Error("iSCSI interface settings could not be applied");
    }
  }

  private async attach(
    iqn: string,
    lun: number,
    portals: string[],
    iface: string,
    chapDiscovery: boolean,
    chapSession: boolean,
    secret: Record<string, string>,
    signal?: AbortSignal,
  ): Promise<string> {
    let lastPortalError: Error | undefined;
    const devicePaths = new Map<string, string>();
    const maxAttempts = portals.length > 1 ? 5 : 1;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      for (const portal of portals) {
        if (devicePaths.has(portal)) continue;
        try {
          await this.discover(portal, iface, chapDiscovery, secret, signal);
          await this.configureNode(portal, iqn, iface, chapSession, secret, signal);
          const args = ["-m", "node", "-p", portal, "-T", iqn, "-I", iface, "--login"];
          try {
            await this.operations.run("iscsiadm", args, signal);
          } catch (error) {
            if (!isRecord(error) || error.code !== 15) throw new Error("iSCSI session login failed", { cause: error });
          }
          await this.operations.run("iscsiadm", ["-m", "node", "-p", portal, "-T", iqn, "-I", iface,
            "-o", "update", "-n", "node.startup", "-v", "manual"], signal).catch(() => undefined);
          await this.scanLun(portal, iqn, iface, lun);
          const device = await this.waitForDevice(portal, iqn, lun, signal);
          if (device !== undefined) devicePaths.set(portal, device);
          else lastPortalError = new Error("iSCSI device did not appear after login");
        } catch (error) {
          if (signal?.aborted) throw error;
          lastPortalError = error instanceof Error ? error : new Error("iSCSI target discovery failed");
        }
      }
      if (devicePaths.size === portals.length || (devicePaths.size >= 2 && attempt >= 2) ||
        (devicePaths.size === 1 && attempt === maxAttempts)) break;
      if (attempt < maxAttempts) await this.operations.pause(1_000, signal);
    }
    if (devicePaths.size === 0) throw lastPortalError ?? new Error("iSCSI target has no available device paths");
    const paths = [...devicePaths.values()];
    const multipathTimeout = portals.length > 1 ? multipathDiscoveryTimeoutMs : 0;
    const deadline = Date.now() + multipathTimeout;
    for (;;) {
      for (const path of paths) {
        const mapped = await this.findMultipathDevice(path, signal);
        if (mapped !== undefined) return mapped;
      }
      if (Date.now() >= deadline) break;
      await this.operations.pause(1_000, signal);
    }
    return paths[0]!;
  }

  private async discover(
    portal: string,
    iface: string,
    chapDiscovery: boolean,
    secret: Record<string, string>,
    signal?: AbortSignal,
  ): Promise<void> {
    if (!chapDiscovery) {
      try {
        await this.operations.run("iscsiadm", ["-m", "discovery", "-t", "sendtargets", "-p", portal, "-I", iface], signal);
      } catch {
        throw new Error("iSCSI target discovery failed");
      }
      return;
    }
    const discoveryArgs = ["-m", "discoverydb", "-t", "sendtargets", "-p", portal, "-I", iface];
    await this.operations.run("iscsiadm", [...discoveryArgs, "-o", "new"], signal).catch(() => undefined);
    await this.updateChap(discoveryArgs, "discovery.sendtargets.auth", secret, signal);
    try {
      await this.operations.run("iscsiadm", [...discoveryArgs, "--discover"], signal);
    } catch {
      throw new Error("iSCSI CHAP target discovery failed");
    }
  }

  private async configureNode(
    portal: string,
    iqn: string,
    iface: string,
    chapSession: boolean,
    secret: Record<string, string>,
    signal?: AbortSignal,
  ): Promise<void> {
    const nodeArgs = ["-m", "node", "-p", portal, "-T", iqn, "-I", iface];
    await this.operations.run("iscsiadm", [...nodeArgs, "-o", "update", "-n", "node.session.scan", "-v", "manual"], signal)
      .catch(() => undefined);
    if (chapSession) await this.updateChap(nodeArgs, "node.session.auth", secret, signal);
  }

  private async updateChap(
    iscsiArgs: string[],
    prefix: "discovery.sendtargets.auth" | "node.session.auth",
    secret: Record<string, string>,
    signal?: AbortSignal,
  ): Promise<void> {
    const keys = prefix === "discovery.sendtargets.auth"
      ? ["username", "password", "username_in", "password_in"]
      : ["username", "password", "username_in", "password_in"];
    const usernameKey = prefix === "discovery.sendtargets.auth" ? "discovery.sendtargets.auth.username" : "node.session.auth.username";
    const passwordKey = prefix === "discovery.sendtargets.auth" ? "discovery.sendtargets.auth.password" : "node.session.auth.password";
    const username = secret[usernameKey];
    const password = secret[passwordKey];
    if (username === undefined || username === "" || password === undefined || password === "") {
      throw new Error("iSCSI CHAP Secret requires a username and password");
    }
    const usernameInKey = prefix === "discovery.sendtargets.auth"
      ? "discovery.sendtargets.auth.username_in" : "node.session.auth.username_in";
    const passwordInKey = prefix === "discovery.sendtargets.auth"
      ? "discovery.sendtargets.auth.password_in" : "node.session.auth.password_in";
    if ((secret[usernameInKey] === undefined) !== (secret[passwordInKey] === undefined)) {
      throw new Error("iSCSI mutual CHAP Secret requires both reverse credentials");
    }
    try {
      await this.operations.run("iscsiadm", [...iscsiArgs, "-o", "update", "-n", `${prefix}.authmethod`, "-v", "CHAP"], signal);
      for (const key of keys) {
        const value = secret[`${prefix}.${key}`];
        if (value === undefined || value === "") continue;
        if (value.includes("\0")) throw new Error("iSCSI CHAP Secret contains an invalid value");
        await this.operations.run("iscsiadm", [...iscsiArgs, "-o", "update", "-n", `${prefix}.${key}`, "-v", value], signal);
      }
    } catch {
      if (signal?.aborted) throw signal.reason ?? new Error("Operation aborted");
      throw new Error("iSCSI CHAP settings could not be applied");
    }
  }

  private async scanLun(portal: string, iqn: string, iface: string, lun: number): Promise<void> {
    let sessions: string[];
    try {
      sessions = await this.operations.readLinkDirectory(iscsiSessionDirectory);
    } catch {
      throw new Error("iSCSI session information is unavailable");
    }
    const normalized = parsePortal(portal);
    let matched = false;
    for (const session of sessions.filter((entry) => /^session\d+$/.test(entry))) {
      const root = join(iscsiSessionDirectory, session);
      const [targetName, address, port, sessionInterface] = await Promise.all([
        this.operations.readFile(join(root, "targetname")).catch(() => ""),
        this.operations.readFile(join(root, "persistent_address")).catch(() => ""),
        this.operations.readFile(join(root, "persistent_port")).catch(() => ""),
        this.operations.readFile(join(root, "ifacename")).catch(() => ""),
      ]);
      if (targetName.trim() !== iqn || address.trim().replace(/^\[|\]$/g, "") !== normalized.address.replace(/^\[|\]$/g, "") ||
        port.trim() !== normalized.port || sessionInterface.trim() !== iface) continue;
      const targets = await this.operations.readLinkDirectory(join(root, "device")).catch(() => []);
      const target = targets.find((entry) => /^target\d+:\d+:\d+$/.test(entry));
      const host = target === undefined ? undefined : /^target(\d+):/.exec(target)?.[1];
      if (host === undefined) continue;
      try {
        await this.operations.writeFile(`/sys/class/scsi_host/host${host}/scan`, `0 0 ${lun}`);
        matched = true;
      } catch {
        throw new Error("iSCSI LUN scan failed");
      }
    }
    if (!matched) throw new Error("iSCSI session could not be mapped to a SCSI host");
  }

  private async waitForDevice(portal: string, iqn: string, lun: number, signal?: AbortSignal): Promise<string | undefined> {
    const parsed = parsePortal(portal);
    const suffix = `-iscsi-${iqn}-lun-${lun}`;
    const exactPath = join(deviceDirectory, `ip-${parsed.pathAddress}:${parsed.port}${suffix}`);
    const deadline = Date.now() + deviceDiscoveryTimeoutMs;
    for (;;) {
      try {
        if (await this.operations.isBlockDevice(exactPath)) return await this.operations.realpath(exactPath);
      } catch {
        // Device nodes can take several seconds to appear after a successful scan.
      }
      const paths = await this.operations.readLinkDirectory(deviceDirectory).catch(() => []);
      const candidates = paths.filter((entry) => entry.endsWith(suffix) && entry.includes(`-ip-${parsed.pathAddress}:${parsed.port}-`));
      for (const candidate of candidates) {
        const path = join(deviceDirectory, candidate);
        try {
          if (await this.operations.isBlockDevice(path)) return await this.operations.realpath(path);
        } catch {
          // Retry after udev creates the device node.
        }
      }
      if (Date.now() >= deadline) return undefined;
      await this.operations.pause(1_000, signal);
    }
  }

  private async findMultipathDevice(device: string, signal?: AbortSignal): Promise<string | undefined> {
    const output = await this.operations.run("multipath", ["-ll"], signal).catch(() => undefined);
    if (output === undefined) return undefined;
    const pathName = basename(device);
    let mapName: string | undefined;
    let matchedMap: string | undefined;
    for (const line of output.split("\n")) {
      const header = /^\s*(\S+)(?:\s+\(([^)]+)\))?\s+(dm-\d+)\b/.exec(line);
      if (header !== null) mapName = header[1];
      if (mapName !== undefined && line.split(/\s+/).includes(pathName)) {
        matchedMap = mapName;
      }
    }
    if (matchedMap === undefined) return undefined;
    for (const candidate of [join("/dev/mapper", matchedMap), join("/dev", matchedMap)]) {
      try {
        if (await this.operations.isBlockDevice(candidate)) return await this.operations.realpath(candidate);
      } catch {
        // Try the other device path.
      }
    }
    return undefined;
  }

  private async mountFilesystem(input: {
    device: string; fsType: string; options: string[]; globalReadOnly: boolean; targetReadOnly: boolean;
    globalMountPath: string; targetPath: string; setOwnership?: (path: string) => Promise<void>; signal?: AbortSignal;
  }): Promise<string> {
    const mountInfo = await this.operations.mountInfo();
    let mounts = mountEntries(mountInfo);
    const existingGlobal = mounts.find((entry) => entry.path === input.globalMountPath);
    const sourcePath = await this.operations.realpath(input.device);
    if (existingGlobal === undefined) {
      await this.operations.makeDirectory(input.globalMountPath);
      const options = [...input.options];
      const args = ["-t", input.fsType, ...(options.length === 0 ? [] : ["-o", options.join(",")]), "--", sourcePath, input.globalMountPath];
      try {
        await this.operations.run("mount", args, input.signal);
      } catch {
        const appeared = mountEntries(await this.operations.mountInfo()).find((entry) => entry.path === input.globalMountPath);
        if (appeared === undefined) throw new Error("iSCSI filesystem mount failed");
      }
      mounts = mountEntries(await this.operations.mountInfo());
    } else {
      if (existingGlobal.type !== input.fsType || existingGlobal.options.includes("ro") !== input.globalReadOnly) {
        throw new Error("iSCSI global mount has incompatible filesystem or access mode");
      }
      let mountedSource: string;
      try {
        mountedSource = await this.operations.realpath(existingGlobal.source);
      } catch {
        mountedSource = existingGlobal.source;
      }
      if (mountedSource !== sourcePath) throw new Error("iSCSI global mount uses a different device");
    }
    const globalMount = mounts.find((entry) => entry.path === input.globalMountPath);
    if (globalMount === undefined || globalMount.type !== input.fsType || globalMount.options.includes("ro") !== input.globalReadOnly) {
      throw new Error("iSCSI filesystem mount was not observed with the requested access mode");
    }
    let mountedSource: string;
    try {
      mountedSource = await this.operations.realpath(globalMount.source);
    } catch {
      mountedSource = globalMount.source;
    }
    if (mountedSource !== sourcePath) throw new Error("iSCSI global mount uses a different device");
    if (!input.globalReadOnly) await input.setOwnership?.(input.globalMountPath);
    const existingTarget = mounts.find((entry) => entry.path === input.targetPath);
    if (existingTarget !== undefined) {
      if (existingTarget.device !== globalMount.device || existingTarget.root !== globalMount.root ||
        existingTarget.options.includes("ro") !== input.targetReadOnly) {
        throw new Error("iSCSI Pod mount has incompatible device or access mode");
      }
      return input.targetPath;
    }
    await this.operations.makeDirectory(input.targetPath);
    try {
      await this.operations.run("mount", ["--bind", input.globalMountPath, input.targetPath], input.signal);
      if (input.targetReadOnly && !globalMount.options.includes("ro")) {
        await this.operations.run("mount", ["-o", "remount,bind,ro", input.targetPath], input.signal);
      }
      const mounted = mountEntries(await this.operations.mountInfo()).find((entry) => entry.path === input.targetPath);
      if (mounted === undefined || mounted.device !== globalMount.device || mounted.root !== globalMount.root ||
        mounted.options.includes("ro") !== input.targetReadOnly) throw new Error("iSCSI Pod mount was not observed");
    } catch (error) {
      if (mountEntries(await this.operations.mountInfo()).some((entry) => entry.path === input.targetPath)) {
        await this.operations.run("umount", [input.targetPath]).catch(() => undefined);
      }
      if (error instanceof Error && error.message.startsWith("iSCSI")) throw error;
      throw new Error("iSCSI Pod mount failed", { cause: error });
    }
    return input.targetPath;
  }

  private async podStates(podRoot: string): Promise<Array<{ path: string; state: IscsiVolumeState }>> {
    const volumeRoot = join(podRoot, "volumes", iscsiPluginDirectory);
    const entries = await this.operations.readLinkDirectory(volumeRoot).catch((error: unknown) => {
      if (isErrno(error, "ENOENT")) return [];
      throw error;
    });
    const states: Array<{ path: string; state: IscsiVolumeState }> = [];
    for (const entry of entries) {
      const path = join(volumeRoot, entry, iscsiStateFile);
      let contents: string;
      try {
        contents = await this.operations.readFile(path);
      } catch (error) {
        if (isErrno(error, "ENOENT")) continue;
        throw error;
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(contents);
      } catch {
        throw new Error(`iSCSI state ${path} is invalid`);
      }
      const state = stateFromJson(parsed);
      const expectedGlobalPath = state === undefined ? undefined : join(this.globalMountDirectory, state.mountKey);
      const expectedTargetPath = join(volumeRoot, entry, "mount");
      let validSessions = state !== undefined && state.sessions.length > 0;
      if (state !== undefined) {
        for (const session of state.sessions) {
          try {
            cleanName(session.iqn, "target name");
            cleanName(session.iface, "interface");
            if (normalizedPortal(session.portal) !== session.portal ||
              !/^(?:iqn\.[^\0\s/]+|eui\.[a-fA-F0-9]{16}|naa\.[a-fA-F0-9]{16,})$/.test(session.iqn) ||
              session.ownedInterface && !session.iface.startsWith("k8s-")) validSessions = false;
          } catch {
            validSessions = false;
          }
        }
      }
      if (state === undefined || !/^[a-f0-9]{64}$/.test(state.mountKey) ||
        state.globalMountPath !== expectedGlobalPath || state.targetPath !== expectedTargetPath || !validSessions) {
        throw new Error(`iSCSI state ${path} is invalid`);
      }
      states.push({ path, state });
    }
    return states;
  }

  private async allOtherStates(podRoot: string): Promise<IscsiVolumeState[]> {
    const entries = await this.operations.readLinkDirectory(this.podDataDirectory).catch((error: unknown) => {
      if (isErrno(error, "ENOENT")) return [];
      throw error;
    });
    const currentRoot = resolve(podRoot);
    const states: IscsiVolumeState[] = [];
    for (const entry of entries) {
      const root = join(this.podDataDirectory, entry);
      if (resolve(root) === currentRoot) continue;
      let isDirectory: boolean;
      try {
        isDirectory = (await stat(root)).isDirectory();
      } catch (error) {
        if (isErrno(error, "ENOENT")) continue;
        throw error;
      }
      if (!isDirectory) continue;
      for (const item of await this.podStates(root)) states.push(item.state);
    }
    return states;
  }

  async cleanupPod(podRoot: string, signal?: AbortSignal): Promise<string[]> {
    if (process.platform !== "linux") return [];
    const root = resolve(podRoot);
    if (!within(this.podDataDirectory, root)) throw new Error("iSCSI Pod directory is outside the managed directory");
    const currentStates = await this.podStates(root);
    const lockKeys = [...new Set(currentStates.flatMap(({ state }) => state.sessions.map((session) => `${session.iqn}\0${session.iface}`)))].sort();
    const acquire = async (offset: number): Promise<string[]> => {
      if (offset < lockKeys.length) {
        return this.exclusive(lockKeys[offset]!, () => acquire(offset + 1));
      }
      return this.cleanupPodLocked(root, currentStates, signal);
    };
    return acquire(0);
  }

  private async cleanupPodLocked(
    root: string,
    currentStates: Array<{ path: string; state: IscsiVolumeState }>,
    signal?: AbortSignal,
  ): Promise<string[]> {
    const mountsRoot = join(root, "volumes", iscsiPluginDirectory);
    const mounts = mountEntries(await this.operations.mountInfo())
      .filter((entry) => within(mountsRoot, entry.path))
      .sort((left, right) => right.path.length - left.path.length);
    for (const entry of mounts) {
      try {
        await this.operations.run("umount", [entry.path], signal);
      } catch {
        throw new Error("iSCSI Pod volume could not be unmounted");
      }
    }

    const otherStates = await this.allOtherStates(root);
    const retainedMountKeys = new Set(otherStates.map((state) => state.mountKey));
    const currentMounts = [...new Map(currentStates.map(({ state }) => [state.mountKey, state])).values()];
    const releasedMountPaths: string[] = [];
    for (const state of currentMounts) {
      if (retainedMountKeys.has(state.mountKey)) continue;
      const entry = mountEntries(await this.operations.mountInfo()).find((mount) => mount.path === state.globalMountPath);
      if (entry !== undefined) {
        try {
          await this.operations.run("umount", [state.globalMountPath], signal);
        } catch {
          throw new Error("iSCSI global volume could not be unmounted");
        }
        if (mountEntries(await this.operations.mountInfo()).some((mount) => mount.path === state.globalMountPath)) {
          throw new Error("iSCSI global volume remained mounted after cleanup");
        }
      }
      await this.operations.removePath(state.globalMountPath);
      releasedMountPaths.push(state.globalMountPath);
    }

    const retainedSessions = new Set(otherStates.flatMap((state) => state.sessions.map(sessionKey)));
    const retainedInterfaces = new Set(otherStates.flatMap((state) => state.sessions.map((session) => session.iface)));
    const sessions = [...new Map(currentStates.flatMap(({ state }) => state.sessions).map((session) => [sessionKey(session), session])).values()];
    for (const session of sessions) {
      if (retainedSessions.has(sessionKey(session))) continue;
      await this.logout(session, signal);
    }
    const ownedInterfaces = new Set(currentStates.flatMap(({ state }) => state.sessions)
      .filter((session) => session.ownedInterface).map((session) => session.iface));
    for (const iface of ownedInterfaces) {
      if (retainedInterfaces.has(iface)) continue;
      await this.operations.run("iscsiadm", ["-m", "iface", "-I", iface, "-o", "delete"], signal).catch(() => undefined);
    }
    for (const { path } of currentStates) await this.operations.removePath(path);
    return releasedMountPaths;
  }

  private async logout(session: IscsiSessionRef, signal?: AbortSignal): Promise<void> {
    const nodeArgs = ["-m", "node", "-p", session.portal, "-T", session.iqn, "-I", session.iface];
    try {
      await this.operations.run("iscsiadm", [...nodeArgs, "--logout"], signal);
    } catch (error) {
      if (!isRecord(error) || (error.code !== 2 && error.code !== 21)) throw new Error("iSCSI session could not be logged out", { cause: error });
    }
    try {
      await this.operations.run("iscsiadm", [...nodeArgs, "-o", "delete"], signal);
    } catch (error) {
      if (!isRecord(error) || (error.code !== 2 && error.code !== 21)) throw new Error("iSCSI node record could not be removed", { cause: error });
    }
    const discoveryArgs = ["-m", "discoverydb", "-t", "sendtargets", "-p", session.portal, "-I", session.iface, "-o", "delete"];
    await this.operations.run("iscsiadm", discoveryArgs, signal).catch(() => undefined);
  }
}

