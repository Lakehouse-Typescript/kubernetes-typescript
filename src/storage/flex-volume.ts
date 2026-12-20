import { execFile } from "node:child_process";
import { access, stat } from "node:fs/promises";
import { constants } from "node:fs";
import { posix, win32 } from "node:path";
import { promisify } from "node:util";
import { spawn as crossSpawn } from "cross-spawn";
import { record } from "../api/json.js";

const execute = promisify(execFile);

export interface FlexCapabilities {
  attach: boolean;
  selinuxRelabel: boolean;
  supportsMetrics: boolean;
  fsGroup: boolean;
  requiresFSResize: boolean;
}

export interface FlexStatus {
  status: "Success";
  device?: string;
  attached?: boolean;
  volumeNewSize?: number;
  capabilities: FlexCapabilities;
}

export interface FlexVolumeSpec {
  driver: string;
  name: string;
  source: Record<string, unknown>;
  readOnly: boolean;
}

export type FlexExecutor = (executable: string, args: string[], signal?: AbortSignal, timeoutMs?: number) => Promise<string>;

const defaultCapabilities: FlexCapabilities = {
  attach: true, selinuxRelabel: true, supportsMetrics: false, fsGroup: true, requiresFSResize: true,
};

export function flexPluginDirectory(): string {
  return process.env.KUBERNETES_FLEX_VOLUME_PLUGIN_DIR ?? (process.platform === "win32"
    ? "C:\\usr\\libexec\\kubernetes\\kubelet-plugins\\volume\\exec"
    : "/usr/libexec/kubernetes/kubelet-plugins/volume/exec");
}

export function flexDriverDirectory(driver: string): string {
  const parts = driver.split("/");
  if (parts.length > 2 || parts.some((part) => !/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/.test(part))) {
    throw new Error("Invalid FlexVolume driver name");
  }
  return parts.join("~");
}

export function flexVolumeOptions(spec: FlexVolumeSpec, extra: Record<string, string> = {}): Record<string, string> {
  flexDriverDirectory(spec.driver);
  const options = record(spec.source.options) ?? {};
  const result: Record<string, string> = {
    "kubernetes.io/fsType": typeof spec.source.fsType === "string" ? spec.source.fsType : "",
    "kubernetes.io/readwrite": spec.readOnly ? "ro" : "rw",
    "kubernetes.io/pvOrVolumeName": spec.name,
    ...extra,
  };
  for (const [key, value] of Object.entries(options)) {
    if (typeof value !== "string") throw new Error("FlexVolume options must be strings");
    result[key] = value;
  }
  return result;
}

export function flexUniqueName(driver: string, name: string): string {
  return `${driver}/${name}`;
}

export function flexExecutablePaths(root: string, driver: string, platform: NodeJS.Platform): string[] {
  const directory = flexDriverDirectory(driver);
  const name = driver.split("/").at(-1)!;
  const paths = platform === "win32" ? win32 : posix;
  const base = paths.join(root, directory, name);
  return platform === "win32" ? [base + ".exe", base + ".ps1", base + ".cmd", base + ".bat", base + ".com", base] : [base];
}

function runBatch(executable: string, args: string[], signal: AbortSignal | undefined, timeout: number): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = crossSpawn(executable, args, { stdio: ["ignore", "pipe", "ignore"], timeout,
      ...(signal === undefined ? {} : { signal }) });
    const chunks: Buffer[] = [];
    let size = 0;
    child.stdout?.on("data", (chunk: Buffer) => {
      size += chunk.length;
      if (size > 1024 * 1024) { child.kill(); return; }
      chunks.push(chunk);
    });
    child.once("error", () => reject(new Error("FlexVolume driver process failed")));
    child.once("close", (code) => {
      const output = Buffer.concat(chunks).toString("utf8");
      if (size > 1024 * 1024) { reject(new Error("FlexVolume driver output exceeded the limit")); return; }
      if (code === 0) { resolve(output); return; }
      try { if (record(JSON.parse(output))?.status === "Not supported") { resolve(output); return; } } catch { /* No status. */ }
      reject(new Error("FlexVolume driver process failed"));
    });
  });
}

async function runFlexExecutable(executable: string, args: string[], signal?: AbortSignal, timeoutMs = 120_000): Promise<string> {
  if (process.platform === "win32" && /\.(?:bat|cmd)$/i.test(executable)) return runBatch(executable, args, signal, timeoutMs);
  const powershell = process.platform === "win32" && executable.toLowerCase().endsWith(".ps1");
  const command = powershell ? "powershell.exe" : executable;
  const commandArgs = powershell ? ["-NoLogo", "-NoProfile", "-NonInteractive", "-File", executable, ...args] : args;
  try {
    return (await execute(command, commandArgs, {
      timeout: timeoutMs, maxBuffer: 1024 * 1024, ...(signal === undefined ? {} : { signal }),
    })).stdout;
  } catch (error) {
    if (typeof error === "object" && error !== null && "stdout" in error && typeof error.stdout === "string") {
      try {
        if (record(JSON.parse(error.stdout))?.status === "Not supported") return error.stdout;
      } catch { /* The driver did not return a status. */ }
    }
    // Process errors can contain the arguments, including volume credentials.
    // eslint-disable-next-line preserve-caught-error -- Do not retain process arguments.
    throw new Error("FlexVolume driver process failed", { cause: error instanceof Error ? { name: error.name } : undefined });
  }
}

export class FlexVolumeDriver {
  private readonly unsupported = new Set<string>();
  private capabilities?: FlexCapabilities;
  private initialization?: Promise<FlexCapabilities>;

  constructor(readonly name: string, private readonly executable: string, private readonly run: FlexExecutor = runFlexExecutable) {
    flexDriverDirectory(name);
  }

  async initialize(signal?: AbortSignal): Promise<FlexCapabilities> {
    if (this.capabilities !== undefined) return this.capabilities;
    if (this.initialization !== undefined) return this.initialization;
    this.initialization = (async () => {
      const result = await this.call("init", [], signal);
      if (result === undefined) throw new Error("FlexVolume driver does not support init");
      this.capabilities = result.capabilities;
      return this.capabilities;
    })().finally(() => { this.initialization = undefined; });
    return this.initialization;
  }

  async call(command: string, args: string[], signal?: AbortSignal, timeoutMs?: number): Promise<FlexStatus | undefined> {
    if (this.unsupported.has(command)) return undefined;
    const output = await this.run(this.executable, [command, ...args], signal, timeoutMs);
    let response: Record<string, unknown> | undefined;
    try { response = record(JSON.parse(output)); } catch { throw new Error(`Invalid FlexVolume ${command} response`); }
    if (response?.status === "Not supported") { this.unsupported.add(command); return undefined; }
    if (response?.status !== "Success") throw new Error(`FlexVolume ${command} failed: ${String(response?.message ?? response?.status ?? "invalid status")}`);
    const supplied = record(response.Capabilities ?? response.capabilities) ?? {};
    const capabilities = { ...defaultCapabilities };
    for (const key of Object.keys(capabilities) as Array<keyof FlexCapabilities>) {
      if (typeof supplied[key] === "boolean") capabilities[key] = supplied[key];
    }
    return {
      status: "Success", capabilities,
      ...(typeof response.device === "string" ? { device: response.device } : {}),
      ...(typeof response.attached === "boolean" ? { attached: response.attached } : {}),
      ...(typeof response.volumeNewSize === "number" ? { volumeNewSize: response.volumeNewSize } : {}),
    };
  }

  async volumeName(spec: FlexVolumeSpec, signal?: AbortSignal): Promise<string> {
    await this.call("getvolumename", [JSON.stringify(flexVolumeOptions(spec))], signal);
    return spec.name;
  }
}

export class FlexVolumeDrivers {
  private readonly drivers = new Map<string, { fingerprint: string; driver: FlexVolumeDriver }>();

  constructor(private readonly root = flexPluginDirectory(), private readonly platform: NodeJS.Platform = process.platform,
    private readonly run?: FlexExecutor) {}

  async get(name: string): Promise<FlexVolumeDriver> {
    for (const path of flexExecutablePaths(this.root, name, this.platform)) {
      try {
        const info = await stat(path);
        if (!info.isFile()) continue;
        if (this.platform !== "win32") await access(path, constants.X_OK);
        const fingerprint = `${path}:${info.dev}:${info.ino}:${info.size}:${info.mtimeMs}`;
        const cached = this.drivers.get(name);
        if (cached?.fingerprint === fingerprint) return cached.driver;
        const driver = new FlexVolumeDriver(name, path, this.run);
        this.drivers.set(name, { fingerprint, driver });
        return driver;
      } catch (error) {
        if (!(typeof error === "object" && error !== null && "code" in error && (error.code === "ENOENT" || error.code === "EACCES"))) throw error;
      }
    }
    this.drivers.delete(name);
    throw new Error(`FlexVolume driver ${name} is not installed`);
  }
}
