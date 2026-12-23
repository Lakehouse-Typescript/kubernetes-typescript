import { execFile, spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, rename, rm, writeFile } from "node:fs/promises";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { hasStreams } from "./child-streams.js";

const execFileAsync = promisify(execFile);
const loginService = "org.freedesktop.login1";
const loginPath = "/org/freedesktop/login1";
const loginInterface = "org.freedesktop.login1.Manager";
const logindOverrideDirectory = "/etc/systemd/logind.conf.d";
const logindOverridePath = logindOverrideDirectory + "/99-kubernetes-typescript.conf";
const maxDurationSeconds = 9_223_372_036;
const releasedInhibitors = new WeakSet<ChildProcessWithoutNullStreams>();

export interface ShutdownPriority {
  priority: number;
  shutdownGracePeriodSeconds: number;
}

export interface GracefulNodeShutdownOptions {
  enabled?: boolean;
  priorityEnabled?: boolean;
  gracePeriodSeconds?: number;
  criticalPodsGracePeriodSeconds?: number;
  gracePeriodByPriority?: readonly ShutdownPriority[];
}

function validSeconds(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= maxDurationSeconds;
}

export function parseShutdownPriorities(value: string | undefined): ShutdownPriority[] | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    throw new Error("KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_BY_PRIORITY must be a JSON array");
  }
  if (!Array.isArray(parsed)) {
    throw new Error("KUBERNETES_NODE_SHUTDOWN_GRACE_PERIOD_BY_PRIORITY must be a JSON array");
  }
  return parsed.map((entry: unknown) => {
    if (typeof entry !== "object" || entry === null || Array.isArray(entry)) {
      throw new Error("shutdown priority entries must contain priority and shutdownGracePeriodSeconds");
    }
    const item = entry as Record<string, unknown>;
    if (typeof item.priority !== "number" || !Number.isInteger(item.priority) ||
      item.priority < -2_147_483_648 || item.priority > 2_147_483_647 ||
      !validSeconds(item.shutdownGracePeriodSeconds)) {
      throw new Error("shutdown priority must be an int32 and its grace period must be a non-negative duration in seconds");
    }
    return { priority: item.priority, shutdownGracePeriodSeconds: item.shutdownGracePeriodSeconds };
  });
}

export function shutdownGracePeriods(options: GracefulNodeShutdownOptions = {}): ShutdownPriority[] {
  const total = options.gracePeriodSeconds ?? 0;
  const critical = options.criticalPodsGracePeriodSeconds ?? 0;
  const priorities = options.gracePeriodByPriority ?? [];
  if (!validSeconds(total) || !validSeconds(critical) || critical > total) {
    throw new Error("shutdown grace periods must be non-negative seconds and the critical period must not exceed the total");
  }
  if (priorities.length > 0 && (total > 0 || critical > 0)) {
    throw new Error("shutdown grace period by priority and the legacy shutdown grace periods are mutually exclusive");
  }
  if (options.priorityEnabled === false && priorities.length > 0) {
    throw new Error("shutdown grace period by priority requires GracefulNodeShutdownBasedOnPodPriority");
  }
  if (options.enabled === false && (total > 0 || priorities.length > 0)) {
    throw new Error("shutdown grace periods require GracefulNodeShutdown");
  }
  const groups = priorities.length > 0 ? priorities.map((entry) => {
    if (!Number.isInteger(entry.priority) || entry.priority < -2_147_483_648 || entry.priority > 2_147_483_647 ||
      !validSeconds(entry.shutdownGracePeriodSeconds)) throw new Error("invalid shutdown priority or grace period");
    return { ...entry };
  }) : total === 0 ? [] : [
    { priority: 0, shutdownGracePeriodSeconds: total - critical },
    { priority: 2_000_000_000, shutdownGracePeriodSeconds: critical },
  ];
  groups.sort((left, right) => left.priority - right.priority);
  if (groups.some((group, index) => index > 0 && groups[index - 1]?.priority === group.priority)) {
    throw new Error("shutdown priorities must be unique");
  }
  if (groups.reduce((sum, group) => sum + group.shutdownGracePeriodSeconds, 0) > maxDurationSeconds) {
    throw new Error("the total shutdown grace period is too large");
  }
  return groups;
}

export function groupShutdownPods<T>(
  periods: readonly ShutdownPriority[],
  pods: readonly T[],
  priorityOf: (pod: T) => number,
): Array<ShutdownPriority & { pods: T[] }> {
  const groups = periods.map((period) => ({ ...period, pods: [] as T[] }));
  if (groups.length === 0) return groups;
  for (const pod of pods) {
    const priority = priorityOf(pod);
    let index = groups.length - 1;
    while (index > 0 && (groups[index]?.priority ?? 0) > priority) index--;
    groups[index]?.pods.push(pod);
  }
  return groups;
}

async function busctl(args: string[], signal: AbortSignal): Promise<string> {
  const result = await execFileAsync("busctl", ["--system", "--no-pager", ...args], {
    encoding: "utf8",
    timeout: 5_000,
    signal,
  });
  return result.stdout.trim();
}

async function loginProperty(name: string, signal: AbortSignal): Promise<string> {
  return busctl(["get-property", loginService, loginPath, loginInterface, name], signal);
}

async function inhibitDelayMicroseconds(signal: AbortSignal): Promise<bigint> {
  const value = await loginProperty("InhibitDelayMaxUSec", signal);
  const match = /^t (\d+)$/.exec(value);
  if (match?.[1] === undefined) throw new Error("logind returned an invalid inhibitor delay");
  return BigInt(match[1]);
}

async function preparingForShutdown(signal: AbortSignal): Promise<boolean> {
  const value = await loginProperty("PreparingForShutdown", signal);
  if (value === "b true") return true;
  if (value === "b false") return false;
  throw new Error("logind returned an invalid shutdown state");
}

async function configureInhibitDelay(seconds: number, signal: AbortSignal): Promise<void> {
  const requested = BigInt(seconds) * 1_000_000n;
  if (await inhibitDelayMicroseconds(signal) >= requested) return;

  await mkdir(logindOverrideDirectory, { recursive: true, mode: 0o755 });
  const temporary = logindOverridePath + "." + randomUUID() + ".tmp";
  try {
    await writeFile(temporary, "[Login]\nInhibitDelayMaxSec=" + seconds + "\n", { mode: 0o644, flag: "wx" });
    await rename(temporary, logindOverridePath);
  } finally {
    await rm(temporary, { force: true });
  }
  await busctl([
    "call", "org.freedesktop.systemd1", "/org/freedesktop/systemd1",
    "org.freedesktop.systemd1.Manager", "KillUnit", "ssi", "systemd-logind.service", "all", "1",
  ], signal);

  for (let attempt = 0; attempt < 5; attempt++) {
    if (await inhibitDelayMicroseconds(signal) >= requested) return;
    if (attempt < 4) await delay(100 * 2 ** attempt, undefined, { signal });
  }
  throw new Error("logind did not apply the requested shutdown inhibitor delay");
}

function waitForReady(ready: Promise<void>, signal: AbortSignal, name: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const finish = (error?: unknown): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", aborted);
      if (error === undefined) resolve();
      else reject(error);
    };
    const aborted = (): void => finish(signal.reason ?? new Error("shutdown monitor stopped"));
    const timer = setTimeout(() => finish(new Error(name + " did not become ready")), 10_000);
    signal.addEventListener("abort", aborted, { once: true });
    if (signal.aborted) aborted();
    ready.then(() => finish(), (error: unknown) => finish(error));
  });
}

function releaseInhibitor(child: ChildProcessWithoutNullStreams | undefined): void {
  if (child === undefined) return;
  releasedInhibitors.add(child);
  if (child.exitCode !== null || child.signalCode !== null) return;
  child.stdin.end();
  const timer = setTimeout(() => child.kill(), 1_000);
  timer.unref();
  child.once("close", () => clearTimeout(timer));
}

async function acquireInhibitor(
  signal: AbortSignal,
  onUnexpectedExit: () => void,
): Promise<ChildProcessWithoutNullStreams> {
  const child = spawn("systemd-inhibit", [
    "--no-ask-password", "--what=shutdown", "--mode=delay", "--who=kubelet",
    "--why=Kubelet needs time to handle node shutdown", process.execPath, "-e",
    'process.stdout.write("ready\\n"); process.stdin.resume()',
  ], { stdio: ["pipe", "pipe", "pipe"] });
  let diagnostic = "";
  const ready = new Promise<void>((resolve, reject) => {
    child.on("error", reject);
    if (!hasStreams(child)) return;
    child.stdout.on("data", (chunk: Buffer) => {
      if (chunk.toString().includes("ready")) resolve();
    });
    child.stderr.on("data", (chunk: Buffer) => { diagnostic = (diagnostic + chunk.toString()).slice(-4096); });
    child.once("close", () => reject(new Error(diagnostic.trim() || "systemd-inhibit exited before acquiring the lock")));
  });
  if (hasStreams(child)) child.stdin.on("error", () => {});
  child.once("close", () => { if (!releasedInhibitors.has(child) && !signal.aborted) onUnexpectedExit(); });
  try {
    await waitForReady(ready, signal, "systemd-inhibit");
    return child;
  } catch (error) {
    releasedInhibitors.add(child);
    child.kill();
    throw error;
  }
}

export class GracefulNodeShutdown {
  readonly periods: readonly ShutdownPriority[];
  private shuttingDown = false;

  constructor(
    options: GracefulNodeShutdownOptions,
    private readonly onChange: (shuttingDown: boolean, signal: AbortSignal) => void,
    private readonly terminatePods: (signal: AbortSignal) => Promise<void>,
  ) {
    this.periods = shutdownGracePeriods(options);
  }

  async run(signal: AbortSignal): Promise<void> {
    if (this.periods.length === 0) return;
    const seconds = this.periods.reduce((sum, period) => sum + period.shutdownGracePeriodSeconds, 0);
    let lastError = "";
    while (!signal.aborted) {
      try {
        await configureInhibitDelay(seconds, signal);
        await this.watch(signal, () => {
          if (lastError !== "") console.log("Node shutdown monitoring resumed");
          lastError = "";
        });
      } catch (error) {
        if (signal.aborted) return;
        const message = error instanceof Error ? error.message : String(error);
        if (message !== lastError) console.error("Node shutdown monitoring will retry: " + message);
        lastError = message;
      }
      try {
        await delay(1_000, undefined, { signal });
      } catch {
        return;
      }
    }
  }

  private async watch(signal: AbortSignal, onReady: () => void): Promise<void> {
    const match = "type='signal',sender='" + loginService + "',path='" + loginPath +
      "',interface='" + loginInterface + "',member='PrepareForShutdown'";
    const monitor = spawn("busctl", ["--system", "--no-pager", "--match=" + match, "monitor"], {
      stdio: ["pipe", "pipe", "pipe"],
      env: { ...process.env, LC_ALL: "C", SYSTEMD_COLORS: "0", SYSTEMD_LOG_LEVEL: "info", SYSTEMD_LOG_TARGET: "console" },
    });
    let inhibitor: ChildProcessWithoutNullStreams | undefined;
    let diagnostic = "";
    let failure: unknown;
    monitor.on("error", (error) => { failure = error; });
    if (!hasStreams(monitor)) throw new Error("busctl could not be started");
    let initialized = false;
    const events: boolean[] = [];
    let queue = Promise.resolve();
    let targetMessage = false;
    const stop = (): void => { monitor.kill(); };
    const inhibitorLost = (): void => {
      failure = new Error("the shutdown inhibitor exited unexpectedly");
      stop();
    };
    signal.addEventListener("abort", stop, { once: true });
    if (signal.aborted) stop();
    const ready = new Promise<void>((resolve, reject) => {
      monitor.on("error", reject);
      monitor.stderr.on("data", (chunk: Buffer) => {
        diagnostic = (diagnostic + chunk.toString()).slice(-4096);
        if (diagnostic.includes("Monitoring bus message stream.")) resolve();
      });
      monitor.once("close", () => reject(new Error(diagnostic.trim() || "busctl exited before monitoring logind")));
    });
    const ended = new Promise<void>((resolve) => monitor.once("close", () => resolve()));
    const enqueue = (state: boolean): void => {
      queue = queue.then(async () => {
        if (state === this.shuttingDown || signal.aborted) return;
        this.shuttingDown = state;
        this.onChange(state, signal);
        if (state) {
          try {
            await this.terminatePods(signal);
          } finally {
            const held = inhibitor;
            inhibitor = undefined;
            releaseInhibitor(held);
          }
        } else if (inhibitor === undefined) {
          inhibitor = await acquireInhibitor(signal, inhibitorLost);
        }
      }).catch((error: unknown) => {
        failure = error;
        stop();
      });
    };
    const lines = createInterface({ input: monitor.stdout });
    lines.on("line", (line) => {
      if (line.includes("Type=")) targetMessage = false;
      if (line.includes("Member=PrepareForShutdown")) targetMessage = true;
      const value = /^\s*BOOLEAN (true|false);/.exec(line);
      if (!targetMessage || value?.[1] === undefined) return;
      targetMessage = false;
      const state = value[1] === "true";
      if (initialized) enqueue(state);
      else events.push(state);
    });
    try {
      await waitForReady(ready, signal, "busctl");
      const preparing = await preparingForShutdown(signal);
      if (!preparing) inhibitor = await acquireInhibitor(signal, inhibitorLost);
      const current = await preparingForShutdown(signal);
      initialized = true;
      onReady();
      if (events.length === 0) enqueue(current);
      else for (const event of events) enqueue(event);
      await ended;
      await queue;
      if (!signal.aborted) throw failure ?? new Error(diagnostic.trim() || "logind shutdown monitor disconnected");
    } finally {
      signal.removeEventListener("abort", stop);
      lines.close();
      stop();
      const held = inhibitor;
      inhibitor = undefined;
      releaseInhibitor(held);
    }
  }
}
