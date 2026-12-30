import assert from "node:assert/strict";
import { createRequire, syncBuiltinESMExports } from "node:module";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import type { NodeMemoryStats } from "../../src/node/node-memory-stats.js";

const require = createRequire(import.meta.url);
const fsPromises = require("node:fs/promises") as typeof import("node:fs/promises");
const operatingSystem = require("node:os") as typeof import("node:os");
const childProcess = require("node:child_process") as typeof import("node:child_process");
const scenario: {
  swaps?: string;
  swapsFailure?: boolean;
  uidMap?: string;
  uidMapFailure?: boolean;
  cgroup?: string;
  cgroupFailure?: boolean;
  unified?: boolean;
  statfsFailure?: boolean;
  accessPaths?: Set<string>;
  kernel?: string;
  failCommand?: string;
  platformAfterSwaps?: string;
  commands: string[];
  removedPaths: string[];
} = { commands: [], removedPaths: [] };

const originalReadFile = fsPromises.readFile;
const originalStatfs = fsPromises.statfs;
const originalAccess = fsPromises.access;
const originalMkdir = fsPromises.mkdir;
const originalMkdtemp = fsPromises.mkdtemp;
const originalRmdir = fsPromises.rmdir;
const originalRelease = operatingSystem.release;
const originalExecFile = childProcess.execFile;
const originalPlatform = Object.getOwnPropertyDescriptor(process, "platform");

fsPromises.readFile = (async (path: import("node:fs").PathLike | import("node:url").URL) => {
  const value = String(path);
  if (value === "/proc/swaps") {
    if (scenario.platformAfterSwaps !== undefined && originalPlatform !== undefined) {
      Object.defineProperty(process, "platform", { ...originalPlatform, value: scenario.platformAfterSwaps });
    }
    if (scenario.swapsFailure) throw new Error("swap procfs unavailable");
    return scenario.swaps ?? "Filename Type Size Used Priority\n";
  }
  if (value === "/proc/self/uid_map") {
    if (scenario.uidMapFailure || scenario.uidMap === undefined) throw new Error("uid mapping unavailable");
    return scenario.uidMap;
  }
  if (value === "/proc/self/cgroup") {
    if (scenario.cgroupFailure) throw new Error("cgroup membership unavailable");
    return scenario.cgroup ?? "0::/user.slice\n";
  }
  return Reflect.apply(originalReadFile, fsPromises, [path, "utf8"]);
}) as typeof fsPromises.readFile;
fsPromises.statfs = (async () => {
  if (scenario.statfsFailure) throw new Error("cgroup filesystem unavailable");
  return { type: scenario.unified ? 0x63677270 : 0x1234 } as Awaited<ReturnType<typeof fsPromises.statfs>>;
}) as typeof fsPromises.statfs;
fsPromises.access = (async (path: import("node:fs").PathLike) => {
  if (!scenario.accessPaths?.has(String(path))) throw new Error("path unavailable");
}) as typeof fsPromises.access;
fsPromises.mkdir = (async () => undefined) as typeof fsPromises.mkdir;
fsPromises.mkdtemp = (async (prefix: string) => `${prefix}test`) as typeof fsPromises.mkdtemp;
fsPromises.rmdir = (async (path: string) => { scenario.removedPaths.push(path); }) as typeof fsPromises.rmdir;
operatingSystem.release = () => scenario.kernel ?? "6.8.0-test";
childProcess.execFile = ((file: string, _args: readonly string[], _options: unknown, callback: unknown) => {
  scenario.commands.push(file);
  const done = callback as (error: Error | null, stdout: string, stderr: string) => void;
  done(scenario.failCommand === file ? new Error(`${file} failed`) : null, "", "");
  return {} as ReturnType<typeof childProcess.execFile>;
}) as typeof childProcess.execFile;
syncBuiltinESMExports();

const { NodeSwap } = await import("../../src/node/node-swap.js");
const memory: NodeMemoryStats = {
  capacityBytes: 1_000n, usageBytes: 0n, workingSetBytes: 0n, availableBytes: 1_000n,
};
const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: {} };

function resetScenario(): void {
  Object.assign(scenario, {
    swaps: "Filename Type Size Used Priority\n", swapsFailure: false,
    uidMap: "0 0 4294967295\n", uidMapFailure: false,
    cgroup: "0::/user.slice\n", cgroupFailure: false, unified: true, statfsFailure: false,
    accessPaths: new Set<string>(), kernel: "6.8.0-test", failCommand: undefined,
    platformAfterSwaps: undefined,
    commands: [], removedPaths: [],
  });
  if (originalPlatform !== undefined) Object.defineProperty(process, "platform", originalPlatform);
}

test("NodeSwap creation reports platform, swap-file and cgroup discovery failures", async () => {
  resetScenario();
  try {
    Object.defineProperty(process, "platform", { ...originalPlatform, value: "win32" });
    const otherPlatform = await NodeSwap.create({}, memory, "/tmp");
    assert.equal(otherPlatform.tmpfsNoSwap, false);
    assert.equal(otherPlatform.warnAboutVolumes, false);

    Object.defineProperty(process, "platform", { ...originalPlatform, value: "linux" });
    scenario.swapsFailure = true;
    await assert.rejects(NodeSwap.create({}, memory, "/tmp"), /Failed to determine whether node swap is active/);
    scenario.swapsFailure = false;
    scenario.statfsFailure = true;
    const missingCgroups = await NodeSwap.create({}, memory, "/tmp");
    const untouched = {};
    assert.equal(missingCgroups.containerResources(pod, {}, "Burstable", untouched), untouched);

    scenario.statfsFailure = false;
    scenario.unified = false;
    scenario.accessPaths = new Set(["/sys/fs/cgroup/memory/memory.memsw.limit_in_bytes"]);
    scenario.swaps = "Filename Type Size Used Priority\n/swapfile file 128 1 -2\n";
    await assert.rejects(NodeSwap.create({ failSwapOn: false, memorySwap: { swapBehavior: "LimitedSwap" } }, memory, "/tmp"),
      /requires cgroup v2/);
    scenario.uidMapFailure = true;
    const v1 = await NodeSwap.create({ failSwapOn: false }, memory, "/tmp");
    assert.equal(v1.warnAboutVolumes, true);
    assert.equal(v1.containerResources(pod, {}, "Burstable", {}).memory_swap_limit_in_bytes, "0");
    await assert.rejects(NodeSwap.create({}, memory, "/tmp"), /swap is active/);
  } finally {
    resetScenario();
  }
});

test("NodeSwap validates cgroup v2 paths and computes configured memory swap limits", async () => {
  resetScenario();
  try {
    scenario.cgroup = "1:cpu:/user.slice\n";
    const missingMembership = await NodeSwap.create({}, { ...memory, swap: { availableBytes: 100n, usageBytes: 100n } }, "/tmp");
    const untouched = {};
    assert.equal(missingMembership.containerResources(pod, {}, "Burstable", untouched), untouched);
    scenario.cgroup = "0::/user.slice/../escape\n";
    const traversal = await NodeSwap.create({}, memory, "/tmp");
    assert.equal(traversal.containerResources(pod, {}, "Burstable", untouched), untouched);

    scenario.cgroup = "0::/user.slice\n";
    scenario.accessPaths = new Set(["/sys/fs/cgroup/user.slice/memory.swap.max"]);
    const limited = await NodeSwap.create({ memorySwap: { swapBehavior: "LimitedSwap" } },
      { ...memory, swap: { availableBytes: 100n, usageBytes: 100n } }, "/tmp");
    assert.equal(limited.containerResources(pod, { resources: { requests: { memory: "100" }, limits: { memory: "200" } } },
      "Burstable", {}).unified?.["memory.swap.max"], "20");
  } finally {
    resetScenario();
  }
});

test("NodeSwap handles uid mappings, kernel thresholds and safe tmpfs probe cleanup", async (context) => {
  resetScenario();
  try {
    scenario.uidMapFailure = true;
    assert.equal((await NodeSwap.create({}, memory, "/tmp")).tmpfsNoSwap, false);
    scenario.uidMapFailure = false;
    scenario.uidMap = "1000 1000 65536\n";
    assert.equal((await NodeSwap.create({}, memory, "/tmp")).tmpfsNoSwap, false);
    scenario.uidMap = "0 0 4294967295\n";
    scenario.kernel = "unknown";
    assert.equal((await NodeSwap.create({}, memory, "/tmp")).tmpfsNoSwap, false);
    scenario.kernel = "7.0.0";
    assert.equal((await NodeSwap.create({}, memory, "/tmp")).tmpfsNoSwap, true);
    scenario.kernel = "6.4.0";
    assert.equal((await NodeSwap.create({}, memory, "/tmp")).tmpfsNoSwap, true);
    scenario.kernel = "6.3.0";
    scenario.failCommand = "mount";
    assert.equal((await NodeSwap.create({}, memory, "/tmp")).tmpfsNoSwap, false);
    assert.deepEqual(scenario.commands, ["mount"]);
    assert.equal(scenario.removedPaths.length, 1);

    scenario.commands = [];
    scenario.removedPaths = [];
    scenario.failCommand = undefined;
    assert.equal((await NodeSwap.create({}, memory, "/tmp")).tmpfsNoSwap, true);
    assert.deepEqual(scenario.commands, ["mount", "umount"]);
    assert.equal(scenario.removedPaths.length, 1);

    scenario.commands = [];
    scenario.removedPaths = [];
    scenario.failCommand = "umount";
    const logged: unknown[][] = [];
    context.mock.method(console, "error", (...args: unknown[]) => { logged.push(args); });
    assert.equal((await NodeSwap.create({}, memory, "/tmp")).tmpfsNoSwap, true);
    assert.deepEqual(scenario.commands, ["mount", "umount"]);
    assert.deepEqual(scenario.removedPaths, []);
    assert.equal(logged.length, 1);
  } finally {
    resetScenario();
  }
});

test("NodeSwap tmpfs support is disabled when the host platform is unavailable", async () => {
  resetScenario();
  try {
    scenario.swaps = "Filename Type Size Used Priority\n/swapfile file 128 1 -2\n";
    scenario.platformAfterSwaps = "win32";
    const configuration = await NodeSwap.create({ failSwapOn: false }, memory, "/tmp");
    assert.equal(configuration.tmpfsNoSwap, false);
    assert.equal(configuration.warnAboutVolumes, true);
  } finally {
    resetScenario();
  }
});

test.after(() => {
  fsPromises.readFile = originalReadFile;
  fsPromises.statfs = originalStatfs;
  fsPromises.access = originalAccess;
  fsPromises.mkdir = originalMkdir;
  fsPromises.mkdtemp = originalMkdtemp;
  fsPromises.rmdir = originalRmdir;
  operatingSystem.release = originalRelease;
  childProcess.execFile = originalExecFile;
  if (originalPlatform !== undefined) Object.defineProperty(process, "platform", originalPlatform);
  syncBuiltinESMExports();
});
