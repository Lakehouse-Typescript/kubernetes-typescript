import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import { DRAHealthMonitor } from "../../../src/node/dra-health.js";
import { writeResourceCheckpoint } from "../../../src/node/resource-checkpoint.js";

type SourceProbe = {
  entries: Map<string, unknown>;
  closed: boolean;
  client?: object;
  stream?: unknown;
  retry?: NodeJS.Timeout;
};
type MonitorProbe = {
  sources: Map<string, Map<string, SourceProbe>>;
  writes: Promise<void>;
  open(driver: string, source: SourceProbe): void;
};

test("DRA health skips missing state and contains unreadable or invalid checkpoints", async () => {
  const directory = await mkdtemp(join(tmpdir(), "dra-health-checkpoint-"));
  const errors: unknown[][] = [];
  const originalError = console.error;
  console.error = (...values: unknown[]) => { errors.push(values); };
  try {
    const missing = new DRAHealthMonitor(join(directory, "missing.json"), () => {});
    await missing.start();

    const unreadablePath = join(directory, "unreadable");
    await mkdir(unreadablePath);
    await new DRAHealthMonitor(unreadablePath, () => {}).start();

    const malformedPath = join(directory, "malformed.json");
    await writeFile(malformedPath, "{");
    await new DRAHealthMonitor(malformedPath, () => {}).start();

    const invalidVersion = join(directory, "version.json");
    await writeResourceCheckpoint(invalidVersion, { version: 2, drivers: [] });
    await new DRAHealthMonitor(invalidVersion, () => {}).start();

    const invalidDriver = join(directory, "driver.json");
    await writeResourceCheckpoint(invalidDriver, { version: 1, drivers: [{ name: "", devices: [] }] });
    await new DRAHealthMonitor(invalidDriver, () => {}).start();

    const invalidDevice = join(directory, "device.json");
    await writeResourceCheckpoint(invalidDevice, { version: 1, drivers: [{ name: "gpu.example.com", devices: [
      { poolName: "pool", deviceName: "gpu", health: "Broken", expiresAt: Date.now() + 10_000 },
    ] }] });
    await new DRAHealthMonitor(invalidDevice, () => {}).start();

    const validPath = join(directory, "valid.json");
    await writeResourceCheckpoint(validPath, { version: 1, drivers: [{ name: "gpu.example.com", devices: [
      { poolName: "pool", deviceName: "unknown", health: "Unknown", message: 42,
        expiresAt: Date.now() + 10_000, timeoutMs: 0 },
    ] }] });
    const restored = new DRAHealthMonitor(validPath, () => {});
    await restored.start();
    assert.deepEqual(restored.get("gpu.example.com", "pool", "unknown", true), { health: "Unknown" });
    restored.close();

    assert.ok(errors.some((values) => String(values[0]).includes("could not be read")));
    assert.ok(errors.some((values) => String(values[0]).includes("could not be restored")));
  } finally {
    console.error = originalError;
    await rm(directory, { recursive: true, force: true });
  }
});

test("closed DRA health monitors ignore new watches and unregister callbacks", async () => {
  const directory = await mkdtemp(join(tmpdir(), "dra-health-closed-"));
  try {
    const monitor = new DRAHealthMonitor(join(directory, "health.json"), () => {});
    monitor.close();
    const stop = monitor.watch("gpu.example.com", "/unused.sock", undefined);
    stop();
    assert.deepEqual(monitor.get("gpu.example.com", "pool", "gpu", true), { health: "Unknown" });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA health retries stream startup failures and stops retry timers on close", async () => {
  const directory = await mkdtemp(join(tmpdir(), "dra-health-retry-"));
  const originalError = console.error;
  console.error = () => {};
  try {
    const monitor = new DRAHealthMonitor(join(directory, "health.json"), () => {});
    monitor.watch("gpu.example.com", "/unused.sock", undefined);
    const internal = monitor as unknown as MonitorProbe;
    const source = internal.sources.get("gpu.example.com")?.get("/unused.sock");
    assert.ok(source);
    source.client = {
      NodeWatchResources() { throw new Error("stream unavailable"); },
      close() {},
    };
    internal.open("gpu.example.com", source);
    assert.ok(source.retry);
    monitor.close();
    assert.equal(source.closed, true);
  } finally {
    console.error = originalError;
    await rm(directory, { recursive: true, force: true });
  }
});

test("DRA health clears entries when streams end and avoids retrying unimplemented streams", async () => {
  const directory = await mkdtemp(join(tmpdir(), "dra-health-stream-"));
  let changes = 0;
  try {
    const monitor = new DRAHealthMonitor(join(directory, "health.json"), () => { changes++; });
    monitor.watch("gpu.example.com", "/ending.sock", undefined);
    const internal = monitor as unknown as MonitorProbe;
    const source = internal.sources.get("gpu.example.com")?.get("/ending.sock");
    assert.ok(source);
    const stream = new EventEmitter() as EventEmitter & { cancel(): void };
    stream.cancel = () => {};
    source.client = { NodeWatchResources: () => stream, close() {} };
    internal.open("gpu.example.com", source);
    stream.emit("data", { devices: [{ device: { pool_name: "pool", device_name: "gpu" }, health: "HEALTHY" }] });
    await internal.writes;
    assert.equal(monitor.get("gpu.example.com", "pool", "gpu", false).health, "Healthy");
    stream.emit("end");
    await internal.writes;
    assert.equal(monitor.get("gpu.example.com", "pool", "gpu", false).health, "Unknown");
    assert.ok(source.retry);

    monitor.close();
    assert.ok(changes >= 3);

    const stopped = new DRAHealthMonitor(join(directory, "stopped.json"), () => {});
    stopped.watch("gpu.example.com", "/unimplemented.sock", undefined);
    const stoppedInternal = stopped as unknown as MonitorProbe;
    const stoppedSource = stoppedInternal.sources.get("gpu.example.com")?.get("/unimplemented.sock");
    assert.ok(stoppedSource);
    const unimplemented = new EventEmitter();
    stoppedSource.client = { NodeWatchResources: () => unimplemented, close() {} };
    stoppedInternal.open("gpu.example.com", stoppedSource);
    unimplemented.emit("error", { code: grpc.status.UNIMPLEMENTED });
    assert.equal(stoppedSource.retry, undefined);
    stopped.close();
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
