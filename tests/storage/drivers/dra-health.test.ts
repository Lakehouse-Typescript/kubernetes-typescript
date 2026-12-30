import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { DRAHealthMonitor, healthVersion } from "../../../src/node/dra-health.js";

async function waitFor(check: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 15_000;
  while (!(await check())) {
    if (Date.now() >= deadline) throw new Error("DRA health update timed out");
    await delay(30);
  }
}

test("DRA health streams update, persist, restore and expire device health", async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-dra-health-"));
  const statePath = join(directory, "health.json");
  const endpoint = "unix://" + join(directory, "health.sock");
  const definition = protoLoader.loadSync(fileURLToPath(new URL("../../../upstream/v1.37/kubelet-dra-health/v1/api.proto", import.meta.url)),
    { keepCase: true, enums: String, longs: String })["v1.DRAResourceHealth"] as grpc.ServiceDefinition;
  const server = new grpc.Server();
  let stream: grpc.ServerWritableStream<object, object> | undefined;
  server.addService(definition, { nodeWatchResources: (call: grpc.ServerWritableStream<object, object>) => { stream = call; } });
  let changes = 0;
  const first = new DRAHealthMonitor(statePath, () => { changes++; });
  const restored = new DRAHealthMonitor(statePath, () => { changes++; });
  try {
    assert.equal(healthVersion(["v1alpha1.DRAResourceHealth", "v1.DRAResourceHealth"]), "v1");
    assert.equal(healthVersion(["v1.DRAPlugin"]), undefined);
    await new Promise<void>((resolve, reject) => server.bindAsync(endpoint, grpc.ServerCredentials.createInsecure(),
      (error) => error ? reject(error) : resolve()));
    await first.start();
    first.watch("gpu.example.com", endpoint, "v1");
    await waitFor(() => stream !== undefined);
    stream!.write({ devices: [{ device: { pool_name: "pool", device_name: "gpu" }, health: "HEALTHY",
      health_check_timeout_seconds: "30", message: "x".repeat(1100) }] });
    await waitFor(() => first.get("gpu.example.com", "pool", "gpu", false).health === "Healthy");
    assert.equal(first.get("gpu.example.com", "pool", "gpu", true).message?.length, 1024);
    assert.deepEqual(first.get("gpu.example.com", "pool", "gpu", false), { health: "Healthy" });
    await waitFor(async () => {
      try { return (await readFile(statePath, "utf8")).includes('"Healthy"'); } catch { return false; }
    });
    first.close();
    await restored.start();
    assert.equal(restored.get("gpu.example.com", "pool", "gpu", false).health, "Healthy");
    stream = undefined;
    const stop = restored.watch("gpu.example.com", endpoint, "v1");
    await waitFor(() => stream !== undefined);
    stream!.write({ devices: [{ device: { pool_name: "pool", device_name: "gpu" }, health: "UNHEALTHY",
      health_check_timeout_seconds: "1", message: "temporarily unavailable" }] });
    await waitFor(() => restored.get("gpu.example.com", "pool", "gpu", false).health === "Unhealthy");
    assert.deepEqual(restored.get("gpu.example.com", "pool", "gpu", true), { health: "Unhealthy", message: "temporarily unavailable" });
    await waitFor(() => restored.get("gpu.example.com", "pool", "gpu", false).health === "Unknown");
    stop();
    assert.ok(changes >= 4);
  } finally {
    first.close();
    restored.close();
    server.forceShutdown();
    await delay(50);
    await rm(directory, { recursive: true, force: true });
  }
});
