import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createServer } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";

const entrypoint = fileURLToPath(new URL("../src/main.ts", import.meta.url));

async function availablePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function start(environment: NodeJS.ProcessEnv) {
  const child = spawn(process.execPath, ["--import", "tsx", entrypoint], { env: {
    PATH: process.env.PATH, HOME: process.env.HOME, NODE_V8_COVERAGE: process.env.NODE_V8_COVERAGE,
    ...environment,
  }, stdio: ["ignore", "pipe", "pipe"] });
  let output = "";
  child.stdout.on("data", (chunk: Buffer) => { output += chunk.toString(); });
  child.stderr.on("data", (chunk: Buffer) => { output += chunk.toString(); });
  const exit = new Promise<number | null>((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", resolve);
  });
  return { child, exit, output: () => output };
}

test("cluster entrypoint starts and shuts down with an in-memory store", { timeout: 90_000 }, async () => {
  const port = await availablePort();
  const process = start({ KUBERNETES_STORAGE_BACKEND: "memory", KUBERNETES_API_BIND: "127.0.0.1",
    KUBERNETES_API_PORT: String(port), KUBERNETES_API_TOKEN: "local-test-token",
    KUBERNETES_SCHEDULER_SECURE_PORT: "0", KUBERNETES_CONTROLLER_MANAGER_SECURE_PORT: "0",
    KUBERNETES_LEADER_ELECTION: "false", KUBERNETES_SHUTDOWN_GRACE_PERIOD_MS: "0",
    KUBERNETES_SHUTDOWN_WATCH_TERMINATION_GRACE_PERIOD_MS: "0" });
  try {
    const deadline = Date.now() + 60_000;
    while (!process.output().includes("API server listening")) {
      assert.equal(process.child.exitCode, null, process.output());
      if (Date.now() > deadline) assert.fail("cluster did not start: " + process.output());
      await delay(50);
    }
    const response = await fetch(`http://127.0.0.1:${port}/version`, { headers: { authorization: "Bearer local-test-token" } });
    assert.equal(response.status, 200, await response.clone().text());
    assert.equal(typeof (await response.json() as { gitVersion: string }).gitVersion, "string");
  } finally {
    process.child.kill("SIGTERM");
    const force = setTimeout(() => process.child.kill("SIGKILL"), 8000);
    try { assert.equal(await process.exit, 0, process.output()); } finally { clearTimeout(force); }
  }
});

test("cluster entrypoint reports invalid configuration", { timeout: 90_000 }, async () => {
  for (const [environment, message] of [
    [{ KUBERNETES_API_PORT: "invalid" }, /KUBERNETES_API_PORT must be/],
    [{ KUBERNETES_CONCURRENT_SERVICE_ENDPOINT_SYNCS: "51" }, /must be between 1 and 50/],
    [{ KUBERNETES_RUNTIME_CONFIG_EMULATION_FORWARD_COMPATIBLE: "sometimes" }, /must be true or false/],
  ] as Array<[NodeJS.ProcessEnv, RegExp]>) {
    const process = start({ KUBERNETES_STORAGE_BACKEND: "memory", ...environment });
    assert.equal(await process.exit, 1, process.output());
    assert.match(process.output(), message);
  }
});
