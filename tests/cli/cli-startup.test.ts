import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createServer } from "node:net";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const execute = promisify(execFile);
const root = fileURLToPath(new URL("../../", import.meta.url));

test("reports unavailable etcd with startup guidance", async (t) => {
  const endpoint = createServer((socket) => socket.destroy());
  await new Promise<void>((resolve) => endpoint.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise<void>((resolve, reject) => {
    endpoint.close((error) => error ? reject(error) : resolve());
  }));
  const address = endpoint.address();
  assert.ok(address !== null && typeof address !== "string");
  const environment = {
    PATH: process.env.PATH,
    HOME: process.env.HOME,
    KUBERNETES_API_PORT: String(address.port),
    ETCD_ENDPOINTS: `http://127.0.0.1:${address.port}`,
    ETCD_REQUEST_TIMEOUT_MS: "200",
    ETCD_COMPACTION_INTERVAL_MS: "0",
  };
  await assert.rejects(execute(process.execPath, ["--import", "tsx", "src/cli.ts"], {
    cwd: root, env: environment, timeout: 30_000,
  }), (error: unknown) => {
    const failure = error as Error & { code: number; stderr: string };
    assert.equal(failure.code, 1);
    assert.match(failure.stderr, /etcd is unavailable/);
    assert.match(failure.stderr, /ETCD_ENDPOINTS/);
    assert.match(failure.stderr, /KUBERNETES_STORAGE_BACKEND=memory/);
    assert.doesNotMatch(failure.stderr, /UnhandledPromiseRejection|\n\s+at /);
    return true;
  });
});

test("reports configuration failures during startup", async () => {
  await assert.rejects(execute(process.execPath, ["--import", "tsx", "src/cli.ts"], {
    cwd: root,
    env: { PATH: process.env.PATH, HOME: process.env.HOME, KUBERNETES_API_PORT: "invalid",
      KUBERNETES_STORAGE_BACKEND: "memory" },
    timeout: 30_000,
  }), (error: unknown) => {
    const failure = error as Error & { code: number; stderr: string };
    assert.equal(failure.code, 1);
    assert.match(failure.stderr, /Kubernetes API server could not start: KUBERNETES_API_PORT must be an integer/);
    return true;
  });
});
