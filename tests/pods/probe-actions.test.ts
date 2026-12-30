import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:net";
import test from "node:test";
import { ProbeRunner } from "../../src/node/probe-runner.js";
import type { CriV1Client } from "../../src/runtime/cri-client.js";

test("exec probes and lifecycle hooks report exit codes and runtime failures", async () => {
  const calls: Array<{ cmd: string[]; timeout: number }> = [];
  let exit = 0, fail = false;
  const runner = new ProbeRunner({ async execSync(request: { cmd: string[]; timeout: number }) {
    calls.push(request);
    if (fail) throw new Error("runtime unavailable");
    return { exit_code: exit };
  } } as unknown as CriV1Client);
  const common = { container: {}, containerId: "container", podIp: "127.0.0.1", action: { exec: { command: ["check"] } } };
  assert.equal(await runner.run({ ...common, timeoutSeconds: 2 }), true);
  exit = 1;
  assert.equal(await runner.runLifecycle({ ...common, timeoutMs: 100 }), false);
  fail = true;
  assert.equal(await runner.run({ ...common, timeoutSeconds: 2 }), undefined);
  assert.equal(await runner.runLifecycle({ ...common, action: { exec: { command: [] } } }), false);
  assert.equal(await runner.run({ ...common, timeoutSeconds: 2, signal: AbortSignal.abort() }), false);
  assert.deepEqual(calls.map((call) => [call.cmd, call.timeout]), [[["check"], 2], [["check"], 0], [["check"], 2]]);
});

test("exec probe commands see the literal environment of the container", async () => {
  const commands: string[][] = [];
  const runner = new ProbeRunner({ async execSync(request: { cmd: string[] }) {
    commands.push(request.cmd);
    return { exit_code: 0 };
  } } as unknown as CriV1Client);
  const common = { containerId: "container", podIp: "127.0.0.1", container: { env: [{ name: "PORT", value: "8080" },
    { name: "SECRET", valueFrom: { secretKeyRef: { name: "secret", key: "key" } } }] },
    action: { exec: { command: ["check", "--port=$(PORT)", "$$(PORT)", "$(MISSING)", "[$(SECRET)]"] } } };
  await runner.run({ ...common, timeoutSeconds: 1 });
  await runner.runLifecycle({ ...common, timeoutMs: 100 });
  assert.deepEqual(commands, [["check", "--port=8080", "$(PORT)", "$(MISSING)", "[]"], common.action.exec.command]);
});

test("lifecycle sleeps can finish, reject invalid durations, or be cancelled", async () => {
  const runner = new ProbeRunner({} as CriV1Client);
  const common = { container: {}, containerId: "container", podIp: "127.0.0.1" };
  assert.equal(await runner.runLifecycle({ ...common, action: { sleep: { seconds: 0 } } }), true);
  assert.equal(await runner.runLifecycle({ ...common, action: { sleep: { seconds: 1 } } }), true);
  assert.equal(await runner.runLifecycle({ ...common, action: { sleep: { seconds: -1 } } }), false);
  assert.equal(await runner.runLifecycle({ ...common, action: {} }), false);
  const stop = new AbortController();
  const sleeping = runner.runLifecycle({ ...common, action: { sleep: { seconds: 60 } }, signal: stop.signal });
  stop.abort();
  assert.equal(await sleeping, false);
});

test("TCP probes resolve named container ports", async () => {
  const server = createServer((socket) => socket.end());
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const runner = new ProbeRunner({} as CriV1Client);
  const common = { container: { ports: [{ name: "health", containerPort: address.port }] }, containerId: "container",
    podIp: "127.0.0.1", timeoutSeconds: 1 };
  try {
    assert.equal(await runner.run({ ...common, action: { tcpSocket: { port: "health" } } }), true);
    assert.equal(await runner.run({ ...common, action: { tcpSocket: { port: "missing" } } }), false);
    assert.equal(await runner.run({ ...common, podIp: "", action: { tcpSocket: { port: address.port } } }), false);
  } finally { await new Promise<void>((resolve) => server.close(() => resolve())); }
});
