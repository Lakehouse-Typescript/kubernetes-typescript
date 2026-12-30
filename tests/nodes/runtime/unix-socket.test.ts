import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { prepareUnixSocket } from "../../../src/node/unix-socket.js";

test("Unix socket preparation preserves active sockets and removes stale ones", { skip: process.platform === "win32", timeout: 10_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "socket-test-"));
  const path = join(directory, "plugin.sock"), file = join(directory, "file");
  const server = createServer((socket) => socket.end());
  let child: ReturnType<typeof spawn> | undefined;
  try {
    await prepareUnixSocket(path);
    await writeFile(file, "data");
    await assert.rejects(prepareUnixSocket(file), /not a Unix socket/);
    server.listen(path); await once(server, "listening");
    await assert.rejects(prepareUnixSocket(path), /already in use/);
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    child = spawn(process.execPath, ["-e", "require('node:net').createServer().listen(process.argv[1], () => process.stdout.write('ready'))", path]);
    await once(child.stdout!, "data");
    const closed = once(child, "close");
    child.kill("SIGKILL"); await closed;
    await prepareUnixSocket(path);
    await prepareUnixSocket(path);
  } finally {
    child?.kill("SIGKILL");
    if (server.listening) await new Promise<void>((resolve) => server.close(() => resolve()));
    await rm(directory, { recursive: true, force: true });
  }
});
