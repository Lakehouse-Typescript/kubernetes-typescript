import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { Agent, getGlobalDispatcher, setGlobalDispatcher } from "undici";
import { EtcdHttpTransport } from "../src/storage/etcd-http-transport.js";

test("etcd TLS rejects invalid reload intervals", () => {
  for (const reloadIntervalMs of [0, -1, 1.5, 2_147_483_648]) {
    assert.throws(() => new EtcdHttpTransport(["https://127.0.0.1"], {
      caFile: "/unused/ca.pem", reloadIntervalMs,
    }), /positive timer interval/);
  }
});

test("etcd TLS reloads rotated credentials and recovers from invalid reloads", async (context) => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-tls-reload-"));
  const caFile = join(directory, "ca.pem");
  const errors: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args); });
  await writeFile(caFile, rootCertificates[0]!);
  const transport = new EtcdHttpTransport(["https://127.0.0.1"], { caFile, reloadIntervalMs: 10 });
  const currentGeneration = () => (transport as unknown as { generation?: { fingerprint: string; watches: AbortController } }).generation;
  const waitFor = async (check: () => boolean): Promise<void> => {
    const deadline = Date.now() + 2_000;
    while (!check()) {
      if (Date.now() >= deadline) throw new Error("etcd TLS reload timed out");
      await delay(5);
    }
  };
  try {
    const first = currentGeneration();
    assert.ok(first);
    await delay(30);
    assert.equal(first.watches.signal.aborted, false);

    await writeFile(caFile, "invalid certificate");
    await waitFor(() => errors.length === 1);
    await delay(30);
    assert.equal(errors.length, 1, "identical reload errors are logged once");

    await writeFile(caFile, rootCertificates[1]!);
    await waitFor(() => first.watches.signal.aborted);
    const rotated = currentGeneration();
    assert.ok(rotated);
    assert.notEqual(rotated.fingerprint, first.fingerprint);

    await writeFile(caFile, "invalid certificate");
    await waitFor(() => errors.length === 2);
  } finally {
    await transport.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("etcd watches survive idle HTTP timeouts and respond to cancellation", { timeout: 15_000 }, async () => {
  const original = getGlobalDispatcher();
  const shortTimeout = new Agent({ bodyTimeout: 100 });
  const transport = new EtcdHttpTransport(["http://127.0.0.1"]);
  const server = createServer((request, response) => {
    response.writeHead(200, { "content-type": "application/json" });
    response.write("start\n");
    if (request.url !== "/cancel") {
      const timer = setTimeout(() => response.end("finish\n"), 1_500);
      response.once("close", () => clearTimeout(timer));
    }
  });
  setGlobalDispatcher(shortTimeout);
  try {
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    const endpoint = `http://127.0.0.1:${address.port}`;
    const ordinary = await transport.fetch(endpoint, {});
    await assert.rejects(ordinary.text());
    const watch = await transport.fetch(endpoint, {}, true);
    assert.equal(await watch.text(), "start\nfinish\n");
    const controller = new AbortController();
    const canceled = await transport.fetch(endpoint + "/cancel", { signal: controller.signal }, true);
    const reader = canceled.body!.getReader();
    await reader.read();
    controller.abort();
    await assert.rejects(reader.read());
  } finally {
    setGlobalDispatcher(original);
    await transport.close();
    await shortTimeout.destroy();
    await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
  }
});
