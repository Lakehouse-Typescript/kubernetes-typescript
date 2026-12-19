import assert from "node:assert/strict";
import { createServer } from "node:http";
import test from "node:test";
import { Agent, getGlobalDispatcher, setGlobalDispatcher } from "undici";
import { EtcdHttpTransport } from "../src/storage/etcd-http-transport.js";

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
