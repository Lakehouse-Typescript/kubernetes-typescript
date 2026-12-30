import assert from "node:assert/strict";
import { createServer } from "node:net";
import test from "node:test";
import { NodeStatsServer } from "../../src/node/node-stats-server.js";

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test("node metrics recover from collection errors and refresh availability with the summary", async (context) => {
  let now = Date.now(), collections = 0, failing = true, available = true;
  context.mock.method(Date, "now", () => now);
  context.mock.method(console, "error", () => {});
  const port = await freePort();
  const server = new NodeStatsServer({ host: "127.0.0.1", port }, async () => {
    collections++;
    await new Promise((resolve) => setTimeout(resolve, 20));
    if (failing) throw new Error("collection unavailable");
    return { node: { nodeName: "worker", cpu: { usageCoreNanoSeconds: 2_000_000_000n },
      memory: { workingSetBytes: 1024n } }, pods: [] };
  }, () => [], undefined, undefined, undefined, () => available);
  await server.listen();
  const base = `http://127.0.0.1:${port}`;
  try {
    const [summary, metrics] = await Promise.all([fetch(base + "/stats/summary"), fetch(base + "/metrics/resource")]);
    assert.equal(summary.status, 500);
    assert.match(await metrics.text(), /resource_scrape_error 1/);
    assert.equal(collections, 1);
    failing = false;
    assert.match(await (await fetch(base + "/metrics/resource")).text(), /node_cpu_usage_seconds_total 2/);
    assert.equal(collections, 2);
    available = false;
    assert.match(await (await fetch(base + "/metrics/resource")).text(), /resource_scrape_error 0/);
    now += 5001;
    assert.match(await (await fetch(base + "/metrics/resource")).text(), /resource_scrape_error 1/);
    assert.equal(collections, 3);
    const limited = await (await fetch(base + "/stats/summary?only_cpu_and_memory=true")).json();
    assert.deepEqual(limited, { node: { nodeName: "worker", cpu: { usageCoreNanoSeconds: 2_000_000_000 },
      memory: { workingSetBytes: 1024 } }, pods: [] });
    assert.equal(collections, 3);
  } finally { server.close(); }
});
