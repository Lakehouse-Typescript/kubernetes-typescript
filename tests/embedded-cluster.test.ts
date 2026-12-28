import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { createCluster, MemoryObjectStore } from "../src/index.js";

test("embedded clusters reconcile deployments independently and close", async () => {
  const first = await createCluster({ apiServer: { bearerToken: "first" } });
  let second: Awaited<ReturnType<typeof createCluster>> | undefined;
  try {
    second = await createCluster({ apiServer: { bearerToken: "second" } });
    const request = async (cluster: typeof first, token: string, path: string, body?: unknown) => {
      const port = cluster.server.address?.port;
      assert.ok(port);
      return fetch(`http://127.0.0.1:${port}${path}`, {
        method: body === undefined ? "GET" : "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
    };
    const created = await request(first, "first", "/apis/apps/v1/namespaces/default/deployments", {
      apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "example" },
      spec: {
        replicas: 1, selector: { matchLabels: { app: "example" } },
        template: { metadata: { labels: { app: "example" } }, spec: { containers: [{ name: "app", image: "example" }] } },
      },
    });
    assert.equal(created.status, 201, await created.text());
    let count = 0;
    for (let attempt = 0; attempt < 100 && count === 0; attempt++) {
      const response = await request(first, "first", "/api/v1/namespaces/default/pods");
      assert.equal(response.status, 200);
      count = ((await response.json()) as { items: unknown[] }).items.length;
      if (count === 0) await delay(100);
    }
    assert.equal(count, 1);
    const other = await request(second, "second", "/api/v1/namespaces/default/pods");
    assert.deepEqual(((await other.json()) as { items: unknown[] }).items, []);
    const run = promisify(execFile);
    const cli = async (...args: string[]) => run(process.execPath, [
      "--import", "tsx", "src/kubectl-main.ts", "--server",
      `http://127.0.0.1:${first.server.address!.port}`, "--token", "first", "-o", "json", ...args,
    ], { timeout: 15_000 });
    const listed = await cli("get", "pods");
    assert.equal((JSON.parse(listed.stdout) as { items: unknown[] }).items.length, 1);
    const deployment = await cli("get", "deployment/example");
    assert.equal((JSON.parse(deployment.stdout) as { kind: string }).kind, "Deployment");
    const directory = await mkdtemp(join(tmpdir(), "kubectl-typescript-"));
    try {
      const file = join(directory, "configmap.yaml");
      await writeFile(file, "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: example\ndata:\n  key: value\n");
      await cli("create", "-f", file);
      await writeFile(file, "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: applied\ndata:\n  key: value\n");
      await cli("apply", "-f", file);
      await writeFile(file, "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: applied\ndata:\n  key: updated\n");
      await cli("apply", "-f", file);
      const updated = await cli("get", "configmap/applied");
      assert.equal((JSON.parse(updated.stdout) as { data: { key: string } }).data.key, "updated");
      await cli("delete", "-f", file);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  } finally {
    await Promise.all([first.close(), second?.close()]);
  }
});

test("invalid component settings release the cluster store before bootstrap", async () => {
  for (const [environment, message] of [
    [{ KUBERNETES_CSI_CONTROLLER_ENDPOINTS: "{" }, /KUBERNETES_CSI_CONTROLLER_ENDPOINTS/],
    [{ KUBERNETES_NODE_CIDR_ALLOCATION: "true" }, /requires a cluster CIDR/],
    [{ KUBERNETES_LEADER_ELECTION: "true", KUBERNETES_LEADER_ELECTION_LEASE_DURATION_SECONDS: "1" }, /lease duration/],
  ] as const) {
    const store = new MemoryObjectStore();
    let closes = 0;
    const close = store.close.bind(store);
    store.close = async () => { closes++; await close(); };
    await assert.rejects(createCluster({ apiServer: { store }, environment }), message);
    assert.equal(closes, 1);
    assert.equal(await store.currentRevision(), "0");
    assert.equal(store.watchMetrics().activeWatchers, 0);
  }
});

test("a failed startup preserves the original error when storage cleanup fails", async () => {
  const failure = new Error("storage initialization failed");
  const store = Object.assign(new MemoryObjectStore(), {
    async initialize() { throw failure; },
    async close() { throw new Error("storage cleanup failed"); },
  });
  await assert.rejects(createCluster({ apiServer: { store } }), (error) => error === failure);
});
