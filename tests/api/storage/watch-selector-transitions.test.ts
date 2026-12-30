import assert from "node:assert/strict";
import test from "node:test";
import { KubernetesApiClient } from "../../../src/client/index.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("rendered manifests preserve values, repeated applies and selector changes", { timeout: 15_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const abort = new AbortController();
  try {
    const client = new KubernetesApiClient("http://127.0.0.1:" + server.address!.port, "test-token");
    const path = "/api/v1/namespaces/default/configmaps";
    const name = path + "/receipts";
    const data = { "orders.json": '{"receipt":"9007199254740993"}' };
    const manifest = (release: string) => JSON.stringify({
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "receipts", namespace: "default", labels: { release } }, data,
    });
    const created = await client.apply(name, manifest("007"), "argocd");
    assert.deepEqual(created.data, data);
    const changes = client.listAndWatch(path + "?labelSelector=release%3D007&limit=1", abort.signal);
    const snapshot = await changes.next();
    assert.ok(!snapshot.done && snapshot.value.type === "SNAPSHOT");
    assert.deepEqual(snapshot.value.items, [created]);
    const yaml = [
      "---", "apiVersion: v1", "kind: ConfigMap", "metadata:", "  name: receipts", "  namespace: default",
      '  labels: { release: "007" }', "data:", "  orders.json: |-", "    " + data["orders.json"], "",
    ].join("\r\n");
    assert.deepEqual(await client.apply(name, yaml, "argocd"), created);
    const moved = await client.apply(name, manifest("008"), "argocd");
    const left = await changes.next();
    assert.ok(!left.done && left.value.type === "DELETED");
    assert.equal(left.value.resourceVersion, moved.metadata.resourceVersion);
    assert.deepEqual(left.value.object.data, data);
    assert.equal(left.value.object.metadata.labels?.release, "007");
    const restored = await client.apply(name, manifest("007"), "argocd");
    const joined = await changes.next();
    assert.ok(!joined.done && joined.value.type === "ADDED");
    assert.deepEqual(joined.value.object, restored);
    await changes.return(undefined);
  } finally {
    abort.abort();
    await server.close();
  }
});

test("watch emits additions and deletions as objects enter and leave a selector", { timeout: 15_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port + "/api/v1/namespaces/default/configmaps";
  const headers = { authorization: "Bearer test-token", "content-type": "application/merge-patch+json" };
  const abort = new AbortController();
  const timeout = setTimeout(() => abort.abort(), 10_000);
  let revision = 0;
  const patch = async (label: string) => {
    const response = await fetch(base + "/example", { method: "PATCH", headers,
      body: JSON.stringify({ metadata: { labels: { app: label } }, data: { revision: String(++revision) } }) });
    assert.equal(response.status, 200);
    return await response.json() as { metadata: { resourceVersion: string } };
  };
  try {
    const create = await fetch(base, { method: "POST", headers: { ...headers, "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example", labels: { app: "other" } } }) });
    assert.equal(create.status, 201);
    const initial = await create.json() as { metadata: { resourceVersion: string } };
    const watch = await fetch(base + "?watch=1&resourceVersion=" + initial.metadata.resourceVersion + "&labelSelector=app%3Dweb",
      { headers, signal: abort.signal });
    assert.equal(watch.status, 200);
    const reader = watch.body!.getReader();
    const decoder = new TextDecoder();
    let pending = "";
    const next = async () => {
      while (!pending.includes("\n")) {
        const chunk = await reader.read();
        assert.equal(chunk.done, false);
        pending += decoder.decode(chunk.value, { stream: true });
      }
      const newline = pending.indexOf("\n");
      const event = JSON.parse(pending.slice(0, newline)) as { type: string; object: { metadata: { labels: { app: string }; resourceVersion: string } } };
      pending = pending.slice(newline + 1);
      return event;
    };
    await patch("web");
    assert.equal((await next()).type, "ADDED");
    await patch("web");
    assert.equal((await next()).type, "MODIFIED");
    const left = await patch("other");
    const deletion = await next();
    assert.equal(deletion.type, "DELETED");
    assert.equal(deletion.object.metadata.labels.app, "web");
    assert.equal(deletion.object.metadata.resourceVersion, left.metadata.resourceVersion);
    await patch("web");
    assert.equal((await next()).type, "ADDED");
  } finally {
    clearTimeout(timeout);
    abort.abort();
    await server.close();
  }
});
