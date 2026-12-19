import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../src/server/kube-api-server.js";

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
