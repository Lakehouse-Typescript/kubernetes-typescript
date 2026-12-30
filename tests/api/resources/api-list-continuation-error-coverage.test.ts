import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("list continuations validate tokens and replace expired snapshots", { timeout: 30_000 }, async (context) => {
  context.mock.method(console, "error", () => {});
  const directory = await mkdtemp(join(tmpdir(), "api-list-continuation-errors-"));
  const policy = join(directory, "policy.yaml");
  const log = join(directory, "audit.jsonl");
  await writeFile(policy, `apiVersion: audit.k8s.io/v1
kind: Policy
rules:
- level: RequestResponse
  resources:
  - group: ""
    resources: ["configmaps"]
`);
  const registry = new ResourceRegistry();
  const maps = registry.getByPlural("configmaps", "", "v1");
  assert.ok(maps);
  const store = new MemoryObjectStore(0);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "list-token",
    auditPolicyFile: policy, auditLogPath: log, shutdownGracePeriodMs: 0 });
  try {
    for (let index = 0; index < 3; index++) await store.create(maps, {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: `item-${index}`, namespace: "default" }, data: { index: String(index) },
    });
    await server.listen();
    assert.ok(server.address);
    const url = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`;
    const headers = { authorization: "Bearer list-token" };
    const invalid = await fetch(`${url}?continue=not-a-token`, { headers });
    assert.equal(invalid.status, 400);

    const revision = await store.currentRevision();
    const defaultMatch = await fetch(`${url}?resourceVersion=${revision}&limit=1`, { headers });
    assert.equal(defaultMatch.status, 200, await defaultMatch.clone().text());

    const futureUnpaginated = await fetch(`${url}?resourceVersion=999999&resourceVersionMatch=NotOlderThan`, { headers });
    const futureStatus = await futureUnpaginated.json() as { reason: string; details?: { causes?: Array<{ reason: string }> } };
    assert.equal(futureUnpaginated.status, 504);
    assert.equal(futureStatus.reason, "Timeout");
    assert.equal(futureStatus.details?.causes?.[0]?.reason, "ResourceVersionTooLarge");

    const firstResponse = await fetch(`${url}?limit=1`, { headers });
    const first = await firstResponse.json() as { metadata: { continue: string } };
    assert.equal(firstResponse.status, 200);
    assert.ok(first.metadata.continue);
    await store.create(maps, {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name: "item-new", namespace: "default" }, data: { index: "new" },
    });
    const expired = await fetch(`${url}?limit=0&continue=${encodeURIComponent(first.metadata.continue)}`, { headers });
    assert.equal(expired.status, 410, await expired.clone().text());
    const expiredBody = await expired.json() as { metadata?: { continue?: string } };
    assert.ok(expiredBody.metadata?.continue);
    assert.notEqual(expiredBody.metadata?.continue, first.metadata.continue);

    const internalStore = store as unknown as { listPage: (...args: unknown[]) => Promise<unknown> };
    internalStore.listPage = async () => ({ revision: await store.currentRevision(), totalCount: 0, items: [], more: true });
    const emptyMore = await fetch(`${url}?limit=1`, { headers });
    assert.equal(emptyMore.status, 500);
  } finally {
    await server.close();
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
