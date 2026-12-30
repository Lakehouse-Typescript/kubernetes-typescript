import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

async function withListServer(
  run: (url: string, store: MemoryObjectStore) => Promise<void>,
): Promise<void> {
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "list-edge-token",
    shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    assert.ok(server.address);
    await run(`http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`, store);
  } finally {
    await server.close();
    await store.close();
  }
}

test("expired list continuation remains Gone when storage has no current revision", async () => {
  await withListServer(async (url, store) => {
    const maps = new ResourceRegistry().getByPlural("configmaps", "", "v1");
    assert.ok(maps);
    for (const name of ["first", "second"]) await store.create(maps, {
      apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" },
    });
    const headers = { authorization: "Bearer list-edge-token" };
    const first = await fetch(`${url}?limit=1`, { headers });
    assert.equal(first.status, 200);
    const token = (await first.json() as { metadata: { continue: string } }).metadata.continue;
    assert.ok(token);

    const failingStore = store as unknown as {
      currentRevision: () => Promise<string>;
      listPage: (...args: unknown[]) => Promise<unknown>;
    };
    failingStore.listPage = async () => { throw new ApiError("Gone", "the snapshot is no longer available"); };
    failingStore.currentRevision = async () => "0";

    const expired = await fetch(`${url}?limit=1&continue=${encodeURIComponent(token)}`, { headers });
    assert.equal(expired.status, 410, await expired.clone().text());
  });
});

test("list request reports storage pages without a resource version", async (context) => {
  const errors: string[] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args.map(String).join(" ")); });
  await withListServer(async (url, store) => {
    const failingStore = store as unknown as { listPage: (...args: unknown[]) => Promise<unknown> };
    failingStore.listPage = async () => ({ revision: undefined, totalCount: 0, items: [], more: false });

    const response = await fetch(`${url}?limit=1`, { headers: { authorization: "Bearer list-edge-token" } });
    assert.equal(response.status, 500);
  });
  assert.match(errors.join("\n"), /storage did not return a list resourceVersion/);
});

test("streamed list request validates the storage snapshot revision before parsing it", async (context) => {
  const errors: string[] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args.map(String).join(" ")); });
  await withListServer(async (url, store) => {
    const failingStore = store as unknown as { openListSnapshot: (...args: unknown[]) => Promise<unknown> };
    failingStore.openListSnapshot = async () => ({ revision: undefined, pages: (async function* () {})() });

    const response = await fetch(url, { headers: { authorization: "Bearer list-edge-token" } });
    assert.equal(response.status, 500);
  });
  assert.match(errors.join("\n"), /storage did not return a list resourceVersion/);
});

test("audited list request validates an unstreamed storage snapshot revision", async (context) => {
  const errors: string[] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { errors.push(args.map(String).join(" ")); });
  const directory = await mkdtemp(join(tmpdir(), "api-list-missing-revision-"));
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
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, store, bearerToken: "list-edge-token",
    auditPolicyFile: policy, auditLogPath: log, shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    assert.ok(server.address);
    const failingStore = store as unknown as { list: (...args: unknown[]) => Promise<unknown> };
    failingStore.list = async () => ({ revision: undefined, items: [] });

    const response = await fetch(`http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`, {
      headers: { authorization: "Bearer list-edge-token" },
    });
    assert.equal(response.status, 500);
    assert.match(errors.join("\n"), /storage did not return a list resourceVersion/);
  } finally {
    await server.close();
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("list request rejects an unnamed final item when storage reports more pages", async () => {
  await withListServer(async (url, store) => {
    const revision = await store.currentRevision();
    const failingStore = store as unknown as { listPage: (...args: unknown[]) => Promise<unknown> };
    failingStore.listPage = async () => ({ revision, totalCount: 2, more: false, items: [
      { apiVersion: "v1", kind: "ConfigMap", metadata: { namespace: "default" } },
      { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "second", namespace: "default" } },
    ] });

    const response = await fetch(`${url}?limit=1`, { headers: { authorization: "Bearer list-edge-token" } });
    assert.equal(response.status, 500);
  });
});
