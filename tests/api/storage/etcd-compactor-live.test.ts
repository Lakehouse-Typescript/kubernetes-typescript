import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { decodeKubernetesProtobuf } from "../../../src/api/kubernetes-protobuf.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { compactEtcd } from "../../../src/storage/etcd-compactor.js";
import { EtcdV3ObjectStore } from "../../../src/storage/etcd-v3-object-store.js";

const binary = process.env.KUBERNETES_TEST_ETCD_BINARY;

async function freePort(): Promise<number> {
  const server = createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

test("live etcd coordinates compaction and expires historical reads", { skip: binary === undefined, timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "kubernetes-etcd-compaction-"));
  const client = await freePort();
  let peer = await freePort();
  while (peer === client) peer = await freePort();
  const endpoint = `http://127.0.0.1:${client}`;
  const peerUrl = `http://127.0.0.1:${peer}`;
  const etcd = spawn(binary!, ["--name", "test", "--data-dir", join(directory, "data"),
    "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
    "--listen-peer-urls", peerUrl, "--initial-advertise-peer-urls", peerUrl,
    "--initial-cluster", `test=${peerUrl}`, "--log-level", "error"], { stdio: "ignore" });
  const store = new EtcdV3ObjectStore({ endpoints: [endpoint], compactionIntervalMs: 0 });
  let server: KubeApiServer | undefined;
  try {
    await once(etcd, "spawn");
    const deadline = Date.now() + 15_000;
    while (true) {
      try {
        if ((await fetch(endpoint + "/health", { signal: AbortSignal.timeout(500) })).ok) break;
      } catch {
        if (etcd.exitCode !== null) throw new Error("isolated etcd did not start");
      }
      if (Date.now() >= deadline) throw new Error("isolated etcd did not start");
      await delay(50);
    }
    await store.initialize();
    const resource = new ResourceRegistry().getByPlural("configmaps")!;
    const object = await store.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example", namespace: "default" } });
    const historical = object.metadata.resourceVersion!;
    for (const name of ["example-2", "example-3"]) {
      await store.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: "default" } });
    }
    const page = await store.listPage(resource, "default", {
      revision: await store.currentRevision(), after: { namespace: "default", name: "example" }, limit: 1,
    });
    assert.equal(page.totalCount, 2);
    assert.equal(page.items[0]?.metadata.name, "example-2");
    const templates = new ResourceRegistry().getByPlural("podtemplates")!;
    for (let offset = 0; offset < 400; offset += 50) {
      await store.transact(Array.from({ length: 50 }, (_, index) => ({ type: "create" as const, resource: templates, object: {
        apiVersion: "v1", kind: "PodTemplate", metadata: { name: `template-${String(offset + index).padStart(4, "0")}`, namespace: "default" },
        template: { spec: { containers: [{ name: "test", image: "test" }] } },
      } })));
    }
    server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token", store,
      shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
    await server.listen();
    const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
    const listUrl = `http://127.0.0.1:${port}/api/v1/namespaces/default/configmaps?limit=1`;
    const headers = { authorization: "Bearer test-token" };
    const initial = await (await fetch(listUrl, { headers })).json() as { metadata: { continue: string; remainingItemCount: number } };
    assert.equal(initial.metadata.remainingItemCount, 2);
    const templateUrl = `http://127.0.0.1:${port}/api/v1/namespaces/default/podtemplates?limit=40`;
    const initialTemplates = await (await fetch(templateUrl, { headers })).json() as { metadata: { continue: string; remainingItemCount: number } };
    assert.equal(initialTemplates.metadata.remainingItemCount, 360);
    const request = async (path: string, body: Record<string, unknown>, signal: AbortSignal): Promise<unknown> => {
      const response = await fetch(endpoint + path, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body), signal });
      const result: unknown = await response.json();
      assert.equal(response.ok, true, JSON.stringify(result));
      return result;
    };
    const first = { version: 0n, revision: 0n }, second = { version: 0n, revision: 0n };
    const signal = new AbortController().signal;
    await compactEtcd(request, first, signal);
    await compactEtcd(request, second, signal);
    assert.equal(second.version, first.version);
    await compactEtcd(request, first, signal);
    await assert.rejects(store.listAtRevision(resource, "default", historical), (error: unknown) => error instanceof ApiError && error.reason === "Gone");
    assert.equal((await store.get(resource, "default", "example"))?.metadata.name, "example");
    const expired = await fetch(listUrl + "&continue=" + encodeURIComponent(initial.metadata.continue), { headers });
    assert.equal(expired.status, 410);
    const replacement = await expired.json() as { reason: string; metadata: { continue: string } };
    assert.equal(replacement.reason, "Expired");
    const resumed = await (await fetch(listUrl + "&continue=" + encodeURIComponent(replacement.metadata.continue), { headers })).json() as {
      metadata: { remainingItemCount: number }; items: Array<{ metadata: { name: string } }>;
    };
    assert.equal(resumed.items[0]?.metadata.name, "example-2");
    assert.equal(resumed.metadata.remainingItemCount, 1);
    const expiredTemplates = await fetch(templateUrl + "&continue=" + encodeURIComponent(initialTemplates.metadata.continue), { headers });
    assert.equal(expiredTemplates.status, 410);
    const replacementTemplates = await expiredTemplates.json() as { metadata: { continue: string } };
    const expiredProtobuf = await fetch(templateUrl + "&continue=" + encodeURIComponent(initialTemplates.metadata.continue), {
      headers: { ...headers, accept: "application/vnd.kubernetes.protobuf" },
    });
    assert.equal(expiredProtobuf.status, 410);
    const expiredStatus = decodeKubernetesProtobuf(Buffer.from(await expiredProtobuf.arrayBuffer())) as {
      reason: string; metadata: { continue: string };
    };
    assert.equal(expiredStatus.reason, "Expired");
    // The server may still be writing its own objects, so the two tokens can name different revisions.
    const position = (token: string): unknown => ({ ...JSON.parse(Buffer.from(token, "base64url").toString("utf8")) as object, rv: undefined });
    assert.deepEqual(position(expiredStatus.metadata.continue), position(replacementTemplates.metadata.continue));
    const resumedTemplates = await (await fetch(templateUrl + "&continue=" + encodeURIComponent(replacementTemplates.metadata.continue), { headers })).json() as {
      metadata: { remainingItemCount: number }; items: Array<{ metadata: { name: string } }>;
    };
    assert.equal(resumedTemplates.items[0]?.metadata.name, "template-0040");
    assert.equal(resumedTemplates.metadata.remainingItemCount, 320);
    const protobufResponse = await fetch(templateUrl + "&continue=" + encodeURIComponent(replacementTemplates.metadata.continue), {
      headers: { ...headers, accept: "application/vnd.kubernetes.protobuf" },
    });
    const protobufList = decodeKubernetesProtobuf(Buffer.from(await protobufResponse.arrayBuffer())) as {
      metadata: { remainingItemCount: number }; items: Array<{ metadata: { name: string } }>;
    };
    assert.equal(protobufList.items[0]?.metadata.name, "template-0040");
    assert.equal(protobufList.metadata.remainingItemCount, 320);
  } finally {
    try { await server?.close(); }
    finally { if (server === undefined) await store.close(); else await server.store.close?.(); }
    if (etcd.pid !== undefined && etcd.exitCode === null && etcd.signalCode === null) {
      const exited = once(etcd, "exit");
      etcd.kill();
      await exited;
    }
    await rm(directory, { recursive: true, force: true });
  }
});
