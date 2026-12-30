import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("audited event continuation reads the pinned revision after the cursor", { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "api-audited-continuation-"));
  const policy = join(directory, "policy.yaml");
  const log = join(directory, "audit.jsonl");
  await writeFile(policy, `apiVersion: audit.k8s.io/v1
kind: Policy
rules:
- level: RequestResponse
  resources:
  - group: events.k8s.io
    resources: ["events"]
`);
  const registry = new ResourceRegistry();
  const events = registry.getByPlural("events", "events.k8s.io", "v1");
  assert.ok(events);
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "audit-token",
    auditPolicyFile: policy, auditLogPath: log, shutdownGracePeriodMs: 0 });
  try {
    for (const [name, app] of [["event-a", "web"], ["event-b", "web"], ["event-c", "other"]] as const) {
      await store.create(events, {
        apiVersion: "events.k8s.io/v1", kind: "Event",
        metadata: { name, namespace: "default", labels: { app } },
        eventTime: "2026-12-21T06:00:00Z", reportingController: "kubelet", reportingInstance: "worker",
        action: "Started", reason: "Started", regarding: { apiVersion: "v1", kind: "Pod", name: "web", namespace: "default", uid: "pod" },
        note: "Container started", type: "Normal",
      });
    }
    await server.listen();
    assert.ok(server.address);
    const url = `http://127.0.0.1:${server.address.port}/apis/events.k8s.io/v1/namespaces/default/events`;
    const headers = { authorization: "Bearer audit-token" };
    const firstResponse = await fetch(`${url}?limit=1&labelSelector=app%3Dweb`, { headers });
    assert.equal(firstResponse.status, 200, await firstResponse.clone().text());
    const first = await firstResponse.json() as { metadata: { continue: string }; items: KubernetesObject[] };
    assert.equal(first.items.length, 1);
    assert.ok(first.metadata.continue);

    const secondResponse = await fetch(`${url}?limit=0&labelSelector=app%3Dweb&continue=${encodeURIComponent(first.metadata.continue)}`, { headers });
    assert.equal(secondResponse.status, 200, await secondResponse.clone().text());
    const second = await secondResponse.json() as { metadata: { continue: string }; items: KubernetesObject[] };
    assert.deepEqual(second.items.map((item) => item.metadata.name), ["event-b"]);
    assert.equal(second.metadata.continue, "");

    const unfiltered = await fetch(url, { headers });
    assert.equal(unfiltered.status, 200, await unfiltered.clone().text());
    assert.equal((await unfiltered.json() as { items: KubernetesObject[] }).items.length, 3);

    const futureRevision = await fetch(`${url}?resourceVersion=999999&resourceVersionMatch=Exact&limit=0`, { headers });
    assert.equal(futureRevision.status, 504);
  } finally {
    await server.close();
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
