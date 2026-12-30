import assert from "node:assert/strict";
import test from "node:test";
import { coreEventForResponse } from "../../src/api/event-version-conversion.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("Event responses carry the empty fields upstream always encodes", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}`;
  const request = (path: string, init: RequestInit = {}) => fetch(base + path, { ...init,
    headers: { authorization: "Bearer test", "content-type": "application/json" } });
  try {
    // An events.k8s.io Event, like the ones the scheduler records, has no legacy timestamps.
    const created = await request("/apis/events.k8s.io/v1/namespaces/default/events", { method: "POST", body: JSON.stringify({
      apiVersion: "events.k8s.io/v1", kind: "Event", metadata: { name: "web.1" },
      eventTime: "2026-12-22T10:00:00.000000Z", reportingController: "default-scheduler", reportingInstance: "scheduler-1",
      action: "Scheduling", reason: "FailedScheduling", type: "Warning", note: "no nodes available",
      regarding: { apiVersion: "v1", kind: "Pod", name: "web", namespace: "default" },
    }) });
    assert.equal(created.status, 201, await created.clone().text());
    const core = await (await request("/api/v1/namespaces/default/events/web.1")).json() as Record<string, unknown>;
    assert.equal(core.firstTimestamp, null);
    assert.equal(core.lastTimestamp, null);
    assert.equal(core.eventTime, "2026-12-22T10:00:00.000000Z");
    assert.deepEqual(core.source, {});
    assert.equal(core.reportingComponent, "default-scheduler");
    const list = await (await request("/api/v1/namespaces/default/events")).json() as { items: Array<Record<string, unknown>> };
    assert.ok(Object.hasOwn(list.items[0]!, "lastTimestamp"));
    const modern = await (await request("/apis/events.k8s.io/v1/namespaces/default/events/web.1")).json() as Record<string, unknown>;
    assert.equal(modern.deprecatedFirstTimestamp, null);
    assert.equal(modern.deprecatedLastTimestamp, null);
    assert.deepEqual(modern.deprecatedSource, {});
  } finally { await server.close(); }
});

test("core Event responses keep present values and leave other versions alone", () => {
  const event = { apiVersion: "v1", kind: "Event", metadata: { name: "a" }, involvedObject: { name: "web" },
    source: { component: "kubelet" }, firstTimestamp: "2026-12-22T10:00:00Z", lastTimestamp: "2026-12-22T10:00:00Z",
    eventTime: null, reportingComponent: "kubelet", reportingInstance: "node-1" };
  assert.equal(coreEventForResponse(event), event);
  const sparse = { apiVersion: "v1", kind: "Event", metadata: { name: "b" }, message: "hello" };
  assert.deepEqual(coreEventForResponse(sparse), { ...sparse, involvedObject: {}, source: {}, firstTimestamp: null,
    lastTimestamp: null, eventTime: null, reportingComponent: "", reportingInstance: "" });
  assert.deepEqual(sparse, { apiVersion: "v1", kind: "Event", metadata: { name: "b" }, message: "hello" });
  const other = { apiVersion: "events.k8s.io/v1", kind: "Event", metadata: { name: "c" } };
  assert.equal(coreEventForResponse(other), other);
});
