import assert from "node:assert/strict";
import test from "node:test";
import { humanDuration } from "../../../src/api/table-response.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("formats table ages using Kubernetes duration rules", () => {
  const now = Date.parse("2026-12-15T12:00:00Z");
  const ago = (seconds: number) => humanDuration(new Date(now - seconds * 1000).toISOString(), now);
  assert.equal(ago(90), "90s");
  assert.equal(ago(125), "2m5s");
  assert.equal(ago(4 * 3600 + 120), "4h2m");
  assert.equal(ago(49 * 3600), "2d1h");
  assert.equal(humanDuration(undefined, now), "<unknown>");
});

test("serves built-in and custom resource tables with selectable objects", { timeout: 30_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port;
  const accept = "application/json;as=Table;g=meta.k8s.io;v=v1";
  const call = (path: string, method = "GET", body?: unknown, representation?: string) => fetch(base + path, {
    method, headers: { authorization: "Bearer test-token", "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
      ...(representation === undefined ? {} : { accept: representation }) },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const abort = new AbortController();
  const timeout = setTimeout(() => abort.abort(), 20_000);
  const maps = "/api/v1/namespaces/default/configmaps";
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  const widgets = "/apis/example.com/v1/widgets";
  type Table = { kind: string; metadata: { resourceVersion: string }; columnDefinitions: { name: string }[] | null;
    rows: { cells: unknown[]; object: { kind: string; metadata?: { name: string }; spec?: unknown } | null }[] };
  try {
    assert.equal((await call(maps, "POST", { apiVersion: "v1", kind: "ConfigMap",
      metadata: { name: "example" }, data: { a: "1", b: "2" } })).status, 201);
    const response = await call(maps, "GET", undefined, accept);
    const table = await response.json() as Table;
    assert.equal(table.kind, "Table");
    assert.deepEqual(table.columnDefinitions?.map((column) => column.name), ["Name", "Data", "Age"]);
    assert.deepEqual(table.rows[0]?.cells.slice(0, 2), ["example", 2]);
    assert.equal(table.rows[0]?.object?.kind, "PartialObjectMetadata");
    const none = await (await call(maps + "/example?includeObject=None", "GET", undefined, accept)).json() as Table;
    assert.equal(none.rows[0]?.object, null);
    const full = await (await call(maps + "/example?includeObject=Object", "GET", undefined, accept)).json() as Table;
    assert.equal(full.rows[0]?.object?.kind, "ConfigMap");
    const invalid = await call(maps + "/example?includeObject=Invalid", "GET", undefined, accept);
    assert.equal(invalid.status, 400);
    const watch = await fetch(base + maps + "?watch=1&resourceVersion=" + table.metadata.resourceVersion, {
      headers: { authorization: "Bearer test-token", accept }, signal: abort.signal,
    });
    const reader = watch.body!.getReader();
    const next = async (): Promise<Table> => {
      const chunk = await reader.read();
      const event = JSON.parse(new TextDecoder().decode(chunk.value)) as { object: Table };
      return event.object;
    };
    await call(maps + "/example", "PATCH", { data: { a: "3" } });
    assert.ok((await next()).columnDefinitions);
    await call(maps + "/example", "PATCH", { data: { a: "4" } });
    assert.equal((await next()).columnDefinitions, null);
    const crd = { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: "widgets.example.com" }, spec: { group: "example.com", scope: "Cluster",
        names: { plural: "widgets", kind: "Widget" }, versions: [{ name: "v1", served: true, storage: true,
          schema: { openAPIV3Schema: { type: "object", properties: { spec: { type: "object", properties: {
            replicas: { type: "integer" }, enabled: { type: "boolean" },
          } } } } }, additionalPrinterColumns: [
            { name: "Replicas", type: "integer", jsonPath: ".spec.replicas" },
            { name: "Enabled", type: "boolean", jsonPath: ".spec.enabled", priority: 1 },
            { name: "Missing", type: "string", jsonPath: ".status.missing" },
            { name: "Team", type: "string", jsonPath: ".metadata.labels.example\\.com/team" },
          ],
        }] } };
    const created = await call(crds, "POST", crd);
    assert.equal(created.status, 201, await created.text());
    assert.equal((await call(widgets, "POST", { apiVersion: "example.com/v1", kind: "Widget",
      metadata: { name: "one", labels: { "example.com/team": "platform" } }, spec: { replicas: 3, enabled: true } })).status, 201);
    const custom = await (await call(widgets, "GET", undefined, accept)).json() as Table;
    assert.deepEqual(custom.columnDefinitions?.map((column) => column.name), ["Name", "Replicas", "Enabled", "Missing", "Team"]);
    assert.deepEqual(custom.rows[0]?.cells, ["one", 3, true, null, "platform"]);
    assert.equal(custom.rows[0]?.object?.kind, "PartialObjectMetadata");
  } finally {
    clearTimeout(timeout);
    abort.abort();
    await server.close();
  }
});
