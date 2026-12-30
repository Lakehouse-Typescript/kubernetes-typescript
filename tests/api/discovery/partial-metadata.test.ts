import assert from "node:assert/strict";
import test from "node:test";
import protobuf from "protobufjs";
import { decodeKubernetesProtobuf } from "../../../src/api/kubernetes-protobuf.js";
import { negotiateResponseRepresentation, projectOwnedPartialMetadata, projectPartialMetadata } from "../../../src/api/partial-metadata.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("projects custom objects whose data includes items or a Status kind", () => {
  const value = { apiVersion: "example.com/v1", kind: "Status", metadata: { name: "example" }, items: ["private"] };
  assert.deepEqual(projectPartialMetadata(value, { format: "json", version: "v1", kind: "PartialObjectMetadata" }),
    { apiVersion: "meta.k8s.io/v1", kind: "PartialObjectMetadata", metadata: { name: "example" } });
});

test("response negotiation follows media, version, stream, quality and feature support", () => {
  const negotiate = (accept: string | undefined, list = false, watch = false, supportsProtobuf = true, supportsTable = true) =>
    negotiateResponseRepresentation(accept, list, watch, supportsProtobuf, supportsTable);
  assert.equal(negotiate(undefined), undefined);
  assert.equal(negotiate("application/json"), undefined);
  assert.deepEqual(negotiate("application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1"),
    { format: "json", version: "v1", kind: "PartialObjectMetadata" });
  assert.deepEqual(negotiate("application/json;feature;as=PartialObjectMetadata;g=meta.k8s.io;v=v1"),
    { format: "json", version: "v1", kind: "PartialObjectMetadata" });
  assert.deepEqual(negotiate("application/vnd.kubernetes.protobuf;as=PartialObjectMetadata;g=meta.k8s.io;v=v1beta1"),
    { format: "protobuf", version: "v1beta1", kind: "PartialObjectMetadata" });
  assert.deepEqual(negotiate("application/*;as=PartialObjectMetadata;g=meta.k8s.io;v=v1"),
    { format: "json", version: "v1", kind: "PartialObjectMetadata" });
  assert.deepEqual(negotiate("application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1", true),
    { format: "json", version: "v1", kind: "PartialObjectMetadataList" });
  assert.deepEqual(negotiate("application/json;stream=watch;as=PartialObjectMetadata;g=meta.k8s.io;v=v1", false, true),
    { format: "json", version: "v1", kind: "PartialObjectMetadata" });
  assert.deepEqual(negotiate("application/json;as=Table;g=meta.k8s.io;v=v1"),
    { format: "json", version: "v1", kind: "Table" });
  assert.deepEqual(negotiate("application/json;as=Table;g=meta.k8s.io;v=v1beta1"),
    { format: "json", version: "v1beta1", kind: "Table" });
  assert.deepEqual(negotiate("application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1;q=0.2, " +
    "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1beta1;q=0.8"),
  { format: "json", version: "v1beta1", kind: "PartialObjectMetadata" });
  assert.deepEqual(negotiate("application/vnd.kubernetes.protobuf;as=Unknown;g=meta.k8s.io;v=v1, application/json"), { format: "json" });
  assert.throws(() => negotiate("application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1;stream=watch"),
    /requested response representation is not available/);
  assert.throws(() => negotiate("application/vnd.kubernetes.protobuf,application/json;as=Unknown;g=meta.k8s.io;v=v1", false, false, false),
    /requested response representation is not available/);
  assert.throws(() => negotiate("application/json;as=Table;g=meta.k8s.io;v=v2"), /requested response representation is not available/);
  assert.throws(() => negotiate("text/plain;as=PartialObjectMetadata;g=meta.k8s.io;v=v1"),
    /requested response representation is not available/);
  assert.throws(() => negotiate("application/json;as=Table;g=other;v=v1", false, false, true, true),
    /requested response representation is not available/);
  assert.throws(() => negotiate("application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1;q=0"),
    /requested response representation is not available/);
  assert.throws(() => negotiate("application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1;q=1.1"),
    /requested response representation is not available/);
});

test("partial metadata projection preserves non-list values when list contents are malformed", () => {
  const value = { apiVersion: "v1", kind: "ConfigMapList", metadata: {}, items: "invalid" };
  assert.equal(projectPartialMetadata(value, { format: "json", version: "v1", kind: "PartialObjectMetadataList" }), value);
  const status = { apiVersion: "v1", kind: "Status", metadata: {} };
  assert.equal(projectPartialMetadata(status, { format: "json", version: "v1", kind: "PartialObjectMetadata" }), status);
});

test("owned metadata projection preserves the wire shape and transfers nested metadata", () => {
  const list = { apiVersion: "v1", kind: "ConfigMapList", metadata: { resourceVersion: "7" }, items: [
    { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example", labels: { app: "web" },
      ownerReferences: [{ name: "owner" }] }, data: { key: "value" } },
    { apiVersion: "v1", kind: "Status", metadata: {} },
  ] };
  for (const version of ["v1", "v1beta1"] as const) {
    const representation = { format: "json", version, kind: "PartialObjectMetadataList" } as const;
    const copied = projectPartialMetadata(list, representation) as typeof list;
    const owned = projectOwnedPartialMetadata(list, representation) as typeof list;
    assert.deepEqual(owned, copied);
    assert.equal(owned.metadata, list.metadata);
    assert.equal(owned.items[0]?.metadata, list.items[0]?.metadata);
    assert.notEqual(copied.metadata, list.metadata);
    assert.notEqual(copied.items[0]?.metadata, list.items[0]?.metadata);
    assert.equal(owned.items[1], list.items[1]);
    copied.items[0]!.metadata.name = "changed";
    assert.equal(list.items[0]?.metadata.name, "example");
  }
});

test("serves metadata-only objects, lists, patches and watches in JSON and Protobuf", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port + "/api/v1/namespaces/default/configmaps";
  const auth = { authorization: "Bearer test-token" };
  const accept = (kind: string, format = "application/json", version = "v1") =>
    format + ";as=" + kind + ";g=meta.k8s.io;v=" + version;
  const abort = new AbortController();
  const timeout = setTimeout(() => abort.abort(), 12_000);
  try {
    const created = await fetch(base, { method: "POST", headers: { ...auth, "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example", labels: { app: "web" } }, data: { key: "value" } }) });
    assert.equal(created.status, 201);
    const initial = await created.json() as { metadata: { resourceVersion: string } };
    const get = await fetch(base + "/example", { headers: { ...auth, accept: accept("PartialObjectMetadata") } });
    const object = await get.json() as { apiVersion: string; kind: string; metadata: { labels: Record<string, string> }; data?: unknown };
    assert.equal(object.apiVersion, "meta.k8s.io/v1");
    assert.equal(object.kind, "PartialObjectMetadata");
    assert.equal(object.metadata.labels.app, "web");
    assert.equal(object.data, undefined);
    const list = await fetch(base, { headers: { ...auth, accept: accept("PartialObjectMetadataList", "application/vnd.kubernetes.protobuf") } });
    assert.equal(list.headers.get("content-type"), "application/vnd.kubernetes.protobuf");
    const decoded = decodeKubernetesProtobuf(Buffer.from(await list.arrayBuffer())) as {
      kind: string; metadata: { resourceVersion: string }; items: { metadata: { name: string }; data?: unknown }[];
    };
    assert.equal(decoded.kind, "PartialObjectMetadataList");
    assert.equal(decoded.metadata.resourceVersion, initial.metadata.resourceVersion);
    assert.equal(decoded.items[0]?.metadata.name, "example");
    assert.equal(decoded.items[0]?.data, undefined);
    const beta = await fetch(base, { headers: { ...auth, accept: accept("PartialObjectMetadataList", "application/vnd.kubernetes.protobuf", "v1beta1") } });
    assert.equal(decodeKubernetesProtobuf(Buffer.from(await beta.arrayBuffer())).apiVersion, "meta.k8s.io/v1beta1");
    const wrong = await fetch(base, { headers: { ...auth, accept: accept("PartialObjectMetadata") } });
    assert.equal(wrong.status, 406);
    const fallback = await fetch(base, { headers: { ...auth, accept: accept("Unknown") + ",application/json" } });
    assert.equal((await fallback.json() as { kind: string }).kind, "ConfigMapList");
    const watch = await fetch(base + "?watch=1&resourceVersion=" + initial.metadata.resourceVersion, {
      headers: { ...auth, accept: accept("PartialObjectMetadata", "application/vnd.kubernetes.protobuf") }, signal: abort.signal,
    });
    assert.equal(watch.headers.get("content-type"), "application/vnd.kubernetes.protobuf;stream=watch");
    const patch = await fetch(base + "/example", { method: "PATCH", headers: { ...auth,
      "content-type": "application/merge-patch+json", accept: accept("PartialObjectMetadata") },
      body: JSON.stringify({ metadata: { labels: { app: "updated" } } }) });
    assert.equal((await patch.json() as { kind: string }).kind, "PartialObjectMetadata");
    const chunk = await watch.body!.getReader().read();
    const frame = Buffer.from(chunk.value!);
    assert.equal(frame.readUInt32BE(0), frame.length - 4);
    const reader = protobuf.Reader.create(frame.subarray(4));
    assert.equal(reader.uint32(), 10);
    assert.equal(reader.string(), "MODIFIED");
    assert.equal(reader.uint32(), 18);
    const raw = protobuf.Reader.create(reader.bytes());
    assert.equal(raw.uint32(), 10);
    const event = decodeKubernetesProtobuf(Buffer.from(raw.bytes()));
    assert.equal(event.kind, "PartialObjectMetadata");
    assert.equal((event.metadata as { labels: Record<string, string> }).labels.app, "updated");
  } finally {
    clearTimeout(timeout);
    abort.abort();
    await server.close();
  }
});

test("Table watches include column definitions once across streamed updates", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port + "/api/v1/namespaces/default/configmaps";
  const auth = { authorization: "Bearer test-token" };
  const accept = "application/json;as=Table;g=meta.k8s.io;v=v1";
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 10_000);
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let pending = "";
  const decoder = new TextDecoder();
  const nextEvent = async (): Promise<{ type: string; object: Record<string, unknown> }> => {
    while (!pending.includes("\n")) {
      const part = await reader!.read();
      assert.equal(part.done, false);
      pending += decoder.decode(part.value, { stream: true });
    }
    const end = pending.indexOf("\n");
    const event = JSON.parse(pending.slice(0, end)) as { type: string; object: Record<string, unknown> };
    pending = pending.slice(end + 1);
    return event;
  };
  const update = async (value: string): Promise<void> => {
    const response = await fetch(base + "/example", { method: "PATCH", headers: { ...auth,
      "content-type": "application/merge-patch+json" }, body: JSON.stringify({ data: { value } }) });
    assert.equal(response.status, 200, await response.text());
  };
  try {
    const created = await fetch(base, { method: "POST", headers: { ...auth, "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example" }, data: { value: "initial" } }) });
    assert.equal(created.status, 201);
    const initial = await created.json() as { metadata: { resourceVersion: string } };
    const watch = await fetch(base + "?watch=true&resourceVersion=" + initial.metadata.resourceVersion, {
      headers: { ...auth, accept }, signal: controller.signal,
    });
    assert.equal(watch.status, 200);
    assert.match(watch.headers.get("content-type") ?? "", /stream=watch/);
    reader = watch.body!.getReader();

    await update("first");
    const first = await nextEvent();
    assert.equal(first.type, "MODIFIED");
    assert.equal(first.object.kind, "Table");
    assert.ok(Array.isArray(first.object.columnDefinitions));
    assert.equal((first.object.rows as unknown[]).length, 1);

    await update("second");
    const second = await nextEvent();
    assert.equal(second.type, "MODIFIED");
    assert.equal(second.object.kind, "Table");
    assert.equal(second.object.columnDefinitions, null);
    assert.equal((second.object.rows as unknown[]).length, 1);
  } finally {
    clearTimeout(timeout);
    controller.abort();
    await reader?.cancel().catch(() => {});
    await server.close();
  }
});

test("regular Kubernetes Protobuf watches encode live events", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test-token",
    shutdownGracePeriodMs: 0, shutdownWatchTerminationGracePeriodMs: 0 });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = "http://127.0.0.1:" + native.address().port + "/api/v1/namespaces/default/configmaps";
  const auth = { authorization: "Bearer test-token" };
  const controller = new AbortController();
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  try {
    const created = await fetch(base, { method: "POST", headers: { ...auth, "content-type": "application/json" },
      body: JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example" }, data: { value: "initial" } }) });
    assert.equal(created.status, 201);
    const initial = await created.json() as { metadata: { resourceVersion: string } };
    const watch = await fetch(base + "?watch=true&resourceVersion=" + initial.metadata.resourceVersion, {
      headers: { ...auth, accept: "application/vnd.kubernetes.protobuf;stream=watch" }, signal: controller.signal,
    });
    assert.equal(watch.status, 200);
    assert.equal(watch.headers.get("content-type"), "application/vnd.kubernetes.protobuf;stream=watch");
    reader = watch.body!.getReader();

    const updated = await fetch(base + "/example", { method: "PATCH", headers: { ...auth,
      "content-type": "application/merge-patch+json" }, body: JSON.stringify({ data: { value: "updated" } }) });
    assert.equal(updated.status, 200, await updated.text());
    const chunk = await reader.read();
    assert.equal(chunk.done, false);
    const frame = Buffer.from(chunk.value!);
    assert.equal(frame.readUInt32BE(0), frame.length - 4);
    const eventReader = protobuf.Reader.create(frame.subarray(4));
    assert.equal(eventReader.uint32(), 10);
    assert.equal(eventReader.string(), "MODIFIED");
    assert.equal(eventReader.uint32(), 18);
    const objectReader = protobuf.Reader.create(eventReader.bytes());
    assert.equal(objectReader.uint32(), 10);
    const event = decodeKubernetesProtobuf(Buffer.from(objectReader.bytes()));
    assert.equal(event.kind, "ConfigMap");
    assert.equal((event.data as Record<string, unknown>).value, "updated");
  } finally {
    controller.abort();
    await reader?.cancel().catch(() => {});
    await server.close();
  }
});
