import assert from "node:assert/strict";
import test from "node:test";
import protobuf from "protobufjs";
import { decodeKubernetesProtobuf } from "../src/api/kubernetes-protobuf.js";
import { negotiateResponseRepresentation, projectPartialMetadata } from "../src/api/partial-metadata.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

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
