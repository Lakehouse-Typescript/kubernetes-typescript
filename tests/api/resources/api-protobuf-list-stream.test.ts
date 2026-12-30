import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import type { ServerResponse } from "node:http";
import test from "node:test";
import { decodeKubernetesProtobuf, encodeKubernetesProtobuf, kubernetesProtobufListEncoder, supportsKubernetesProtobufList } from "../../../src/api/kubernetes-protobuf.js";
import { projectPartialMetadata } from "../../../src/api/partial-metadata.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { writeProtobufListPages } from "../../../src/server/protobuf-list-response.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

const registry = new ResourceRegistry();

test("Protobuf HEAD lists compute the exact length without writing item buffers", async () => {
  const header = { apiVersion: "v1", kind: "ConfigMapList", metadata: { resourceVersion: "2" } };
  const items = ["a", "b"].map((name) => ({ apiVersion: "v1", kind: "ConfigMap", metadata: { name }, data: { value: "🌍" + name } }));
  const encoded = encodeKubernetesProtobuf({ ...header, items });
  const encoder = kubernetesProtobufListEncoder(header);
  assert.ok(encoded && encoder);
  const response = Object.assign(new EventEmitter(), {
    req: { method: "HEAD" }, statusCode: 0, writableEnded: false, destroyed: false, headers: new Map<string, string>(),
    setHeader(name: string, value: string) { this.headers.set(name, value); },
    write() { throw new Error("HEAD must not write a body"); },
    end() { this.writableEnded = true; },
  });
  let measured = 0;
  const headEncoder = { ...encoder,
    encodeItems() { throw new Error("HEAD must not allocate item buffers"); },
    itemsByteLength(page: unknown[]) { measured++; return encoder.itemsByteLength(page); },
  };
  const pages = (async function* () { yield items.slice(0, 1); yield items.slice(1); })();
  await writeProtobufListPages(response as unknown as ServerResponse, header, headEncoder, pages);
  assert.equal(measured, 2);
  assert.equal(response.statusCode, 200);
  assert.equal(response.headers.get("content-length"), String(encoded.length));
  assert.equal(response.writableEnded, true);
  assert.equal(response.listenerCount("close"), 0);
});

test("paged Protobuf encodings match complete lists for every supported schema", () => {
  let count = 0;
  for (const resource of registry.list()) {
    const kind = resource.listKind ?? resource.kind + "List";
    if (!supportsKubernetesProtobufList(resource.apiVersion, kind)) continue;
    const header = { apiVersion: resource.apiVersion, kind, metadata: { resourceVersion: "12", continue: "", remainingItemCount: 2 } };
    const items = [0, 1, 2].map((index) => ({ apiVersion: resource.apiVersion, kind: resource.kind, metadata: {
      name: "item-" + index, namespace: "default", resourceVersion: String(index + 1),
      creationTimestamp: "2026-01-02T03:04:05Z", labels: { app: "example" },
      managedFields: [{ manager: "test", fieldsV1: { "f:metadata": {} } }],
    } }));
    const encoder = kubernetesProtobufListEncoder(header);
    assert.ok(encoder, resource.apiVersion + "/" + kind);
    const chunks = [encoder.header, encoder.encodeItems(items.slice(0, 1)), encoder.encodeItems(items.slice(1))];
    assert.equal(encoder.itemsByteLength([]), encoder.encodeItems([]).length);
    assert.equal(encoder.itemsByteLength(items.slice(0, 1)), chunks[1]!.length);
    assert.equal(encoder.itemsByteLength(items.slice(1)), chunks[2]!.length);
    const length = chunks.reduce((total, chunk) => total + chunk.length, 0);
    assert.deepEqual(Buffer.concat([encoder.envelopePrefix(length), ...chunks]),
      encodeKubernetesProtobuf({ ...header, items }), resource.apiVersion + "/" + kind);
    assert.throws(() => encoder.envelopePrefix(0x1_0000_0000), RangeError);
    count++;
  }
  assert.ok(count > 50);
  assert.equal(supportsKubernetesProtobufList("meta.k8s.io/v1beta1", "PartialObjectMetadataList"), false);
  assert.equal(kubernetesProtobufListEncoder({ apiVersion: "unknown/v1", kind: "UnknownList" }), undefined);
});

test("large Protobuf lists keep one snapshot and preserve full and metadata wire formats", { timeout: 60_000 }, async () => {
  const resource = registry.getByPlural("configmaps")!;
  const store = new MemoryObjectStore();
  const make = (index: number): KubernetesObject => ({ apiVersion: "v1", kind: "ConfigMap", metadata: {
    name: `item-${String(index).padStart(4, "0")}`, namespace: "default", labels: { app: index % 2 ? "odd" : "even" },
  }, data: { value: `value ${index} <&> 🌍` }, binaryData: { value: Buffer.from(String(index)).toString("base64") } });
  for (let index = 0; index < 700; index++) await store.create(resource, make(index));
  const open = store.openListSnapshot.bind(store);
  let mutate = true;
  let original: Awaited<ReturnType<typeof store.list>>;
  store.openListSnapshot = async (...args) => {
    const snapshot = await open(...args);
    return { revision: snapshot.revision, pages: (async function* () {
      for await (const page of snapshot.pages) {
        yield page;
        if (mutate) {
          mutate = false;
          const item = original.items[600]!;
          await store.update(resource, { ...item, data: { value: "changed" } }, item.metadata.resourceVersion);
          await store.delete(resource, "default", "item-0650");
          await store.create(resource, make(700));
        }
      }
    })() };
  };
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
  try {
    await server.listen();
    assert.ok(server.address);
    original = await store.list(resource, "default");
    const url = `http://127.0.0.1:${server.address.port}/api/v1/namespaces/default/configmaps`;
    const get = async (accept: string, query = "") => {
      const response = await fetch(url + query, { headers: { authorization: "Bearer test", accept } });
      assert.equal(response.status, 200);
      assert.equal(response.headers.get("content-type"), "application/vnd.kubernetes.protobuf");
      const body = Buffer.from(await response.arrayBuffer());
      assert.equal(response.headers.get("content-length"), String(body.length));
      return body;
    };
    const body = await get("application/vnd.kubernetes.protobuf");
    const revision = (decodeKubernetesProtobuf(body).metadata as { resourceVersion: string }).resourceVersion;
    const list = { apiVersion: "v1", kind: "ConfigMapList", metadata: { resourceVersion: revision, continue: "" }, items: original.items };
    assert.deepEqual(body, encodeKubernetesProtobuf(list));
    const current = await store.list(resource, "default");
    for (const version of ["v1", "v1beta1"] as const) {
      const partial = await get(`application/vnd.kubernetes.protobuf;as=PartialObjectMetadataList;g=meta.k8s.io;v=${version}`, "?labelSelector=app%3Deven");
      const meta = decodeKubernetesProtobuf(partial).metadata as { resourceVersion: string };
      const expected = projectPartialMetadata({ ...list, metadata: { resourceVersion: meta.resourceVersion, continue: "" },
        items: current.items.filter((item) => item.metadata.labels?.app === "even") },
      { format: "protobuf", version, kind: "PartialObjectMetadataList" });
      assert.deepEqual(partial, encodeKubernetesProtobuf(expected));
    }
  } finally { await server.close(); await store.close(); }
});
