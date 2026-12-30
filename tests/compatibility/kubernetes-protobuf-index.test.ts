import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import test from "node:test";
import protobuf from "protobufjs";
import { supportsKubernetesProtobuf, supportsKubernetesProtobufList } from "../../src/api/kubernetes-protobuf-index.js";

test("Protobuf capability checks match the wire schema for every kind", () => {
  const source = JSON.parse(readFileSync(new URL("../../upstream/v1.37/kubernetes-protobuf.json", import.meta.url), "utf8")) as {
    schema: protobuf.INamespace; types: Record<string, string>;
  };
  const root = protobuf.Root.fromJSON(source.schema);
  root.resolveAll();
  for (const [key, name] of Object.entries(source.types)) {
    const separator = key.lastIndexOf("/"), version = key.slice(0, separator), kind = key.slice(separator + 1);
    const type = root.lookupType(name), items = type.fields.items;
    const streamable = items?.repeated === true && items.resolvedType instanceof protobuf.Type &&
      !type.fieldsArray.some((field) => field !== items && field.id > items.id);
    assert.equal(supportsKubernetesProtobuf(version, kind), true, key);
    assert.equal(supportsKubernetesProtobufList(version, kind), streamable, key);
  }
  assert.equal(supportsKubernetesProtobuf("example.com/v1", "Widget"), false);
  assert.equal(supportsKubernetesProtobufList("example.com/v1", "WidgetList"), false);
  execFileSync(process.execPath, [fileURLToPath(new URL("../../scripts/generate-kubernetes-protobuf-index.mjs", import.meta.url)), "--check"]);
});

test("JSON API requests defer the wire schema until a Protobuf response is requested", () => {
  const serverModule = new URL("../../src/server/kube-api-server.js", import.meta.url).href;
  const registryModule = new URL("../../src/api/resources.js", import.meta.url).href;
  const storeModule = new URL("../../src/storage/memory-object-store.js", import.meta.url).href;
  const script = `
    import fs from "node:fs";
    import { syncBuiltinESMExports } from "node:module";
    const read = fs.readFileSync;
    let schemaReads = 0;
    fs.readFileSync = function (path, ...args) {
      if (String(path).endsWith("/kubernetes-protobuf.json")) schemaReads++;
      return read.call(this, path, ...args);
    };
    syncBuiltinESMExports();
    const { KubeApiServer } = await import(${JSON.stringify(serverModule)});
    const { ResourceRegistry } = await import(${JSON.stringify(registryModule)});
    const { MemoryObjectStore } = await import(${JSON.stringify(storeModule)});
    const registry = new ResourceRegistry(), store = new MemoryObjectStore(0);
    const resource = registry.getByPlural("configmaps");
    await store.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "example", namespace: "default" } });
    const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "test", shutdownGracePeriodMs: 0 });
    await server.listen();
    try {
      const url = "http://127.0.0.1:" + server.address.port + "/api/v1/namespaces/default/configmaps";
      const headers = { authorization: "Bearer test", accept: "application/json" };
      const list = await fetch(url, { headers });
      const body = await list.json();
      const item = await fetch(url + "/example", { headers });
      await item.arrayBuffer();
      const jsonReads = schemaReads;
      const binary = await fetch(url, { headers: { ...headers, accept: "application/vnd.kubernetes.protobuf" } });
      const bytes = Buffer.from(await binary.arrayBuffer());
      console.log(JSON.stringify({ list: list.status, count: body.items.length, item: item.status, jsonReads,
        binary: binary.status, prefix: bytes.subarray(0, 4).toString("hex"), binaryReads: schemaReads }));
    } finally { await server.close(); await store.close(); }
  `;
  const result = JSON.parse(execFileSync(process.execPath, ["--import", "tsx", "--input-type=module", "-e", script], {
    encoding: "utf8", timeout: 30_000,
  })) as unknown;
  assert.deepEqual(result, { list: 200, count: 1, item: 200, jsonReads: 0, binary: 200, prefix: "6b387300", binaryReads: 1 });
});
