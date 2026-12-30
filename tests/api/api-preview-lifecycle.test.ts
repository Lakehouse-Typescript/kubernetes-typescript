import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("dry-run creates previews and CRD deletion removes stored custom resources", { timeout: 20_000 }, async () => {
  const store = new MemoryObjectStore();
  const server = new KubeApiServer({ store, host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const request = async (method: string, path: string, body?: unknown) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, { method, headers: {
      authorization: "Bearer test", "content-type": "application/json",
    }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, body: await response.json() as Record<string, unknown> };
  };
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  const definition = { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.test" },
    spec: { group: "example.test", scope: "Namespaced", names: { plural: "widgets", kind: "Widget" }, versions: [
      { name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object", properties: {
        spec: { type: "object", properties: { value: { type: "string" } } },
      } } } },
    ] } };
  try {
    const preview = await request("POST", crds + "?dryRun=All", definition);
    assert.equal(preview.status, 201, JSON.stringify(preview.body));
    assert.equal(typeof (preview.body.metadata as Record<string, unknown>).resourceVersion, "string");
    assert.equal(server.registry.getByPlural("widgets", "example.test", "v1"), undefined);
    assert.equal((await request("GET", crds + "/widgets.example.test")).status, 404);
    assert.equal((await request("POST", crds, definition)).status, 201);
    const resource = server.registry.getByPlural("widgets", "example.test", "v1");
    assert.ok(resource);
    const widgets = "/apis/example.test/v1/namespaces/default/widgets";
    for (const name of ["one", "two"]) {
      assert.equal((await request("POST", widgets, { apiVersion: "example.test/v1", kind: "Widget", metadata: { name }, spec: { value: name } })).status, 201);
    }
    const deleted = await request("DELETE", crds + "/widgets.example.test", {});
    assert.ok([200, 202].includes(deleted.status), JSON.stringify(deleted.body));
    assert.equal(server.registry.getByPlural("widgets", "example.test", "v1"), undefined);
    assert.equal((await store.list(resource, "default")).items.length, 0);

    const services = "/api/v1/namespaces/default/services";
    const service = { apiVersion: "v1", kind: "Service", metadata: { name: "web" },
      spec: { clusterIP: "10.96.0.20", ports: [{ port: 80 }] } };
    const servicePreview = await request("POST", services + "?dryRun=All", service);
    assert.equal(servicePreview.status, 201, JSON.stringify(servicePreview.body));
    assert.equal((await request("GET", services + "/web")).status, 404);
    const createdService = await request("POST", services, service);
    assert.equal(createdService.status, 201, JSON.stringify(createdService.body));
    const candidate = structuredClone(createdService.body);
    const ports = (candidate.spec as Record<string, unknown>).ports as Array<Record<string, unknown>>;
    ports[0]!.port = 81;

    const updatePreview = await request("PUT", services + "/web?dryRun=All", candidate);
    assert.equal(updatePreview.status, 200, JSON.stringify(updatePreview.body));
    assert.equal(((updatePreview.body.spec as Record<string, unknown>).ports as Array<Record<string, unknown>>)[0]?.port, 81);
    const unchanged = await request("GET", services + "/web");
    assert.equal(((unchanged.body.spec as Record<string, unknown>).ports as Array<Record<string, unknown>>)[0]?.port, 80);

    const updatedService = await request("PUT", services + "/web", candidate);
    assert.equal(updatedService.status, 200, JSON.stringify(updatedService.body));
    const stored = await request("GET", services + "/web");
    assert.equal(((stored.body.spec as Record<string, unknown>).ports as Array<Record<string, unknown>>)[0]?.port, 81);
  } finally { await server.close(); }
});
