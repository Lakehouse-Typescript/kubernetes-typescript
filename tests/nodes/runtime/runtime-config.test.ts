import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { RuntimeApiConfig } from "../../../src/api/runtime-config.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("runtime API selection validates keys and applies specific overrides", () => {
  const catalog = new ResourceRegistry();
  const config = new RuntimeApiConfig("api/all=false,api/ga=true,apps/v1=false,apps/v1/deployments=true,v1/pods=false", catalog.list());
  assert.equal(config.enabled(catalog.getByPlural("deployments", "apps", "v1")!), true);
  assert.equal(config.enabled(catalog.getByPlural("statefulsets", "apps", "v1")!), false);
  assert.equal(config.enabled(catalog.getByPlural("pods")!), false);
  assert.equal(config.enabled(catalog.getByPlural("services")!), true);
  assert.equal(config.enabled(catalog.getByPlural("resourceclaims", "resource.k8s.io", "v1beta1")!), false);
  assert.throws(() => new RuntimeApiConfig("api/all=false", catalog.list()), /requires/);
  assert.throws(() => new RuntimeApiConfig("apps/v99=true", catalog.list()), /unknown/);
  assert.throws(() => new RuntimeApiConfig("apps/v1=maybe", catalog.list()), /invalid/);
  const defaults = new RuntimeApiConfig(undefined, catalog.list());
  assert.equal(defaults.emulationVersion, "1.37");
  assert.equal(new RuntimeApiConfig(undefined, catalog.list(), { emulationVersion: "1.36" }).emulationVersion, "1.36");
  assert.equal(defaults.enabled(catalog.getByPlural("resourceclaims", "resource.k8s.io", "v1")!), true);
  assert.equal(defaults.enabled(catalog.getByPlural("resourceclaims", "resource.k8s.io", "v1beta1")!), false);
  assert.equal(defaults.enabled(catalog.getByPlural("leasecandidates", "coordination.k8s.io", "v1alpha2")!), false);
});

test("runtime API selection controls routes, discovery and OpenAPI", { timeout: 30_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token",
    runtimeConfig: "api/all=false,api/v1/pods=true,apps/v1/deployments=true,apiextensions.k8s.io/v1=true" });
  try {
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const base = `http://127.0.0.1:${native.address().port}`;
    const request = (path: string, init?: RequestInit) => fetch(base + path, {
      ...init, headers: { authorization: "Bearer admin-token", ...init?.headers },
    });
    assert.equal((await request("/api/v1/pods")).status, 200);
    assert.equal((await request("/api/v1/configmaps")).status, 404);
    assert.equal((await request("/apis/apps/v1/deployments")).status, 200);
    assert.equal((await request("/apis/apps/v1/statefulsets")).status, 404);
    assert.equal((await request("/apis/resource.k8s.io/v1/resourceclaims")).status, 404);
    const core = await (await request("/api/v1")).json() as { resources: Array<{ name: string }> };
    assert.ok(core.resources.some((resource) => resource.name === "pods"));
    assert.ok(core.resources.every((resource) => resource.name === "pods" || resource.name.startsWith("pods/")));
    const groups = await (await request("/apis")).json() as { groups: Array<{ name: string }> };
    assert.deepEqual(groups.groups.map((group) => group.name).sort(), ["apiextensions.k8s.io", "apps"]);
    const openApi = await (await request("/openapi/v3/apis/apps/v1")).json() as { paths: Record<string, unknown> };
    assert.ok(Object.keys(openApi.paths).some((path) => path.includes("deployments")));
    assert.ok(Object.keys(openApi.paths).every((path) => !path.includes("statefulsets")));
    const openApiV2 = await (await request("/openapi/v2")).json() as { paths: Record<string, unknown> };
    assert.ok(Object.keys(openApiV2.paths).some((path) => path.startsWith("/apis/apps/v1/") && path.includes("deployments")));
    assert.ok(Object.keys(openApiV2.paths).every((path) => !path.startsWith("/apis/apps/v1/") || !path.includes("statefulsets")));
    const crd = await request("/apis/apiextensions.k8s.io/v1/customresourcedefinitions", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({
        apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name: "widgets.example.com" },
        spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", singular: "widget", kind: "Widget" },
          versions: [{ name: "v1", served: true, storage: true, schema: { openAPIV3Schema: { type: "object" } } }] },
      }),
    });
    assert.equal(crd.status, 201, await crd.text());
    assert.equal((await request("/apis/example.com/v1/namespaces/default/widgets")).status, 200);
    assert.ok(server.registry.getByPlural("configmaps"), "the internal storage catalog remains available");
  } finally { await server.close(); }
});

test("runtime API selection keeps feature gates authoritative and handles legacy versions", async () => {
  const catalog = new ResourceRegistry();
  const legacy = new RuntimeApiConfig("api/legacy=false", catalog.list());
  assert.equal(legacy.enabled(catalog.getByPlural("resourceclaims", "resource.k8s.io", "v1beta1")!), false);
  assert.equal(legacy.enabled(catalog.getByPlural("resourceclaims", "resource.k8s.io", "v1")!), true);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token",
    runtimeConfig: "api/all=false,apps/v1=true,scheduling.k8s.io/v1beta1/podgroups=true" });
  try {
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const request = (path: string) => fetch(`http://127.0.0.1:${native.address().port}${path}`, {
      headers: { authorization: "Bearer admin-token" },
    });
    assert.equal((await request("/api/v1")).status, 404);
    assert.equal((await request("/apis/scheduling.k8s.io/v1beta1/podgroups")).status, 404);
    const core = await (await request("/api")).json() as { versions: string[] };
    assert.deepEqual(core.versions, []);
  } finally { await server.close(); }
});
