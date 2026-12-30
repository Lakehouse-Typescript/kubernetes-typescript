import assert from "node:assert/strict";
import test from "node:test";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("built-in scales support unconditional updates and strategic patches", { timeout: 15_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}`;
  const collection = "/apis/apps/v1/namespaces/default/deployments";
  const scale = collection + "/web/scale";
  const request = async (path: string, method = "GET", body?: unknown, contentType = "application/json") =>
    fetch(base + path, { method, headers: { authorization: "Bearer test", "content-type": contentType },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
  try {
    const created = await request(collection, "POST", { apiVersion: "apps/v1", kind: "Deployment",
      metadata: { name: "web" }, spec: { replicas: 1, selector: { matchExpressions: [
        { key: "zone", operator: "In", values: ["west", "east"] },
        { key: "environment", operator: "NotIn", values: ["development", "test"] },
        { key: "release", operator: "Exists" },
        { key: "deprecated", operator: "DoesNotExist" },
      ] }, template: { metadata: { labels: { zone: "east", environment: "production", release: "stable" } },
        spec: { containers: [{ name: "web", image: "example" }] } } } });
    assert.equal(created.status, 201, await created.clone().text());
    const original = await (await request(scale)).json() as { metadata: { resourceVersion: string }; spec: { replicas: number } };
    assert.equal(((await request(scale)).status), 200);
    assert.equal(((await (await request(scale)).json()) as { status: { selector: string } }).status.selector,
      "!deprecated,environment notin (development,test),release,zone in (east,west)");
    assert.equal((await request(scale, "HEAD")).status, 200);
    assert.equal((await request(scale, "DELETE")).status, 405);
    const unconditional = structuredClone(original);
    unconditional.metadata.resourceVersion = "";
    unconditional.spec.replicas = 2;
    const updated = await request(scale, "PUT", unconditional);
    assert.equal(updated.status, 200, await updated.clone().text());
    assert.equal((await request(scale, "PUT", original)).status, 409);
    const patched = await request(scale, "PATCH", { spec: { replicas: 3 } }, "application/strategic-merge-patch+json");
    assert.equal(patched.status, 200, await patched.clone().text());
    assert.equal(((await patched.json()) as { spec: { replicas: number } }).spec.replicas, 3);
    const preview = await request(scale + "?dryRun=All", "PATCH", { spec: { replicas: 4 } }, "application/merge-patch+json");
    assert.equal(preview.status, 200, await preview.clone().text());
    assert.equal(((await preview.json()) as { spec: { replicas: number } }).spec.replicas, 4);
    assert.equal(((await (await request(scale)).json()) as { spec: { replicas: number } }).spec.replicas, 3);
    for (const [patch, expected] of [
      [{ apiVersion: "apps/v1" }, 400],
      [{ kind: "Deployment" }, 400],
      [{ metadata: { name: "other" } }, 400],
      [{ metadata: { namespace: "other" } }, 400],
      [{ metadata: { uid: "different" } }, 409],
      [{ spec: { replicas: -1 } }, 422],
    ] as const) {
      const response = await request(scale, "PATCH", patch, "application/merge-patch+json");
      assert.equal(response.status, expected, await response.clone().text());
    }
    const unchanged = await (await request(scale)).json() as { spec: { replicas: number } };
    assert.equal(unchanged.spec.replicas, 3);
  } finally {
    await server.close();
  }
});

test("PUT follows each resource's update strategy", { timeout: 15_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const request = (path: string, method: string, body: unknown) => fetch(`http://127.0.0.1:${port}${path}`, {
    method, headers: { authorization: "Bearer test", "content-type": "application/json" }, body: JSON.stringify(body),
  });
  try {
    const maps = "/api/v1/namespaces/default/configmaps";
    const map = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings", resourceVersion: "" }, data: { key: "one" } };
    assert.equal((await request(maps, "POST", map)).status, 201);
    map.data.key = "two";
    const updated = await request(maps + "/settings", "PUT", map);
    assert.equal(updated.status, 200, await updated.clone().text());
    const leases = "/apis/coordination.k8s.io/v1/namespaces/default/leases";
    const lease = { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: "lock" }, spec: { holderIdentity: "one" } };
    assert.equal((await request(leases, "POST", lease)).status, 201);
    assert.equal((await request(leases + "/lock", "PUT", lease)).status, 422);
  } finally {
    await server.close();
  }
});

test("custom resource scales use configured paths and preserve parent fields", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const request = (path: string, method = "GET", body?: unknown, contentType = "application/json") =>
    fetch(`http://127.0.0.1:${port}${path}`, { method, headers: { authorization: "Bearer test", "content-type": contentType },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
  const crds = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
  const collection = "/apis/example.com/v1/namespaces/default/widgets";
  const widget = collection + "/web", scale = widget + "/scale";
  try {
    const definition = { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
      metadata: { name: "widgets.example.com" }, spec: { group: "example.com", scope: "Namespaced",
        names: { plural: "widgets", kind: "Widget" }, versions: [{ name: "v1", served: true, storage: true,
          subresources: { status: {}, scale: { specReplicasPath: ".spec.capacity.desired",
            statusReplicasPath: ".status.capacity.current", labelSelectorPath: ".status.selector" } },
          schema: { openAPIV3Schema: { type: "object", properties: {
            spec: { type: "object", properties: { capacity: { type: "object", properties: { desired: { type: "integer" } } },
              note: { type: "string" } } },
            status: { type: "object", properties: { capacity: { type: "object", properties: { current: { type: "integer" } } },
              selector: { type: "string" } } },
          } } } }] } };
    const createdDefinition = await request(crds, "POST", definition);
    assert.equal(createdDefinition.status, 201, await createdDefinition.clone().text());
    const created = await request(collection, "POST", { apiVersion: "example.com/v1", kind: "Widget",
      metadata: { name: "web", namespace: "default" }, spec: { capacity: { desired: 2 }, note: "keep" } });
    assert.equal(created.status, 201, await created.clone().text());
    const status = await request(widget + "/status", "PATCH", { status: { capacity: { current: 1 }, selector: "app=web" } },
      "application/merge-patch+json");
    assert.equal(status.status, 200, await status.clone().text());
    const original = await (await request(scale)).json() as { apiVersion: string; kind: string; metadata: { resourceVersion: string };
      spec: { replicas: number }; status: { replicas: number; selector: string } };
    assert.equal(original.apiVersion, "autoscaling/v1");
    assert.equal(original.kind, "Scale");
    assert.deepEqual(original.spec, { replicas: 2 });
    assert.deepEqual(original.status, { replicas: 1, selector: "app=web" });
    const patched = await request(scale, "PATCH", [{ op: "replace", path: "/spec/replicas", value: 4 }], "application/json-patch+json");
    assert.equal(patched.status, 200, await patched.clone().text());
    const parent = await (await request(widget)).json() as { spec: { capacity: { desired: number }; note: string } };
    assert.deepEqual(parent.spec, { capacity: { desired: 4 }, note: "keep" });
    assert.equal((await request(scale, "PUT", original)).status, 409);
    assert.equal((await request(scale, "PATCH", { spec: { replicas: -1 } }, "application/merge-patch+json")).status, 422);
    assert.equal((await request(scale + "?watch=true")).status, 400);
    assert.equal((await request(scale, "PATCH", { spec: { replicas: 3 } }, "application/strategic-merge-patch+json")).status, 415);
    assert.equal(((await (await request(scale)).json()) as { spec: { replicas: number } }).spec.replicas, 4);
  } finally { await server.close(); }
});
