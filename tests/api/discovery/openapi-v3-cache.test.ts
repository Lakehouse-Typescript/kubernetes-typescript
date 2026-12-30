import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { OpenApiV3Service } from "../../../src/api/openapi-v3.js";
import { ResourceRegistry } from "../../../src/api/resources.js";

test("discovery keeps hashes while document payloads are evicted", (t) => {
  const registry = new ResourceRegistry([]);
  const versions = ["v1", "v2", "v3", "v4"];
  const calls = new Map<string, number>();
  t.mock.method(registry, "openApiV3BasePaths", () => []);
  t.mock.method(registry, "openApiV3GroupVersions", () => versions.map((version) => "apis/example.test/" + version));
  t.mock.method(registry, "openApiV3", (_group: string, version: string) => {
    calls.set(version, (calls.get(version) ?? 0) + 1);
    const size = version === "v4" ? 5 * 1024 * 1024 : 2 * 1024 * 1024;
    return { version, data: "x".repeat(size) };
  });
  const service = new OpenApiV3Service(registry);
  const discovery = service.discovery();
  const paths = (JSON.parse(discovery.body) as { paths: Record<string, { serverRelativeURL: string }> }).paths;
  assert.deepEqual([...calls.values()], [1, 1, 1, 1]);

  const first = service.document("apis/example.test/v1");
  assert.ok(first);
  assert.equal(calls.get("v1"), 2);
  assert.equal(service.document("apis/example.test/v1"), first);
  assert.equal(first.hash, createHash("sha512").update(first.body).digest("hex").toUpperCase());
  assert.equal(paths["apis/example.test/v1"]?.serverRelativeURL, "/openapi/v3/apis/example.test/v1?hash=" + first.hash);

  service.document("apis/example.test/v2");
  service.document("apis/example.test/v3");
  const reloaded = service.document("apis/example.test/v1");
  assert.equal(calls.get("v1"), 3);
  assert.deepEqual(reloaded, first);

  service.document("apis/example.test/v4");
  service.document("apis/example.test/v4");
  assert.equal(calls.get("v4"), 3);
  assert.equal(service.discovery(), discovery);
});
