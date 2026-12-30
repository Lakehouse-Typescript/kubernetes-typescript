import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import { RuntimeApiConfig } from "../../../src/api/runtime-config.js";
import { ServedResourceRegistry } from "../../../src/api/served-resource-registry.js";

test("served API documents remove individually disabled resource paths", () => {
  const catalog = new ResourceRegistry();
  const config = new RuntimeApiConfig("api/v1/events=false", catalog.list());
  const served = new ServedResourceRegistry(catalog, config);
  const document = served.openApiV2() as { paths: Record<string, unknown> };
  assert.equal(document.paths["/api/v1/events"], undefined);
});

test("served API filtering preserves documents without a paths object", () => {
  const catalog = new ResourceRegistry();
  Object.defineProperty(catalog, "openApiV2", { value: () => ({ paths: "invalid" }) });
  const served = new ServedResourceRegistry(catalog, new RuntimeApiConfig(undefined, catalog.list()));
  assert.deepEqual(served.openApiV2(), { paths: "invalid" });
});
