import assert from "node:assert/strict";
import test from "node:test";
import { normalizeObject, openApiSchemaAtPath, ResourceRegistry } from "../../src/api/resources.js";
import { openApiV3SchemaAtPath } from "../../src/api/openapi-v3.js";
import { ServedResourceRegistry } from "../../src/api/served-resource-registry.js";
import { RuntimeApiConfig } from "../../src/api/runtime-config.js";
import { parseEmulationVersion } from "../../src/config/effective-version.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

test("emulated lifecycle validates versions and explicit future resources", () => {
  const catalog = new ResourceRegistry().list();
  assert.equal(parseEmulationVersion(undefined), "1.37");
  assert.throws(() => parseEmulationVersion("1.35"), /emulation version/);
  assert.throws(() => new RuntimeApiConfig(undefined, catalog, { runtimeConfigEmulationForwardCompatible: true }),
    /requires an earlier emulation version/);
  const future = "resource.k8s.io/v1/devicetaintrules=true";
  assert.throws(() => new RuntimeApiConfig(future, catalog, { emulationVersion: "1.36" }), /introduced after/);
  assert.throws(() => new RuntimeApiConfig("storagemigration.k8s.io/v1=true", catalog, { emulationVersion: "1.36" }), /introduced after/);
  const config = new RuntimeApiConfig(future, catalog, { emulationVersion: "1.36", runtimeConfigEmulationForwardCompatible: true });
  const resource = catalog.find((entry) => entry.group === "resource.k8s.io" && entry.version === "v1" && entry.kind === "DeviceTaintRule")!;
  assert.equal(config.enabled(resource), true);
  assert.equal(new RuntimeApiConfig("api/all=true", catalog, {
    emulationVersion: "1.36", runtimeConfigEmulationForwardCompatible: true,
  }).enabled(resource), false);
});

test("emulated version controls discovery and deprecation warnings", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token", emulationVersion: "1.36", clusterTrustBundle: true,
    runtimeConfig: "certificates.k8s.io/v1beta1=true" });
  try {
    await server.listen();
    const native = (server as unknown as { server: { address(): { port: number } } }).server;
    const request = (path: string) => fetch(`http://127.0.0.1:${native.address().port}${path}`, {
      headers: { authorization: "Bearer admin-token" },
    });
    const stable = await (await request("/apis/certificates.k8s.io/v1")).json() as { resources: Array<{ name: string }> };
    assert.ok(stable.resources.some((entry) => entry.name === "certificatesigningrequests"));
    assert.ok(stable.resources.every((entry) => !entry.name.startsWith("clustertrustbundles") && !entry.name.startsWith("podcertificaterequests")));
    assert.equal((await request("/apis/certificates.k8s.io/v1/clustertrustbundles")).status, 404);
    const beta = await request("/apis/certificates.k8s.io/v1beta1/clustertrustbundles");
    assert.equal(beta.status, 200);
    assert.equal(beta.headers.get("warning"), null);
    await beta.text();
    const openApi = await (await request("/openapi/v3/apis/certificates.k8s.io/v1")).json() as { paths: Record<string, unknown> };
    assert.ok(Object.keys(openApi.paths).every((path) => !path.includes("clustertrustbundles") && !path.includes("podcertificaterequests")));
  } finally { await server.close(); }
});

test("emulated field schemas control validation and both OpenAPI versions", () => {
  const catalog = new ResourceRegistry();
  const served = new ServedResourceRegistry(catalog, new RuntimeApiConfig(undefined, catalog.list(), { emulationVersion: "1.36" }));
  const oldPod = served.getByPlural("pods")!;
  const currentPod = catalog.getByPlural("pods")!;
  const field = ["spec", "evictionResponders"];
  assert.equal(openApiSchemaAtPath(oldPod, field), undefined);
  assert.equal(openApiV3SchemaAtPath(oldPod, field), undefined);
  assert.ok(openApiSchemaAtPath(currentPod, field));
  assert.ok(openApiV3SchemaAtPath(currentPod, field));
  const pod = { metadata: { name: "example" }, spec: { containers: [{ name: "app", image: "example" }], evictionResponders: [] } };
  assert.throws(() => normalizeObject(pod, oldPod, "default", { fieldValidation: "Strict" }), /evictionResponders/);
  assert.doesNotThrow(() => normalizeObject(pod, currentPod, "default", { fieldValidation: "Strict" }));
  const v2 = served.openApiV2() as { definitions: Record<string, { properties: Record<string, unknown> }> };
  const v3 = served.openApiV3("", "v1") as { components: { schemas: Record<string, { properties: Record<string, unknown> }> } };
  assert.equal(v2.definitions["io.k8s.api.core.v1.PodSpec"]!.properties.evictionResponders, undefined);
  assert.equal(v3.components.schemas["io.k8s.api.core.v1.PodSpec"]!.properties.evictionResponders, undefined);
  assert.equal(served.openApiV3("missing.example", "v1"), undefined);
});

test("explicit future APIs retain their paths and schemas during emulation", () => {
  const catalog = new ResourceRegistry();
  const config = new RuntimeApiConfig("resource.k8s.io/v1/devicetaintrules=true", catalog.list(), {
    emulationVersion: "1.36", runtimeConfigEmulationForwardCompatible: true,
  });
  const served = new ServedResourceRegistry(catalog, config);
  const resource = served.getByPlural("devicetaintrules", "resource.k8s.io", "v1")!;
  assert.equal(resource.schemaVersion, "1.37");
  assert.ok(openApiV3SchemaAtPath(resource, ["spec"]));
  const path = "/apis/resource.k8s.io/v1/devicetaintrules";
  const v2 = served.openApiV2() as { paths: Record<string, unknown>; definitions: Record<string, unknown> };
  const v3 = served.openApiV3("resource.k8s.io", "v1") as { paths: Record<string, unknown>; components: { schemas: Record<string, unknown> } };
  assert.ok(v2.paths[path]);
  assert.ok(v3.paths[path]);
  assert.ok(v2.definitions[resource.schemaName!]);
  assert.ok(v3.components.schemas[resource.schemaName!]);
});
