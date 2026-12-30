import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("create preparation normalizes missing metadata and preserves IPAddress identity names", () => {
  const registry = new ResourceRegistry();
  const addresses = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1");
  assert.ok(addresses);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const internal = server as unknown as {
    prepareForCreate: (value: unknown, resource: typeof addresses, namespace: string | undefined,
      fieldValidation: "Ignore" | "Warn" | "Strict", warnings: string[]) => KubernetesObject;
  };

  assert.throws(() => internal.prepareForCreate(null, addresses, undefined, "Ignore", []), (error: unknown) =>
    error instanceof ApiError && error.reason === "BadRequest");

  assert.throws(() => internal.prepareForCreate({ apiVersion: "networking.k8s.io/v1", kind: "IPAddress",
    spec: { parentRef: { resource: "services", namespace: "default", name: "example" } } },
  addresses, undefined, "Ignore", []), (error: unknown) => error instanceof ApiError);

  const generated = internal.prepareForCreate({ apiVersion: "networking.k8s.io/v1", kind: "IPAddress",
    metadata: { generateName: "192.0.2.23" },
    spec: { parentRef: { resource: "services", namespace: "default", name: "example" } } }, addresses, undefined, "Ignore", []);
  assert.equal(generated.metadata.name, "192.0.2.23");
});

test("CRD creation rejects definitions without a storage version", () => {
  const registry = new ResourceRegistry();
  const definitions = registry.getByPlural("customresourcedefinitions", "apiextensions.k8s.io", "v1");
  assert.ok(definitions);
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  const internal = server as unknown as {
    prepareForCreate: (value: unknown, resource: typeof definitions, namespace: string | undefined,
      fieldValidation: "Ignore" | "Warn" | "Strict", warnings: string[]) => KubernetesObject;
  };

  assert.throws(() => internal.prepareForCreate({
    apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition",
    metadata: { name: "widgets.example.com" },
    spec: { group: "example.com", scope: "Namespaced", names: { plural: "widgets", singular: "widget", kind: "Widget" },
      versions: [{ name: "v1", served: true, storage: false, schema: { openAPIV3Schema: { type: "object" } } }] },
  }, definitions, undefined, "Ignore", []), (error: unknown) => error instanceof ApiError && error.reason === "Invalid");
});
