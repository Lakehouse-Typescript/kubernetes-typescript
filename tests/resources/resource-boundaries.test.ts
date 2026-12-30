import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry, resourceUnknownFields, validateGenerateNameForCreate } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";

const registry = new ResourceRegistry();
function expectFields(action: () => unknown, expected: string[]) {
  let failure: unknown;
  try { action(); } catch (error) { failure = error; }
  assert.ok(failure instanceof ApiError);
  const fields = new Set(failure.details.causes?.map((cause) => cause.field));
  for (const field of expected) assert.ok(fields.has(field), field);
}

test("generated names follow each resource's naming rules", () => {
  const names = (plural: string, group: string, version: string, prefix: unknown, spec?: Record<string, unknown>) => {
    const resource = registry.getByPlural(plural, group, version)!;
    const object = { apiVersion: resource.apiVersion, kind: resource.kind,
      metadata: { generateName: prefix }, spec } as KubernetesObject;
    return () => validateGenerateNameForCreate(object, resource);
  };
  assert.doesNotThrow(names("namespaces", "", "v1", "team-"));
  expectFields(names("namespaces", "", "v1", "Team-"), ["metadata.generateName"]);
  assert.doesNotThrow(names("pods", "", "v1", "web-"));
  assert.doesNotThrow(names("pods", "", "v1", "x"));
  expectFields(names("pods", "", "v1", 123), ["metadata.generateName"]);
  assert.doesNotThrow(names("roles", "rbac.authorization.k8s.io", "v1", "reader-"));
  expectFields(names("roles", "rbac.authorization.k8s.io", "v1", "bad/name"), ["metadata.generateName"]);
  assert.doesNotThrow(names("leasecandidates", "coordination.k8s.io", "v1beta1", "candidate-"));
  expectFields(names("leasecandidates", "coordination.k8s.io", "v1beta1", "bad/name"), ["metadata.generateName"]);
  assert.doesNotThrow(names("clustertrustbundles", "certificates.k8s.io", "v1", "example.com:signer:bundle-",
    { signerName: "example.com/signer" }));
  expectFields(names("clustertrustbundles", "certificates.k8s.io", "v1", "wrong-", { signerName: "example.com/signer" }), ["metadata.generateName"]);
});

test("Pod create normalization accepts a generated name before the API assigns it", () => {
  const pods = registry.getByPlural("pods")!;
  const normalized = normalizeObject({
    metadata: { generateName: "worker-" },
    spec: { containers: [{ name: "app", image: "example/app" }] },
  }, pods, "default", { validateSchema: false });
  assert.equal(normalized.metadata.name, undefined);
  assert.equal(normalized.metadata.generateName, "worker-");
});

test("networking objects validate canonical addresses and dual-stack ranges", () => {
  const address = registry.getByPlural("ipaddresses", "networking.k8s.io", "v1")!;
  const range = registry.getByPlural("servicecidrs", "networking.k8s.io", "v1")!;
  const ip = (name: string, parentRef: unknown) => normalizeObject({ metadata: { name }, spec: { parentRef } }, address, undefined);
  const cidr = (cidrs: unknown) => normalizeObject({ metadata: { name: "ranges" }, spec: { cidrs } }, range, undefined);
  assert.doesNotThrow(() => ip("2001:db8::1", { resource: "services", namespace: "ns", name: "web" }));
  expectFields(() => ip("2001:0db8::1", { group: "BAD", resource: "bad/name", namespace: "..", name: "" }),
    ["metadata.name", "spec.parentRef.group", "spec.parentRef.resource", "spec.parentRef.namespace", "spec.parentRef.name"]);
  expectFields(() => ip("10.0.0.1", undefined), ["spec.parentRef"]);
  assert.doesNotThrow(() => cidr(["10.96.0.0/16", "fd00::/112"]));
  expectFields(() => cidr([]), ["spec.cidrs"]);
  expectFields(() => cidr(["10.0.0.0/8", "10.1.0.0/16"]), ["spec.cidrs"]);
  expectFields(() => cidr(["invalid"]), ["spec.cidrs[0]"]);
});

test("ephemeral container validation reports identity and forbidden settings", () => {
  const pods = registry.getByPlural("pods")!;
  const normalize = (ephemeralContainers: unknown) => normalizeObject({ metadata: { name: "web" },
    spec: { containers: [{ name: "app", image: "app" }], ephemeralContainers } }, pods, "ns");
  assert.doesNotThrow(() => normalize([{ name: "debug", image: "debug", targetContainerName: "app" }]));
  expectFields(() => normalize([{ name: "app", image: "", targetContainerName: "missing",
    ports: [{ containerPort: 80 }], resources: { limits: { cpu: "1" } }, lifecycle: {} }]), [
    "spec.ephemeralContainers[0].name", "spec.ephemeralContainers[0].image", "spec.ephemeralContainers[0].targetContainerName",
    "spec.ephemeralContainers[0].ports", "spec.ephemeralContainers[0].resources",
  ]);
  expectFields(() => normalize([null]), ["spec.ephemeralContainers[0].name"]);
});

test("schema discovery identifies unknown fields and lists served paths", () => {
  const config = registry.getByPlural("configmaps")!;
  const value: KubernetesObject = { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "config", unexpected: "x" },
    data: { key: "value" }, unexpected: true };
  assert.deepEqual(resourceUnknownFields(value, config).sort(), ["metadata.unexpected", "unexpected"]);
  assert.ok(registry.openApiV3GroupVersions().includes("api/v1"));
  assert.ok(registry.openApiV3GroupVersions().includes("apis/apps/v1"));
  assert.ok(registry.openApiV3BasePaths().includes("apis/apps"));
  assert.ok(registry.openApiV3BasePaths().includes("version"));
});
