import assert from "node:assert/strict";
import test from "node:test";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";

test("subdomain names follow Kubernetes length rules and label names remain bounded", () => {
  const registry = new ResourceRegistry();
  const pod = registry.getByPlural("pods")!, namespace = registry.getByPlural("namespaces")!;
  const service = registry.getByPlural("services")!;
  const name = "termination-message-container" + "a".repeat(36);
  const manifest = { metadata: { name }, spec: { containers: [{ name: "app", image: "app" }] } };
  assert.equal(normalizeObject(manifest, pod, "ns").metadata.name, name);
  assert.throws(() => normalizeObject({ ...manifest, metadata: { name: "a".repeat(254) } }, pod, "ns"), /invalid/);
  assert.throws(() => normalizeObject({ ...manifest, metadata: { name: "a..b" } }, pod, "ns"), /invalid/);
  for (const resource of [namespace, service]) {
    assert.throws(() => normalizeObject({ metadata: { name } }, resource, resource.namespaced ? "ns" : undefined), /invalid/);
    assert.throws(() => normalizeObject({ metadata: { name: "a.b" } }, resource, resource.namespaced ? "ns" : undefined), /invalid/);
    assert.equal(normalizeObject({ metadata: { name: "123-app" }, ...(resource === service ? { spec: { ports: [{ port: 80 }] } } : {}) }, resource,
      resource.namespaced ? "ns" : undefined).metadata.name, "123-app");
  }
});
