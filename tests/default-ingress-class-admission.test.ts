import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { DefaultIngressClassAdmission } from "../src/cluster/default-ingress-class-admission.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("default IngressClass selection uses precise timestamps and a stable name tie-break", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const classes = registry.getByPlural("ingressclasses", "networking.k8s.io", "v1")!;
  const ingresses = registry.getByPlural("ingresses", "networking.k8s.io", "v1")!;
  const createClass = (name: string, creationTimestamp?: unknown) => store.create(classes, {
    apiVersion: "networking.k8s.io/v1", kind: "IngressClass",
    metadata: { name, annotations: { "ingressclass.kubernetes.io/is-default-class": "true" },
      ...(creationTimestamp === undefined ? {} : { creationTimestamp }) },
    spec: { controller: "example.com/controller" },
  });
  try {
    await createClass("z-tie", "2024-01-01T00:00:00.000000001Z");
    await createClass("a-tie", "2024-01-01T00:00:00.000000001Z");
    await createClass("newest", "2024-01-01T00:00:00.000000002Z");
    await createClass("missing-time");
    await createClass("invalid-time", 123);

    const admission = new DefaultIngressClassAdmission(store, registry);
    const ingress = { apiVersion: "networking.k8s.io/v1", kind: "Ingress",
      metadata: { name: "web", namespace: "default" }, spec: {} };
    await admission.mutateForCreate(ingresses, ingress);
    assert.equal(ingress.spec.ingressClassName, "newest");

    await store.delete(classes, undefined, "newest");
    const tiedIngress = { ...ingress, metadata: { ...ingress.metadata, name: "tied" }, spec: {} };
    await admission.mutateForCreate(ingresses, tiedIngress);
    assert.equal(tiedIngress.spec.ingressClassName, "a-tie");
  } finally {
    await store.close();
  }
});
