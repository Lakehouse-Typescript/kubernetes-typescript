import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultIngressClassAdmission } from "../../../src/cluster/default-ingress-class-admission.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";

type Ingress = KubernetesObject & { spec?: { ingressClassName?: string } };

test("default IngressClass selection uses precise timestamps and a stable name tie-break", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const classes = registry.getByPlural("ingressclasses", "networking.k8s.io", "v1")!;
  const ingresses = registry.getByPlural("ingresses", "networking.k8s.io", "v1")!;
  const createClass = (name: string, creationTimestamp?: unknown) => store.create(classes, {
    apiVersion: "networking.k8s.io/v1", kind: "IngressClass",
    metadata: { name, annotations: { "ingressclass.kubernetes.io/is-default-class": "true" },
      ...(creationTimestamp === undefined ? {} : { creationTimestamp: creationTimestamp as string }) },
    spec: { controller: "example.com/controller" },
  });
  try {
    await createClass("z-tie", "2024-01-01T00:00:00.000000001Z");
    await createClass("a-tie", "2024-01-01T00:00:00.000000001Z");
    await createClass("newest", "2024-01-01T00:00:00.000000002Z");
    await createClass("missing-time");
    await createClass("invalid-time", 123);
    await createClass("unparseable-time", "not-a-timestamp");

    const admission = new DefaultIngressClassAdmission(store, registry);
    const ingress: Ingress = { apiVersion: "networking.k8s.io/v1", kind: "Ingress",
      metadata: { name: "web", namespace: "default" }, spec: {} };
    await admission.mutateForCreate(ingresses, ingress);
    assert.equal(ingress.spec?.ingressClassName, "newest");

    await store.delete(classes, undefined, "newest");
    const tiedIngress: Ingress = { ...ingress, metadata: { ...ingress.metadata, name: "tied" }, spec: {} };
    await admission.mutateForCreate(ingresses, tiedIngress);
    assert.equal(tiedIngress.spec?.ingressClassName, "a-tie");
  } finally {
    await store.close();
  }
});

test("default IngressClass mutation handles explicit selectors, missing APIs and untrusted timestamps", async () => {
  const registry = new ResourceRegistry();
  const store = new MemoryObjectStore();
  const classes = registry.getByPlural("ingressclasses", "networking.k8s.io", "v1")!;
  const ingresses = registry.getByPlural("ingresses", "networking.k8s.io", "v1")!;
  try {
    await store.create(classes, { apiVersion: "networking.k8s.io/v1", kind: "IngressClass",
      metadata: { name: "default", annotations: { "ingressclass.kubernetes.io/is-default-class": "true" },
        creationTimestamp: "2024-01-01T00:00:00Z" }, spec: { controller: "example.com/controller" } });
    const admission = new DefaultIngressClassAdmission(store, registry);
    const noSpec: Ingress = { apiVersion: "networking.k8s.io/v1", kind: "Ingress", metadata: { name: "no-spec" } };
    await admission.mutateForCreate(ingresses, noSpec);
    assert.equal(noSpec.spec?.ingressClassName, "default");

    const explicit: Ingress = { ...noSpec, metadata: { name: "explicit" }, spec: { ingressClassName: "manual" } };
    await admission.mutateForCreate(ingresses, explicit);
    assert.equal(explicit.spec?.ingressClassName, "manual");
    const legacy: Ingress = { ...noSpec, metadata: { name: "legacy", annotations: { "kubernetes.io/ingress.class": undefined as unknown as string } }, spec: {} };
    await admission.mutateForCreate(ingresses, legacy);
    assert.equal(legacy.spec?.ingressClassName, undefined);

    const missingClassApi = new DefaultIngressClassAdmission(store, new ResourceRegistry([]));
    const missingClass: Ingress = { ...noSpec, metadata: { name: "missing-class-api" }, spec: {} };
    await missingClassApi.mutateForCreate(ingresses, missingClass);
    assert.equal(missingClass.spec?.ingressClassName, undefined);

    const configMaps = registry.getByPlural("configmaps")!;
    const wrongResource: Ingress = { ...noSpec, metadata: { name: "wrong-resource" }, spec: {} };
    await admission.mutateForCreate(configMaps, wrongResource);
    assert.equal(wrongResource.spec?.ingressClassName, undefined);

    const defaultClass = (name: string, creationTimestamp: string): KubernetesObject => ({
      apiVersion: "networking.k8s.io/v1", kind: "IngressClass",
      metadata: { name, creationTimestamp, annotations: { "ingressclass.kubernetes.io/is-default-class": "true" } },
      spec: { controller: "example.com/controller" },
    });
    const orderedStore = { list: async () => ({ revision: "1", items: [
      defaultClass("a-new", "2024-01-02T00:00:00Z"), defaultClass("z-old", "2024-01-01T00:00:00Z"),
    ] }) } as unknown as ObjectStore;
    const ordered: Ingress = { ...noSpec, metadata: { name: "ordered" }, spec: {} };
    await new DefaultIngressClassAdmission(orderedStore, registry).mutateForCreate(ingresses, ordered);
    assert.equal(ordered.spec?.ingressClassName, "a-new");

    const tiedStore = { list: async () => ({ revision: "1", items: [
      defaultClass("a-tied", "2024-01-01T00:00:00Z"), defaultClass("z-tied", "2024-01-01T00:00:00Z"),
    ] }) } as unknown as ObjectStore;
    const tied: Ingress = { ...noSpec, metadata: { name: "unordered-tie" }, spec: {} };
    await new DefaultIngressClassAdmission(tiedStore, registry).mutateForCreate(ingresses, tied);
    assert.equal(tied.spec?.ingressClassName, "a-tied");

    const reversedTieStore = { list: async () => ({ revision: "1", items: [
      defaultClass("z-reversed", "2024-01-01T00:00:00Z"), defaultClass("a-reversed", "2024-01-01T00:00:00Z"),
    ] }) } as unknown as ObjectStore;
    const reversedTie: Ingress = { ...noSpec, metadata: { name: "reversed-tie" }, spec: {} };
    await new DefaultIngressClassAdmission(reversedTieStore, registry).mutateForCreate(ingresses, reversedTie);
    assert.equal(reversedTie.spec?.ingressClassName, "a-reversed");

    const duplicateStore = { list: async () => ({ revision: "1", items: [
      defaultClass("same", "2024-01-01T00:00:00Z"), defaultClass("same", "2024-01-01T00:00:00Z"),
    ] }) } as unknown as ObjectStore;
    const duplicate: Ingress = { ...noSpec, metadata: { name: "duplicate" }, spec: {} };
    await new DefaultIngressClassAdmission(duplicateStore, registry).mutateForCreate(ingresses, duplicate);
    assert.equal(duplicate.spec?.ingressClassName, "same");
  } finally {
    await store.close();
  }
});
