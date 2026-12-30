import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { ApiServiceProxy } from "../../../src/server/api-service-proxy.js";
import type { ObjectStore } from "../../../src/storage/object-store.js";

test("APIService target lookup handles malformed port collections and legacy endpoint values", async () => {
  const registry = new ResourceRegistry();
  let service: KubernetesObject = {
    apiVersion: "v1", kind: "Service", metadata: { name: "metrics", namespace: "monitoring" },
    spec: null as unknown as Record<string, unknown>,
  };
  let slices: KubernetesObject[] = [];
  let endpoints: KubernetesObject = { apiVersion: "v1", kind: "Endpoints", metadata: { name: "metrics", namespace: "monitoring" }, subsets: [
    { ports: "invalid", addresses: "invalid" },
    { ports: [{ name: "wrong", port: 9000 }, { name: "backend", port: "invalid" }],
      addresses: [{}, { ip: 7 }, { ip: "10.0.0.7" }] },
    { ports: [{ port: 9443 }], addresses: [{ ip: "10.0.0.8" }] },
  ] };
  const store = {
    async get(resource: { plural: string }) {
      if (resource.plural === "services") return service;
      if (resource.plural === "endpoints") return endpoints;
      return undefined;
    },
    async list() { return { revision: "1", items: slices }; },
  } as unknown as ObjectStore;
  const proxy = new ApiServiceProxy(store, registry);
  const apiService: KubernetesObject = {
    apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v1.metrics.example" },
    spec: { service: { name: "metrics", namespace: "monitoring", port: 443 } },
  };

  await assert.rejects(proxy.backendTarget(apiService), /backing Service port was not found/);

  service = { ...service, spec: { ports: [{ name: "https", port: 443, targetPort: "backend" }] } };
  slices = [{
    apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice", metadata: {
      name: "malformed", namespace: "monitoring", labels: { "kubernetes.io/service-name": "metrics" },
    }, ports: "invalid", endpoints: "invalid",
  }];

  const target = await proxy.backendTarget(apiService);
  assert.equal(target.hostname, "10.0.0.7");
  assert.equal(target.port, 443);

  service = { ...service, spec: { ports: [{ port: 443, targetPort: 9443 }] } };
  endpoints = { ...endpoints, subsets: [{ ports: [{ port: 9443 }], addresses: [{ ip: "10.0.0.8" }] }] };
  const numericTarget = await proxy.backendTarget(apiService);
  assert.equal(numericTarget.hostname, "10.0.0.8");
  assert.equal(numericTarget.port, 9443);
});
