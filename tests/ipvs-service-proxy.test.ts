import assert from "node:assert/strict";
import test from "node:test";
import { buildIpvsPlan } from "../src/node/ipvs-service-proxy.js";

test("IPVS leaves services assigned to another proxy unprogrammed", () => {
  const service = { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "default" },
    spec: { clusterIP: "10.96.0.10", ports: [{ name: "http", port: 80 }] } };
  const slice = { apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
    metadata: { name: "web-1", namespace: "default", labels: { "kubernetes.io/service-name": "web" } },
    ports: [{ name: "http", port: 8080 }], endpoints: [{ addresses: ["10.244.0.2"] }] };
  const plan = () => buildIpvsPlan([service], [slice], "worker", undefined, [], [], "rr");
  assert.equal(plan().services.size, 1);
  service.metadata = { ...service.metadata, labels: { "service.kubernetes.io/service-proxy-name": "other" } };
  assert.equal(plan().services.size, 0);
});
