import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { WebhookClient } from "../src/server/webhook-client.js";
import { MemoryObjectStore } from "../src/storage/memory-object-store.js";

test("webhook targets resolve ready Service endpoints with the Service TLS name", async () => {
  const registry = new ResourceRegistry();
  const services = registry.getByPlural("services");
  const slices = registry.getByPlural("endpointslices", "discovery.k8s.io", "v1");
  assert.ok(services && slices);
  const store = new MemoryObjectStore();
  await store.create(services, {
    apiVersion: "v1", kind: "Service", metadata: { name: "webhook", namespace: "system" },
    spec: { ports: [{ name: "https", port: 443, targetPort: "tls" }] },
  });
  await store.create(slices, {
    apiVersion: slices.apiVersion, kind: slices.kind,
    metadata: { name: "webhook-1", namespace: "system", labels: { "kubernetes.io/service-name": "webhook" } },
    ports: [{ name: "tls", port: 8443 }],
    endpoints: [{ addresses: ["10.0.0.1"], conditions: { ready: false } }, { addresses: ["10.0.0.2"], conditions: { ready: true } }],
  });
  const client = new WebhookClient(store, registry);
  const target = await client.target({ service: { name: "webhook", namespace: "system", path: "/review" } });
  assert.equal(target.hostname, "10.0.0.2");
  assert.equal(target.port, 8443);
  assert.equal(target.servername, "webhook.system.svc");
  assert.equal(target.path, "/review");
});

test("webhook URLs require HTTPS and reject embedded credentials", async () => {
  const client = new WebhookClient(new MemoryObjectStore(), new ResourceRegistry());
  await assert.rejects(client.target({ url: "http://example.com" }));
  await assert.rejects(client.target({ url: "https://user@example.com" }));
  await assert.rejects(client.target({ url: "https://example.com/?token=value" }));
  assert.equal((await client.target({ url: "https://example.com/review" })).path, "/review");
});
