import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import type { CsiNodePluginManager } from "../../src/node/csi-node-plugins.js";
import type { KubernetesApiClient } from "../../src/node/kubernetes-api-client.js";
import { PodVolumeManager } from "../../src/node/pod-volume-manager.js";
import { serviceEnvironment } from "../../src/node/service-environment.js";

function service(namespace: string, name: string, clusterIP: string, ports: unknown[]): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { namespace, name }, spec: { clusterIP, ports } };
}

test("Service links include the API server, named ports and IPv6 addresses", async () => {
  const services = [
    service("default", "kubernetes", "10.96.0.1", [{ name: "https", port: 443 }]),
    service("app", "web-api", "fd00::10", [{ name: "http", port: 80 }, { name: "dns-udp", port: 53, protocol: "UDP" }]),
    service("app", "headless", "None", [{ port: 80 }]),
    service("other", "hidden", "10.96.0.9", [{ port: 80 }]),
  ];
  const links = serviceEnvironment(services, "app", true);
  assert.equal(links.get("KUBERNETES_SERVICE_HOST"), "10.96.0.1");
  assert.equal(links.get("KUBERNETES_SERVICE_PORT_HTTPS"), "443");
  assert.equal(links.get("WEB_API_SERVICE_HOST"), "fd00::10");
  assert.equal(links.get("WEB_API_PORT"), "tcp://[fd00::10]:80");
  assert.equal(links.get("WEB_API_SERVICE_PORT_DNS_UDP"), "53");
  assert.equal(links.get("WEB_API_PORT_53_UDP_PROTO"), "udp");
  assert.equal(links.get("WEB_API_PORT_53_UDP_ADDR"), "fd00::10");
  assert.equal(links.has("HEADLESS_SERVICE_HOST"), false);
  assert.equal(links.has("HIDDEN_SERVICE_HOST"), false);
  const disabled = serviceEnvironment(services, "app", false);
  assert.equal(disabled.get("KUBERNETES_SERVICE_HOST"), "10.96.0.1");
  assert.equal(disabled.has("WEB_API_SERVICE_HOST"), false);

  const root = await mkdtemp(join(tmpdir(), "service-env-"));
  const manager = new PodVolumeManager({} as KubernetesApiClient, root, {} as CsiNodePluginManager, "node", false, () => services);
  const container = { name: "app", image: "app", env: [
    { name: "URL", value: "https://$(KUBERNETES_SERVICE_HOST):$(KUBERNETES_SERVICE_PORT)" },
    { name: "WEB_API_SERVICE_HOST", value: "override" },
    { name: "COPY", value: "$(WEB_API_SERVICE_HOST)" },
  ] };
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { uid: "uid", namespace: "app" }, spec: { containers: [container] } };
  try {
    const prepared = await manager.prepare(pod);
    const settings = await manager.containerSettings(container, prepared);
    const env = new Map(settings.envs.map(({ key, value }) => [key, value!.toString()]));
    assert.equal(env.get("URL"), "https://10.96.0.1:443");
    assert.equal(env.get("WEB_API_SERVICE_HOST"), "override");
    assert.equal(env.get("COPY"), "override");
    assert.equal(env.get("KUBERNETES_SERVICE_HOST"), "10.96.0.1");
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("Service links skip malformed service specs and port values", () => {
  const malformed: KubernetesObject = { apiVersion: "v1", kind: "Service", metadata: { namespace: "app", name: "broken" }, spec: "invalid" as unknown as Record<string, unknown> };
  const invalidPorts = service("app", "bad-port", "192.0.2.20", [{ port: "80" }, { port: 0 }, { port: 70_000 }]);
  const links = serviceEnvironment([malformed, invalidPorts], "app", true);
  assert.equal(links.has("BROKEN_SERVICE_HOST"), false);
  assert.equal(links.get("BAD_PORT_SERVICE_HOST"), "192.0.2.20");
  assert.equal(links.get("BAD_PORT_SERVICE_PORT"), "80");
  assert.equal(links.has("BAD_PORT_PORT"), false);
});
