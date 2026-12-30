import assert from "node:assert/strict";
import { createServer } from "node:http";
import test from "node:test";
import { mockNodeInterfaces } from "../helpers/node-interfaces.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ClusterDnsServer } from "../../src/node/cluster-dns-server.js";
import { parseNodeKubeletConfiguration } from "../../src/node/node-allocatable.js";
import { NodeAgent } from "../../src/node/node-agent.js";
import { formPodDnsConfig } from "../../src/node/pod-dns-config.js";

test("kubelet DNS settings accept IPv4, IPv6 and empty values", () => {
  const config = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n";
  const parsed = parseNodeKubeletConfiguration(config +
    "clusterDomain: example.internal\nclusterDNS: [10.96.0.10, 'fd00::a']\nresolvConf: /etc/custom-resolv.conf\n");
  assert.equal(parsed.clusterDomain, "example.internal");
  assert.deepEqual(parsed.clusterDns, ["10.96.0.10", "fd00::a"]);
  assert.equal(parsed.resolvConf, "/etc/custom-resolv.conf");
  const empty = parseNodeKubeletConfiguration(config + "clusterDomain: ''\nclusterDNS: []\nresolvConf: ''\n");
  assert.equal(empty.clusterDomain, "");
  assert.deepEqual(empty.clusterDns, []);
  assert.equal(empty.resolvConf, "");
  for (const field of ["clusterDNS: [invalid]", "clusterDNS: 12", "clusterDomain: 12", "resolvConf: []"]) {
    assert.throws(() => parseNodeKubeletConfiguration(config + field), /clusterDNS|clusterDomain|resolvConf/);
  }
  const host = { servers: ["192.0.2.1"], searches: ["corp.example"], options: [] };
  assert.deepEqual(formPodDnsConfig({}, "default", "", ["10.96.0.10"], host).config,
    { servers: ["10.96.0.10"], searches: ["corp.example"], options: ["ndots:5"] });
});

test("external DNS keeps the Service cache without starting a DNS listener", {
  skip: process.platform !== "linux", timeout: 15_000,
}, async (context) => {
  mockNodeInterfaces(context);
  const service = (name: string): KubernetesObject => ({
    apiVersion: "v1", kind: "Service", metadata: { name, namespace: "default", resourceVersion: "1" },
    spec: { clusterIP: "10.96.0.1" },
  });
  const paths: string[] = [];
  const server = createServer((request, response) => {
    const url = new URL(request.url ?? "/", "http://localhost");
    paths.push(url.pathname);
    if (url.pathname !== "/api/v1/services") {
      response.writeHead(404).end();
      return;
    }
    if (url.searchParams.get("watch") === "true") {
      response.writeHead(200, { "content-type": "application/json" });
      response.write(JSON.stringify({ type: "ADDED", object: service("web") }) + "\n");
      return;
    }
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ apiVersion: "v1", kind: "ServiceList",
      metadata: { resourceVersion: "1" }, items: [service("kubernetes")] }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  context.after(async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  });
  const address = server.address();
  assert.ok(address !== null && typeof address !== "string");
  const agent = new NodeAgent({ nodeName: "worker", nodeIps: ["127.0.0.1"], apiEndpoint: `http://127.0.0.1:${address.port}`,
    apiToken: "test", runtimeEndpoint: "tcp://127.0.0.1:1", bundledDns: false,
    clusterDomain: "example.internal", clusterDns: ["10.96.0.10", "fd00::a"], resolvConf: "" });
  const internals = agent as unknown as {
    initializeClusterDns(signal: AbortSignal): Promise<void>;
    podRuntime: { clusterDnsIps: string[]; clusterDomain: string; resolvConf: string };
    clusterDns: ClusterDnsServer;
  };
  const stop = new AbortController();
  let watching: Promise<void> | undefined;
  try {
    await internals.initializeClusterDns(stop.signal);
    assert.deepEqual(internals.podRuntime.clusterDnsIps, ["10.96.0.10", "fd00::a"]);
    assert.equal(internals.podRuntime.clusterDomain, "example.internal");
    assert.equal(internals.podRuntime.resolvConf, "");
    assert.deepEqual(internals.clusterDns.serviceSnapshot().map((item) => item.metadata.name), ["kubernetes"]);
    watching = internals.clusterDns.runServiceCache(stop.signal);
    const deadline = Date.now() + 5_000;
    while (!internals.clusterDns.serviceSnapshot().some((item) => item.metadata.name === "web")) {
      if (Date.now() > deadline) assert.fail("Service watch did not update the cache");
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
    assert.ok(paths.every((path) => path === "/api/v1/services"));
  } finally {
    stop.abort();
    await watching;
    agent.close();
  }
});
