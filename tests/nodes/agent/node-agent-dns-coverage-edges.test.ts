import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { NodeAgent } from "../../../src/node/node-agent.js";

type DnsProbe = { initializeClusterDns(signal: AbortSignal): Promise<void> };

function agent(service: KubernetesObject) {
  let configured: string[] | undefined;
  let listened = 0;
  const instance = Object.assign(Object.create(NodeAgent.prototype) as object, {
    configuredClusterDns: undefined,
    bundledDns: true,
    api: { async get() { return service; } },
    podRuntime: { configureClusterDns(addresses: string[]) { configured = addresses; } },
    clusterDns: { async listen() { listened++; }, async initializeServiceCache() {} },
  }) as unknown as DnsProbe;
  return { instance, configured: () => configured, listened: () => listened };
}

test("NodeAgent initializes bundled DNS from unique valid kube-dns addresses", async () => {
  const f = agent({ apiVersion: "v1", kind: "Service", metadata: { name: "kube-dns" }, spec: {
    clusterIP: "10.96.0.10", clusterIPs: ["10.96.0.10", "fd00::a", "None", "", "invalid"],
  } });
  await f.instance.initializeClusterDns(new AbortController().signal);
  assert.deepEqual(f.configured(), ["10.96.0.10", "fd00::a"]);
  assert.equal(f.listened(), 1);
});

test("NodeAgent rejects bundled DNS startup before kube-dns receives a ClusterIP", async () => {
  const f = agent({ apiVersion: "v1", kind: "Service", metadata: { name: "kube-dns" }, spec: {
    clusterIP: "None", clusterIPs: ["None", "invalid"],
  } });
  await assert.rejects(f.instance.initializeClusterDns(new AbortController().signal), /must have a ClusterIP/);
  assert.equal(f.configured(), undefined);
  assert.equal(f.listened(), 0);
});
