import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

function server(node: KubernetesObject, options: { scheme?: string; port?: number } = {}) {
  return Object.assign(Object.create(KubeApiServer.prototype) as object, {
    registry: { getByPlural: () => ({}) },
    store: { async get() { return node; } },
    nodeStreamPreferredAddressTypes: ["ExternalIP", "InternalIP"],
    nodeStreamScheme: options.scheme ?? "http",
    nodeStreamPort: options.port,
  }) as unknown as {
    nodeStreamTarget(nodeName: string, targetSegments: string[], search: string): Promise<URL>;
  };
}

test("node stream target uses bracketed IPv6, uppercase kubelet ports and address fallbacks", async () => {
  const node: KubernetesObject = {
    apiVersion: "v1",
    kind: "Node",
    metadata: { name: "worker" },
    status: {
      addresses: [null, { type: "ExternalIP", address: 42 }, { type: "InternalIP", address: "[2001:db8::2]" }],
      daemonEndpoints: { kubeletEndpoint: { Port: 10_255 } },
    },
  };
  const target = await server(node).nodeStreamTarget("worker", ["exec", "default", "pod"], "?stdin=true");
  assert.equal(target.href, "http://[2001:db8::2]:10255/exec/default/pod?stdin=true");
});

test("invalid node stream URL configuration returns a ServiceUnavailable error", async () => {
  const node: KubernetesObject = {
    apiVersion: "v1", kind: "Node", metadata: { name: "worker" },
    status: { addresses: [{ type: "InternalIP", address: "192.0.2.7" }] },
  };
  await assert.rejects(server(node, { scheme: "not a scheme" }).nodeStreamTarget("worker", ["exec"], ""),
    /invalid streaming address/);
});
