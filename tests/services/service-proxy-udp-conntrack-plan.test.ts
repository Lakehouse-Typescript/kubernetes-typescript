import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { mockNodeInterfaces } from "../helpers/node-interfaces.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubernetesServiceProxy, type KubernetesServiceProxyOptions } from "../../src/node/service-proxy.js";

interface Snapshot {
  services: KubernetesObject[];
  endpointSlices: KubernetesObject[];
  nodeAddresses: string[];
}

test("UDP service proxy plans node addresses and skips identical conntrack plans", async (context) => {
  mockNodeInterfaces(context);
  const directory = await mkdtemp(join(tmpdir(), "service-proxy-udp-plan-"));
  const bridge = join(directory, "bridge");
  const requests = join(directory, "requests.log");
  const script = `#!${process.execPath}
import { appendFileSync } from "node:fs";
let pending = "";
const delimiter = String.fromCharCode(10);
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk) => {
  pending += chunk;
  let newline = pending.indexOf(delimiter);
  while (newline >= 0) {
    pending = pending.slice(newline + 1);
    appendFileSync(${JSON.stringify(requests)}, "request" + delimiter);
    process.stdout.write(JSON.stringify({ done: true }) + delimiter);
    newline = pending.indexOf(delimiter);
  }
});
`;
  const snapshot: Snapshot = {
    services: [
      {
        apiVersion: "v1", kind: "Service", metadata: { name: "dns", namespace: "default" },
        spec: { type: "NodePort", clusterIP: "10.96.0.10", clusterIPs: ["10.96.0.10", "fd00::10"],
          ports: [{ name: "dns", protocol: "UDP", port: 53, nodePort: 30053 }] },
      },
      { apiVersion: "v1", kind: "Service", metadata: { name: "external", namespace: "default" },
        spec: { type: "ExternalName", externalName: "example.test", ports: [{ port: 53, protocol: "UDP" }] } },
      { apiVersion: "v1", kind: "Service", metadata: { name: "assigned", namespace: "default",
        labels: { "service.kubernetes.io/service-proxy-name": "other" } },
      spec: { type: "NodePort", clusterIP: "10.96.0.11", ports: [{ port: 53, nodePort: 30054, protocol: "UDP" }] } },
      { apiVersion: "v1", kind: "Service", metadata: { name: "invalid-ports", namespace: "default" },
        spec: { clusterIP: "10.96.0.12", ports: [
          { port: 80, protocol: "TCP" }, { port: 0, protocol: "UDP" }, { port: 65_536, protocol: "UDP" },
          { port: 53.5, protocol: "UDP" }, { port: "53", protocol: "UDP" },
        ] } },
      { apiVersion: "v1", kind: "Service", metadata: { name: "no-endpoints", namespace: "default" },
        spec: { type: "NodePort", clusterIP: "10.96.0.13", ports: [{ port: 53, nodePort: 30055, protocol: "UDP" }] } },
      { apiVersion: "v1", kind: "Service", metadata: {},
        spec: { clusterIP: "10.96.0.14", ports: [{ port: 53, protocol: "UDP" }] } },
      { apiVersion: "v1", kind: "Service", metadata: { name: "missing-spec", namespace: "default" } },
    ],
    endpointSlices: [
      {
        apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
        metadata: { name: "dns-v4", namespace: "default", labels: { "kubernetes.io/service-name": "dns" } },
        addressType: "IPv4", ports: [{ name: "dns", protocol: "UDP", port: 5353 }],
        endpoints: [{ addresses: ["10.244.0.2"], conditions: { ready: true } }],
      },
      {
        apiVersion: "discovery.k8s.io/v1", kind: "EndpointSlice",
        metadata: { name: "dns-v6", namespace: "default", labels: { "kubernetes.io/service-name": "dns" } },
        addressType: "IPv6", ports: [{ name: "dns", protocol: "UDP", port: 5353 }],
        endpoints: [{ addresses: ["fd00::2"], conditions: { ready: true } }],
      },
    ],
    nodeAddresses: ["127.0.0.1", "::1"],
  };

  try {
    await writeFile(bridge, script, { mode: 0o755 });
    const configurations = [
      { mode: "iptables" as const },
      { mode: "nftables" as const, nodePortAddresses: ["192.0.2.0/24"] },
      { mode: "nftables" as const },
      { mode: "nftables" as const, nodePortAddresses: [] },
      { mode: "nftables" as const, nodePortAddresses: ["0.0.0.0/0", "::/0"] },
      { mode: "ipvs" as const },
    ];
    for (const configuration of configurations) {
      const errors: unknown[] = [];
      const proxy = new KubernetesServiceProxy({} as never, { sync: async () => undefined }, {
        nodeName: "worker",
        udpConntrack: { ...configuration, pythonBinary: bridge },
        onError: (error) => errors.push(error),
      } satisfies KubernetesServiceProxyOptions);
      const internal = proxy as unknown as {
        syncUdpConntrack(value: Snapshot, signal: AbortSignal): Promise<void>;
      };
      const signal = new AbortController().signal;
      await internal.syncUdpConntrack(snapshot, signal);
      await internal.syncUdpConntrack(snapshot, signal);
      assert.deepEqual(errors, []);
    }

    const calls = (await readFile(requests, "utf8")).trim().split("\n");
    assert.equal(calls.length, configurations.length * 2);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
