import assert from "node:assert/strict";
import os from "node:os";
import { isIP } from "node:net";
import { syncBuiltinESMExports } from "node:module";
import test from "node:test";
import { NodeAgent, type NodeAgentOptions } from "../src/node/node-agent.js";

test("NodeAgent discovers one valid host address per family when addresses are not configured", {
  skip: process.platform !== "linux",
}, () => {
  const agent = new NodeAgent({
    nodeName: "worker",
    apiEndpoint: "http://127.0.0.1:6443",
    apiToken: "local-test-token",
    runtimeEndpoint: "unix:///tmp/kubernetes-typescript-test-cri.sock",
  }) as unknown as { hostIp: string; hostIps: string[] };

  assert.ok(agent.hostIps.length > 0);
  assert.equal(agent.hostIp, agent.hostIps[0]);
  assert.ok(agent.hostIps.every((address) => isIP(address) !== 0));
  assert.ok(agent.hostIps.filter((address) => isIP(address) === 4).length <= 1);
  assert.ok(agent.hostIps.filter((address) => isIP(address) === 6).length <= 1);
  if (agent.hostIps.length === 2) assert.deepEqual(agent.hostIps.map(isIP), [4, 6]);
});

test("NodeAgent filters unusable interface addresses and falls back to loopback", {
  skip: process.platform !== "linux",
}, () => {
  const originalNetworkInterfaces = os.networkInterfaces;
  let interfaces: ReturnType<typeof os.networkInterfaces> = {};
  Object.assign(os, { networkInterfaces: () => interfaces });
  syncBuiltinESMExports();
  const defaults: NodeAgentOptions = {
    nodeName: "worker", apiEndpoint: "http://127.0.0.1:6443", apiToken: "local-test-token",
    runtimeEndpoint: "unix:///tmp/kubernetes-typescript-test-cri.sock",
  };
  const address = (value: string, family: "IPv4" | "IPv6", internal = false, scopeid = 0) => ({
    address: value, family, internal, scopeid, netmask: family === "IPv4" ? "255.255.255.0" : "ffff:ffff:ffff:ffff::",
    mac: "00:00:00:00:00:00", cidr: null,
  });
  try {
    interfaces = {
      empty: undefined,
      loopback: [address("127.0.0.1", "IPv4", true)],
      invalid: [address("999.0.0.1", "IPv4")],
      linkLocal: [address("fe80::1%eth0", "IPv6", false, 2)],
      eth0: [
        address("192.0.2.10", "IPv4"),
        address("192.0.2.10", "IPv4"),
        address("2001:db8::10%eth0", "IPv6"),
      ],
    };
    const discovered = new NodeAgent(defaults) as unknown as { hostIps: string[]; close(): void };
    try { assert.deepEqual(discovered.hostIps, ["192.0.2.10", "2001:db8::10"]); }
    finally { discovered.close(); }

    interfaces = { empty: undefined, unusable: [address("::1", "IPv6", true), address("bad", "IPv4")] };
    const fallback = new NodeAgent(defaults) as unknown as { hostIps: string[]; close(): void };
    try { assert.deepEqual(fallback.hostIps, ["127.0.0.1"]); }
    finally { fallback.close(); }
  } finally {
    Object.assign(os, { networkInterfaces: originalNetworkInterfaces });
    syncBuiltinESMExports();
  }
});

test("NodeAgent validates node addresses and resource reporting limits", { skip: process.platform !== "linux" }, () => {
  const defaults: NodeAgentOptions = {
    nodeName: "worker", apiEndpoint: "http://127.0.0.1:6443", apiToken: "local-test-token",
    runtimeEndpoint: "unix:///tmp/kubernetes-typescript-test-cri.sock",
  };
  const invalid: Array<[Partial<NodeAgentOptions>, RegExp]> = [
    [{ nodeName: "Invalid_Name" }, /Kubernetes node name/],
    [{ nodeIps: [] }, /Node IPs/],
    [{ nodeIps: ["127.0.0.1", "127.0.0.2"] }, /Node IPs/],
    [{ nodeIps: ["0.0.0.0", "::"] }, /Node IPs/],
    [{ cpuManager: { reservedSystemCpus: "0" }, hostCgroupReservations: [
      { cgroup: "/system.slice", resources: { cpu: "1" }, compressible: false },
    ] }, /reservedSystemCPUs/],
    [{ podPidsLimit: -2 }, /node Pod PID limit/],
    [{ containerLogMaxSizeBytes: 0 }, /container log maximum size/],
    [{ containerLogMaxFiles: 1 }, /container log maximum files must be at least 2/],
    [{ nodeStatusMaxImages: -2 }, /maximum node status images/],
  ];
  for (const [overrides, error] of invalid) {
    assert.throws(() => new NodeAgent({ ...defaults, ...overrides }), error);
  }
});

test("NodeAgent accepts dual-stack settings and validates DNS and eviction thresholds", {
  skip: process.platform !== "linux",
}, () => {
  const defaults: NodeAgentOptions = {
    nodeName: "worker", apiEndpoint: "http://127.0.0.1:6443", apiToken: "local-test-token",
    runtimeEndpoint: "unix:///tmp/kubernetes-typescript-test-cri.sock",
  };
  const agent = new NodeAgent({
    ...defaults,
    nodeIps: ["2001:db8::1", "192.0.2.10"],
    networkApiToken: "network-test-token",
    externalCloudProvider: true,
    clusterDns: ["10.96.0.10", "2001:db8::53"],
    evictionHard: { "pid.available": "2%" },
    mergeDefaultEvictionSettings: false,
  }) as unknown as {
    hostIp: string;
    hostIps: string[];
    providedNodeIP: string | undefined;
    evictionHard: Record<string, string>;
    close(): void;
  };
  try {
    assert.deepEqual(agent.hostIps, ["2001:db8::1", "192.0.2.10"]);
    assert.equal(agent.hostIp, "2001:db8::1");
    assert.equal(agent.providedNodeIP, "2001:db8::1,192.0.2.10");
    assert.deepEqual(agent.evictionHard, { "pid.available": "2%" });
  } finally {
    agent.close();
  }

  assert.throws(() => new NodeAgent({ ...defaults, clusterDns: ["not-an-ip"] }), /clusterDNS/);
  assert.throws(() => new NodeAgent({ ...defaults, evictionHard: { "unknown.available": "1%" } }), /unsupported node eviction signal/);
  assert.throws(() => new NodeAgent({ ...defaults, evictionHard: { "memory.available": "101%" } }), /invalid quantity/);
  assert.throws(() => new NodeAgent({ ...defaults, statsPort: 0 }), /node stats port must be a positive integer/);
  assert.throws(() => new NodeAgent({ ...defaults, nodeStatusMaxImages: 1.5 }), /maximum node status images/);
});
