import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import type { CsiNodePluginManager } from "../../../src/node/csi-node-plugins.js";
import type { DRANodePluginManager } from "../../../src/node/dra-node-plugins.js";
import type { KubernetesApiClient } from "../../../src/node/kubernetes-api-client.js";
import { formPodDnsConfig } from "../../../src/node/pod-dns-config.js";
import { hostNetworkPodIps, nodeStatusHostIps, orderedNodeIps, orderedPodIps } from "../../../src/node/pod-network-status.js";
import { PodRuntimeReconciler } from "../../../src/node/pod-runtime-reconciler.js";
import type { CriV1Client } from "../../../src/runtime/cri-client.js";

test("Node and Pod addresses use one canonical address per family in node order", () => {
  assert.deepEqual(orderedNodeIps(["2001:0db8:0:0::1", "2001:db8::2", "::ffff:192.0.2.1", "invalid"]),
    ["2001:db8::1", "192.0.2.1"]);
  assert.deepEqual(orderedPodIps(["2001:db8::2", "10.0.0.2", "10.0.0.3", "2001:db8::3"], "192.0.2.1"),
    ["10.0.0.2", "2001:db8::2"]);
  assert.deepEqual(orderedPodIps(["10.0.0.2", "2001:db8::2"], "2001:db8::1"), ["2001:db8::2", "10.0.0.2"]);
  assert.deepEqual(orderedPodIps(["invalid", "10.0.0.2"], "2001:db8::1"), ["10.0.0.2"]);
});

test("Host-network Pod addresses retain the primary and add the second family", () => {
  const node = ["192.0.2.1", "2001:db8::1"];
  assert.deepEqual(hostNetworkPodIps({}, node), node);
  assert.deepEqual(hostNetworkPodIps({ podIP: "invalid", podIPs: [{ ip: "192.0.2.9" }, {}, { ip: "2001:db8::9" }] }, node),
    ["192.0.2.9", "2001:db8::9"]);
  assert.deepEqual(hostNetworkPodIps({ podIP: "192.0.2.9", podIPs: [{ ip: "192.0.2.9" }] }, node),
    ["192.0.2.9", "2001:db8::1"]);
  assert.deepEqual(hostNetworkPodIps({ podIP: "2001:db8::9", podIPs: [{ ip: "2001:db8::9" }, { ip: "192.0.2.9" }] }, node),
    ["2001:db8::9", "192.0.2.9"]);
  const dns = formPodDnsConfig({ dnsPolicy: "Default" }, "ns", "cluster.local", [],
    { servers: [], searches: [], options: [] }, ["2001:db8::1", "192.0.2.1"]);
  assert.deepEqual(dns.config, { servers: ["::1", "127.0.0.1"], searches: ["."], options: [] });
});

test("Node status selects internal addresses before external addresses in each family", () => {
  assert.deepEqual(nodeStatusHostIps([
    { type: "ExternalIP", address: "2001:db8::2" }, { type: "Hostname", address: "node" },
    { type: "InternalIP", address: "invalid" }, { type: "InternalIP", address: "192.0.2.2" },
    { type: "ExternalIP", address: "192.0.2.3" }, { type: "InternalIP", address: "2001:db8::1" },
  ]), ["192.0.2.2", "2001:db8::1"]);
  assert.deepEqual(nodeStatusHostIps([{ type: "ExternalIP", address: "2001:db8::2" }]), ["2001:db8::2"]);
});

test("Pod reconciliation publishes both host families and orders runtime addresses", async () => {
  const root = await mkdtemp(join(tmpdir(), "pod-network-status-"));
  let written: Record<string, unknown> | undefined;
  const api = { patchStatus: async (_path: string, _version: string, status: Record<string, unknown>) => {
    written = status;
    return { status, metadata: { resourceVersion: "2" } };
  } } as unknown as KubernetesApiClient;
  const cri = { podSandboxStatus: async () => ({ status: { network: {
    ip: "2001:db8::2", additional_ips: [{ ip: "10.0.0.2" }, { ip: "10.0.0.3" }],
  } } }) } as unknown as CriV1Client;
  const runtime = new PodRuntimeReconciler(api, cri, "worker", "192.0.2.1", {} as CsiNodePluginManager,
    {} as DRANodePluginManager, root, undefined, undefined, false,
    { nodeIps: ["192.0.2.1", "2001:db8::1"], resolvConf: "" });
  const internals = runtime as unknown as {
    ensureSandbox: () => Promise<{ id: string; config: Record<string, unknown> }>;
    preparePodSandbox: (pod: KubernetesObject, spec: Record<string, unknown>, uid: string, namespace: string,
      name: string, previous: Record<string, unknown>) => Promise<{ podIp?: string; baseStatus: Record<string, unknown> }>;
    writeStatus: (pod: KubernetesObject, status: Record<string, unknown>) => Promise<void>;
  };
  internals.ensureSandbox = async () => ({ id: "sandbox", config: {} });
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod",
    metadata: { name: "pod", namespace: "ns", uid: "uid", resourceVersion: "1" },
    spec: { containers: [{ name: "app", image: "app" }] } };
  try {
    const prepared = await internals.preparePodSandbox(pod, pod.spec!, "uid", "ns", "pod", {});
    assert.equal(prepared.podIp, "10.0.0.2");
    assert.deepEqual(prepared.baseStatus.podIPs, [{ ip: "10.0.0.2" }, { ip: "2001:db8::2" }]);
    assert.deepEqual(prepared.baseStatus.hostIPs, [{ ip: "192.0.2.1" }, { ip: "2001:db8::1" }]);
    await internals.writeStatus(pod, { phase: "Pending" });
    assert.deepEqual(written?.hostIPs, [{ ip: "192.0.2.1" }, { ip: "2001:db8::1" }]);
    const hostPod = { ...pod, spec: { ...pod.spec, hostNetwork: true } };
    await internals.writeStatus(hostPod, { phase: "Pending" });
    assert.equal(written?.podIP, "192.0.2.1");
    assert.deepEqual(written?.podIPs, [{ ip: "192.0.2.1" }, { ip: "2001:db8::1" }]);
    runtime.setNodeStatusAddresses([{ type: "ExternalIP", address: "192.0.2.9" },
      { type: "InternalIP", address: "2001:db8::9" }]);
    await internals.writeStatus(pod, { phase: "Pending" });
    assert.equal(written?.hostIP, "2001:db8::9");
    assert.deepEqual(written?.hostIPs, [{ ip: "2001:db8::9" }, { ip: "192.0.2.9" }]);
    assert.equal((await internals.preparePodSandbox(pod, pod.spec!, "uid", "ns", "pod", {})).podIp, "10.0.0.2");
    runtime.setNodeStatusAddresses([{ type: "Hostname", address: "node" }]);
    await internals.writeStatus(pod, { phase: "Pending" });
    assert.equal(written?.hostIP, "2001:db8::9");
  } finally { await rm(root, { recursive: true, force: true }); }
});
