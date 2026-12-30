import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import {
  buildNetworkPolicyPlan,
  LinuxIptablesNetworkPolicyBackend,
  type NetworkPolicyPolicyState,
} from "../../src/node/network-policy-agent.js";

async function executable(path: string, body: string): Promise<void> {
  await writeFile(path, `#!/bin/sh\n${body}\n`, { mode: 0o755 });
}

const namespace: KubernetesObject = { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } };
const pod: KubernetesObject = {
  apiVersion: "v1", kind: "Pod",
  metadata: { name: "web", namespace: "default", uid: "web-uid", labels: { app: "web" } },
  spec: { nodeName: "worker", containers: [{ name: "web", ports: [{ name: "http", containerPort: 8080 }] }] },
  status: { podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }, { ip: "fd00::1" }] },
};
const policyObject: KubernetesObject = {
  apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
  metadata: { name: "web", namespace: "default", uid: "policy-uid" },
  spec: { podSelector: {}, policyTypes: ["Ingress"] },
};
const policy: NetworkPolicyPolicyState = {
  object: policyObject, namespace: "default", spec: policyObject.spec as Record<string, unknown>, policyTypes: new Set(["Ingress"]),
};

test("Linux NetworkPolicy backend reconciles managed chains and removes hooks", { skip: process.platform !== "linux" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "network-policy-backend-"));
  const save4 = join(directory, "iptables-save"), restore4 = join(directory, "iptables-restore");
  const save6 = join(directory, "ip6tables-save"), restore6 = join(directory, "ip6tables-restore");
  const capture4 = join(directory, "v4.restore"), capture6 = join(directory, "v6.restore");
  const existing = [
    "*filter",
    ":INPUT ACCEPT [0:0]",
    ":OUTPUT ACCEPT [0:0]",
    ":FORWARD ACCEPT [0:0]",
    ":KNP-OLD - [0:0]",
    ":KNP-KEPT - [0:0]",
    "-A INPUT -m comment --comment KNP-HOOK-IN -j KNP-IN",
    '-A OUTPUT -m comment --comment "KNP-HOOK-OUT" -j KNP-OUT',
    "-A FORWARD -m comment --comment KNP-HOOK-FWD -j KNP-FWD",
    "-A INPUT -j ACCEPT",
    "COMMIT",
  ].join("\n");
  try {
    await executable(save4, `cat <<'KNP_SNAPSHOT'\n${existing}\nKNP_SNAPSHOT`);
    await executable(save6, "printf '%s\\n' '*filter' 'COMMIT'");
    await executable(restore4, `cat > '${capture4}'`);
    await executable(restore6, `cat > '${capture6}'`);
    const backend = new LinuxIptablesNetworkPolicyBackend({
      iptablesSaveBinary: save4,
      iptablesRestoreBinary: restore4,
      ip6tablesSaveBinary: save6,
      ip6tablesRestoreBinary: restore6,
    });
    await backend.sync([policy], new Map([["default", namespace]]), [pod], ["192.0.2.10", "fd00::10"], "worker");

    const ipv4Script = await readFile(capture4, "utf8");
    const ipv6Script = await readFile(capture6, "utf8");
    assert.match(ipv4Script, /-D INPUT .*KNP-HOOK-IN/);
    assert.match(ipv4Script, /-D OUTPUT .*KNP-HOOK-OUT/);
    assert.match(ipv4Script, /-D FORWARD .*KNP-HOOK-FWD/);
    assert.match(ipv4Script, /-I INPUT 1 .*KNP-HOOK-IN/);
    assert.match(ipv4Script, /-X KNP-OLD/);
    assert.match(ipv4Script, /-A KNP-I-[A-F0-9]+ -j DROP/);
    assert.match(ipv6Script, /-A KNP-I-[A-F0-9]+ -j DROP/);

    const emptyRestore = join(directory, "empty.restore");
    const emptyBackend = new LinuxIptablesNetworkPolicyBackend({
      iptablesSaveBinary: save6, iptablesRestoreBinary: emptyRestore,
      ip6tablesSaveBinary: save6, ip6tablesRestoreBinary: emptyRestore,
    });
    await emptyBackend.sync([], new Map(), [], [], "worker");
    await assert.rejects(readFile(emptyRestore), { code: "ENOENT" });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("Linux NetworkPolicy backend reports missing host tools only when policies need enforcement", { skip: process.platform !== "linux" }, async () => {
  const missing = join(tmpdir(), `missing-network-policy-tool-${process.pid}`);
  const backend = new LinuxIptablesNetworkPolicyBackend({ iptablesSaveBinary: missing, ip6tablesSaveBinary: missing });
  await backend.sync([], new Map(), [], [], "worker");
  const selectedPod = { ...pod, status: { podIP: "10.0.0.1" } };
  await assert.rejects(backend.sync([policy], new Map([["default", namespace]]), [selectedPod], [], "worker"),
    /required NetworkPolicy host command .* is unavailable/);
});

test("NetworkPolicy egress resolves named ports against every eligible Pod", () => {
  const target = { ...pod, status: { podIP: "10.0.0.1" }, spec: { ...pod.spec, containers: [{ name: "web", ports: [{ name: "http", containerPort: 8080 }] }] } };
  const peer = { ...pod, metadata: { ...pod.metadata, name: "client", uid: "client", labels: { app: "client" } },
    status: { podIP: "10.0.0.2", podIPs: [{ ip: "fd00::2" }] }, spec: { nodeName: "worker", containers: [{ name: "client", ports: [
      { name: "http", containerPort: 9090, protocol: "TCP" }, { name: "http", containerPort: 10000, protocol: "UDP" },
      { name: "http", containerPort: 70_000 },
    ] }] } };
  const hostNetwork = { ...peer, metadata: { ...peer.metadata, name: "host" }, spec: { ...peer.spec, hostNetwork: true } };
  const egressPolicy: NetworkPolicyPolicyState = {
    object: policyObject, namespace: "default", spec: { podSelector: {}, egress: [{ ports: [{ port: "http" }] }] },
    policyTypes: new Set(["Egress"]),
  };
  const result = buildNetworkPolicyPlan(4, [egressPolicy], new Map([["default", namespace]]), [target, peer, hostNetwork], [], "worker");
  assert.ok([...result.chains.values()].flat().some((rule) => rule.includes("-d 10.0.0.2 -p tcp --dport 9090")));
  assert.ok(![...result.chains.values()].flat().some((rule) => rule.includes("10000")));
  assert.ok(![...result.chains.values()].flat().some((rule) => rule.includes("host")));
});

test("NetworkPolicy backend tolerates inaccessible tools when no chains need enforcement", { skip: process.platform !== "linux" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "network-policy-inaccessible-tool-"));
  const denied = join(directory, "not-executable");
  try {
    await writeFile(denied, "exit 0\n", { mode: 0o600 });
    const backend = new LinuxIptablesNetworkPolicyBackend({ iptablesSaveBinary: denied, ip6tablesSaveBinary: denied });
    await backend.sync([], new Map(), [], [], "worker");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test("NetworkPolicy backend reports a failed restore command", { skip: process.platform !== "linux" }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "network-policy-restore-failure-"));
  const save = join(directory, "iptables-save"), restore = join(directory, "iptables-restore");
  try {
    await executable(save, "printf '%s\\n' '*filter' 'COMMIT'");
    await executable(restore, "exit 7");
    const backend = new LinuxIptablesNetworkPolicyBackend({
      iptablesSaveBinary: save,
      iptablesRestoreBinary: restore,
      ip6tablesSaveBinary: save,
      ip6tablesRestoreBinary: restore,
    });
    await assert.rejects(backend.sync([policy], new Map([["default", namespace]]), [pod], [], "worker"), /exited with 7/);

    await executable(restore, "kill -TERM $$");
    await assert.rejects(backend.sync([policy], new Map([["default", namespace]]), [pod], [], "worker"), /exited with SIGTERM/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
