import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubernetesApiError, type KubernetesApiClient, type KubernetesList } from "../../src/node/kubernetes-api-client.js";
import { buildNetworkPolicyPlan, NetworkPolicyAgent, type NetworkPolicyBackend } from "../../src/node/network-policy-agent.js";
import { projectNetworkPolicyPod } from "../../src/node/network-policy-pod.js";
import { createLinuxNetworkPolicyBackend, LinuxNftablesNetworkPolicyBackend } from "../../src/node/nftables-network-policy.js";
import { LinuxIptablesNetworkPolicyBackend } from "../../src/node/network-policy-agent.js";

const pod: KubernetesObject = {
  apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "web",
    resourceVersion: "10", labels: { app: "web" }, annotations: { description: "payload" } },
  spec: { nodeName: "worker", hostNetwork: false, volumes: [{ name: "data" }],
    containers: [{ name: "app", image: "example", env: [{ name: "KEY", value: "payload" }],
      ports: [{ name: "http", containerPort: 8080, protocol: "TCP", hostPort: 80 }] }],
    initContainers: [{ name: "init", ports: [{ name: "init", containerPort: 9000 }] }],
    ephemeralContainers: [{ name: "debug", ports: [{ name: "debug", containerPort: 9001 }] }] },
  status: { podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }, { ip: "fd00::1" }], phase: "Running",
    containerStatuses: [{ name: "app", imageID: "payload" }] },
};

test("policy Pod projections preserve both families and all named port sources", () => {
  const projected = projectNetworkPolicyPod(pod);
  assert.deepEqual(projectNetworkPolicyPod(projected), projected);
  const partial = projectNetworkPolicyPod({ apiVersion: "v1", kind: "Pod", metadata: {}, spec: {
    containers: [{ name: "app", ports: [{ containerPort: "8080" }] }],
  } });
  assert.equal((partial.spec?.containers as Array<{ ports: Array<{ containerPort?: number }> }>)[0]?.ports[0]?.containerPort,
    undefined);
  const noPorts = projectNetworkPolicyPod({ apiVersion: "v1", kind: "Pod", metadata: {}, spec: {
    containers: [{ name: "empty" }],
  } });
  assert.equal(noPorts.spec?.containers, undefined);
  const empty = projectNetworkPolicyPod({ apiVersion: "v1", kind: "Pod", metadata: {} });
  assert.deepEqual(empty.spec, { nodeName: undefined, hostNetwork: false, containers: undefined,
    initContainers: undefined, ephemeralContainers: undefined });
  assert.deepEqual(empty.status, { podIP: undefined, podIPs: [] });
  assert.equal(projected.metadata.annotations, undefined);
  assert.equal(projected.spec?.volumes, undefined);
  assert.equal(projected.status?.containerStatuses, undefined);
  assert.equal((projected.spec?.containers as Array<Record<string, unknown>>)[0]?.env, undefined);
  assert.equal(pod.metadata.annotations?.description, "payload");
  const peer = { ...pod, metadata: { ...pod.metadata, name: "client", uid: "client", labels: { app: "client" } },
    spec: { ...pod.spec, nodeName: "remote" }, status: { podIP: "10.0.0.2", podIPs: [{ ip: "fd00::2" }] } };
  const ns: KubernetesObject = { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } };
  const spec = { podSelector: { matchLabels: { app: "web" } },
    ingress: [{ from: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "init" }, { port: "debug" }] }],
    egress: [{ to: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "http" }, { port: "debug" }] }] };
  const state = { object: { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: "web" } },
    namespace: "default", spec, policyTypes: new Set<"Ingress" | "Egress">(["Ingress", "Egress"]) };
  for (const family of [4, 6] as const) {
    const plan = (pods: KubernetesObject[]) => buildNetworkPolicyPlan(family, [state], new Map([["default", ns]]), pods, [], "worker");
    assert.deepEqual(plan([projected, projectNetworkPolicyPod(peer)]), plan([pod, peer]));
  }
  assert.equal(new LinuxIptablesNetworkPolicyBackend().podProjection, "network-policy");
  assert.equal(new LinuxNftablesNetworkPolicyBackend().podProjection, "network-policy");
  assert.equal(createLinuxNetworkPolicyBackend("iptables", {}).podProjection, "network-policy");
  assert.equal(createLinuxNetworkPolicyBackend("nftables", {}).podProjection, "network-policy");
});

test("custom policy backends retain full Pods across pages", async () => {
  const paths: string[] = [], snapshots: KubernetesObject[][] = [];
  const api = { async list(path: string): Promise<KubernetesList> {
    paths.push(path);
    const url = new URL(path, "http://localhost");
    if (url.pathname !== "/api/v1/pods") return { metadata: { resourceVersion: "10" }, items: [] };
    if (!url.searchParams.has("continue")) return { metadata: { resourceVersion: "10", continue: "more" }, items: [] };
    return { metadata: { resourceVersion: "10" }, items: [pod] };
  } };
  const backend: NetworkPolicyBackend = { async sync(_policies, _namespaces, pods) { snapshots.push(pods); } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await agent.initialize(new AbortController().signal);
  assert.deepEqual(paths.filter(path => path.startsWith("/api/v1/pods")), ["/api/v1/pods?limit=500", "/api/v1/pods?limit=500&continue=more"]);
  assert.deepEqual(snapshots[0]?.[0], pod);
  await agent.protectPod(pod, ["10.0.0.9"]);
  assert.deepEqual(snapshots.at(-1)?.[0]?.spec, pod.spec);
});

test("policy Pod lists project each page and preserve the snapshot revision", async () => {
  const paths: string[] = [], snapshots: KubernetesObject[][] = [];
  const next = { ...pod, metadata: { ...pod.metadata, name: "next", uid: "next" } };
  const api = { async list(path: string): Promise<KubernetesList> {
    paths.push(path);
    if (!path.startsWith("/api/v1/pods")) return { metadata: { resourceVersion: "10" }, items: [] };
    const url = new URL(path, "http://local");
    assert.equal(url.searchParams.get("limit"), "500");
    const token = url.searchParams.get("continue");
    if (token === null) return { metadata: { resourceVersion: "10", continue: "next/+ token" }, items: [pod] };
    assert.equal(token, "next/+ token");
    return { metadata: { resourceVersion: "10" }, items: [next] };
  } };
  const backend: NetworkPolicyBackend = { podProjection: "network-policy",
    async sync(_policies, _namespaces, pods) { snapshots.push(pods); } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await agent.initialize(new AbortController().signal);
  assert.equal(paths.filter((path) => path.startsWith("/api/v1/pods")).length, 2);
  assert.deepEqual(snapshots[0], [projectNetworkPolicyPod(pod), projectNetworkPolicyPod(next)]);
  await agent.protectPod(pod, ["10.0.0.9"]);
  assert.equal(snapshots.at(-1)?.find((item) => item.metadata.uid === "web")?.spec?.volumes, undefined);
});

test("expired Pod pages restart once and incomplete snapshots are never published", async () => {
  let attempts = 0, calls = 0;
  const api = { async list(path: string): Promise<KubernetesList> {
    if (!path.startsWith("/api/v1/pods")) return { metadata: { resourceVersion: "11" }, items: [] };
    const token = new URL(path, "http://local").searchParams.get("continue");
    if (token === null) {
      attempts++;
      return { metadata: { resourceVersion: attempts === 1 ? "10" : "11", continue: "page" }, items: [pod] };
    }
    if (attempts === 1) throw new KubernetesApiError(410, "Expired", "expired");
    return { metadata: { resourceVersion: "11" }, items: [] };
  } };
  const backend: NetworkPolicyBackend = { podProjection: "network-policy", async sync(_p, _n, pods) {
    calls++;
    assert.equal(pods.length, 1);
  } };
  await new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend }).initialize(new AbortController().signal);
  assert.equal(attempts, 2);
  assert.equal(calls, 1);

  for (const mode of ["revision", "token"] as const) {
    let published = false;
    const inconsistent = { async list(path: string): Promise<KubernetesList> {
      if (!path.startsWith("/api/v1/pods")) return { metadata: { resourceVersion: "10" }, items: [] };
      const token = new URL(path, "http://local").searchParams.get("continue");
      return { metadata: { resourceVersion: mode === "revision" && token !== null ? "11" : "10", continue: "same" }, items: [pod] };
    } };
    const agent = new NetworkPolicyAgent(inconsistent as unknown as KubernetesApiClient, "worker", [], {
      backend: { podProjection: "network-policy", async sync() { published = true; } },
    });
    await assert.rejects(agent.initialize(new AbortController().signal), mode === "revision" ? /resource version/ : /repeated a continuation/);
    assert.equal(published, false);
  }
});
