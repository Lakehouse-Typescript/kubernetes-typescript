import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../src/api/types.js";
import { KubernetesApiError, type KubernetesApiClient, type KubernetesList, type KubernetesWatchEvent } from "../src/node/kubernetes-api-client.js";
import { NetworkPolicyAgent, type NetworkPolicyBackend } from "../src/node/network-policy-agent.js";

const paths = {
  policies: "/apis/networking.k8s.io/v1/networkpolicies", namespaces: "/api/v1/namespaces", pods: "/api/v1/pods",
};
const namespace: KubernetesObject = { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } };
const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod",
  metadata: { name: "web", namespace: "default", uid: "web-uid", labels: { app: "web" } },
  spec: { nodeName: "worker", containers: [{ name: "web", ports: [{ containerPort: 8080 }] }] },
};
const policy: KubernetesObject = { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
  metadata: { name: "web", namespace: "default", uid: "policy-uid" },
  spec: { podSelector: { matchLabels: { app: "web" } }, policyTypes: ["Ingress"] },
};

async function waitFor(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.fail("condition was not met before timeout");
}

class PolicyApi {
  readonly snapshots = new Map<string, KubernetesList>([
    [paths.policies, { metadata: { resourceVersion: "1" }, items: [policy] }],
    [paths.namespaces, { metadata: { resourceVersion: "2" }, items: [namespace] }],
    [paths.pods, { metadata: { resourceVersion: "3" }, items: [pod] }],
  ]);
  readonly listeners = new Map<string, (event: KubernetesWatchEvent | undefined) => void>();
  readonly queries = new Map<string, Record<string, string>>();
  readonly listCalls = new Map<string, number>();
  readonly listFailures = new Map<string, number>();
  readonly watchCalls = new Map<string, number>();
  readonly watchFailures = new Map<string, Error[]>();

  async list(path: string): Promise<KubernetesList> {
    this.listCalls.set(path, (this.listCalls.get(path) ?? 0) + 1);
    const failures = this.listFailures.get(path) ?? 0;
    if (failures > 0) {
      this.listFailures.set(path, failures - 1);
      throw new Error("temporary list failure");
    }
    const snapshot = this.snapshots.get(path);
    assert.ok(snapshot);
    return snapshot;
  }

  async *watch(path: string, query: Record<string, string>, signal: AbortSignal): AsyncGenerator<KubernetesWatchEvent> {
    this.watchCalls.set(path, (this.watchCalls.get(path) ?? 0) + 1);
    this.queries.set(path, query);
    const failures = this.watchFailures.get(path);
    const failure = failures?.shift();
    if (failure !== undefined) throw failure;
    while (!signal.aborted) {
      const event = await new Promise<KubernetesWatchEvent | undefined>((resolve) => {
        const finish = (value: KubernetesWatchEvent | undefined): void => {
          signal.removeEventListener("abort", abort);
          this.listeners.delete(path);
          resolve(value);
        };
        const abort = (): void => finish(undefined);
        this.listeners.set(path, finish);
        signal.addEventListener("abort", abort, { once: true });
      });
      if (event === undefined) return;
      yield event;
    }
  }
}

test("NetworkPolicy protects local Pods before startup and releases stale overlays", async () => {
  const api = new PolicyApi();
  const snapshots: KubernetesObject[][] = [];
  let fail = false;
  const backend: NetworkPolicyBackend = { async sync(policies, namespaces, pods, addresses, node) {
    assert.equal(policies[0]?.policyTypes.has("Ingress"), true);
    assert.equal(namespaces.get("default")?.metadata.name, "default");
    assert.deepEqual(addresses, ["192.0.2.1"]);
    assert.equal(node, "worker");
    if (fail) throw new Error("backend unavailable");
    snapshots.push(structuredClone(pods));
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", ["192.0.2.1"], { backend });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  await assert.rejects(agent.protectPod({ ...pod, metadata: { name: "missing" } }, []), /requires a Pod UID/);
  await assert.rejects(agent.protectPod(pod, []), /no Pod IP/);
  await agent.protectPod(pod, ["10.0.0.1", "fd00::1"]);
  assert.deepEqual(snapshots.at(-1)?.[0]?.status, { podIP: "10.0.0.1", podIPs: [{ ip: "10.0.0.1" }, { ip: "fd00::1" }] });
  const count = snapshots.length;
  await agent.protectPod(pod, ["10.0.0.1", "fd00::1"]);
  assert.equal(snapshots.length, count);
  fail = true;
  await assert.rejects(agent.protectPod(pod, ["10.0.0.2"]), /backend unavailable/);
  fail = false;
  await agent.protectPod(pod, ["10.0.0.2"]);
  assert.equal(snapshots.at(-1)?.[0]?.status?.podIP, "10.0.0.2");
  await agent.releasePod("web-uid");
  assert.deepEqual(snapshots.at(-1), []);
  await agent.protectPod(pod, ["10.0.0.3"]);
  assert.equal(snapshots.at(-1)?.[0]?.status?.podIP, "10.0.0.3");
  controller.abort();
  await assert.rejects(agent.protectPod(pod, ["10.0.0.4"], controller.signal));
});

test("NetworkPolicy watches changes and retains allocated addresses when Pod metadata changes", async () => {
  const api = new PolicyApi();
  const snapshots: KubernetesObject[][] = [];
  const backend: NetworkPolicyBackend = { async sync(_policies, _namespaces, pods) {
    snapshots.push(structuredClone(pods));
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  await agent.protectPod(pod, ["10.0.0.1"]);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    assert.deepEqual(api.queries.get(paths.pods), { resourceVersion: "3" });
    const updated = { ...pod, metadata: { ...pod.metadata, labels: { app: "updated" } } };
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: updated });
    await waitFor(() => snapshots.at(-1)?.[0]?.metadata.labels?.app === "updated");
    assert.equal(snapshots.at(-1)?.[0]?.status?.podIP, "10.0.0.1");
    await waitFor(() => api.listeners.has(paths.policies));
    api.listeners.get(paths.policies)?.({ type: "DELETED", object: policy });
    await waitFor(() => api.listeners.has(paths.policies));
    await waitFor(() => snapshots.length >= 4);
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy watch reconciliation retries backend failures with backoff", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const api = new PolicyApi();
  let syncCalls = 0;
  let failuresRemaining = 0;
  let successfulPolicyTypes: string[] = [];
  const backend: NetworkPolicyBackend = { async sync(policies) {
    syncCalls += 1;
    if (failuresRemaining > 0) {
      failuresRemaining -= 1;
      throw new Error("temporary backend failure");
    }
    successfulPolicyTypes = [...(policies[0]?.policyTypes ?? [])];
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    failuresRemaining = 2;
    const updated = { ...policy, spec: { ...policy.spec, policyTypes: ["Ingress", "Egress"] } };
    api.listeners.get(paths.policies)?.({ type: "MODIFIED", object: updated });
    await waitFor(() => syncCalls >= 4 && successfulPolicyTypes.includes("Egress"));
    assert.equal(syncCalls, 4);
    assert.deepEqual(successfulPolicyTypes, ["Ingress", "Egress"]);
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy watch relists after transient list failures", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const api = new PolicyApi();
  const backend: NetworkPolicyBackend = { async sync() {} };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    api.listFailures.set(paths.policies, 1);
    api.listeners.get(paths.policies)?.(undefined);
    await waitFor(() => (api.listCalls.get(paths.policies) ?? 0) >= 3 && api.listeners.has(paths.policies));
    assert.equal(api.listFailures.get(paths.policies), 0);
    assert.deepEqual(api.queries.get(paths.policies), { resourceVersion: "1" });
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy relist schedules reconciliation after a backend failure", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const api = new PolicyApi();
  let syncCalls = 0;
  let failuresRemaining = 0;
  const backend: NetworkPolicyBackend = { async sync() {
    syncCalls += 1;
    if (failuresRemaining > 0) {
      failuresRemaining -= 1;
      throw new Error("temporary backend failure");
    }
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    failuresRemaining = 1;
    api.listeners.get(paths.policies)?.(undefined);
    await waitFor(() => syncCalls >= 3 && (api.watchCalls.get(paths.policies) ?? 0) >= 2);
    assert.equal(syncCalls, 3);
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy watch restarts immediately after an expired resource version", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const api = new PolicyApi();
  api.watchFailures.set(paths.policies, [new KubernetesApiError(410, "Expired", "resource version expired")]);
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => (api.watchCalls.get(paths.policies) ?? 0) >= 2);
    assert.equal(api.listCalls.get(paths.policies), 2);
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy watch retry wait ends when the agent is aborted", async (context) => {
  const messages: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { messages.push(args); });
  const api = new PolicyApi();
  api.watchFailures.set(paths.policies, [new Error("temporary watch failure")]);
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => messages.some((args) => args[0] === "NetworkPolicy watch failed"));
    controller.abort();
    await running;
  } finally {
    controller.abort();
  }
});
