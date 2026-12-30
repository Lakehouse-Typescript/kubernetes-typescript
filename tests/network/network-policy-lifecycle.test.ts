import assert from "node:assert/strict";
import test from "node:test";
import { isKubernetesObject, type KubernetesObject } from "../../src/api/types.js";
import { KubernetesApiError, type KubernetesApiClient, type KubernetesList, type KubernetesWatchEvent } from "../../src/node/kubernetes-api-client.js";
import { NetworkPolicyAgent, type NetworkPolicyBackend } from "../../src/node/network-policy-agent.js";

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
  versionEvents = true;

  async list(request: string): Promise<KubernetesList> {
    const { pathname: path } = new URL(request, "http://localhost");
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
      yield this.versionEvents && isKubernetesObject(event.object) ? { ...event, object: { ...event.object,
        metadata: { ...event.object.metadata, resourceVersion: event.object.metadata.resourceVersion ?? "4" } } } : event;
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

test("NetworkPolicy handles default Pod namespaces and fingerprints unlabeled namespace updates", async () => {
  const api = new PolicyApi();
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  await assert.rejects(agent.protectPod({
    ...pod,
    metadata: { ...pod.metadata, namespace: undefined },
  }, []), /no Pod IP/);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    api.listeners.get(paths.namespaces)?.({ type: "MODIFIED", object: namespace });
    await waitFor(() => api.listeners.has(paths.namespaces));
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy Pod startup checks default namespaces and skips policies from other namespaces", async () => {
  const api = new PolicyApi();
  api.snapshots.set(paths.policies, { metadata: { resourceVersion: "1" }, items: [
    {
      ...policy,
      metadata: { name: "default-policy" },
      spec: { podSelector: { matchLabels: { app: "other" } } },
    },
    {
      ...policy,
      metadata: { name: "other-policy", namespace: "other" },
      spec: undefined,
    },
  ] });
  const snapshots: KubernetesObject[][] = [];
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], {
    backend: { async sync(_policies, _namespaces, pods) { snapshots.push(structuredClone(pods)); } },
  });
  await agent.initialize(new AbortController().signal);
  const podWithoutNamespace = { ...pod, metadata: { ...pod.metadata, namespace: undefined } };
  await agent.protectPod(podWithoutNamespace, []);
  assert.equal(snapshots.at(-1)?.[0]?.metadata.namespace, undefined);
});

test("NetworkPolicy removes released UIDs missing from a fresh Pod snapshot", async () => {
  const api = new PolicyApi();
  const snapshots: KubernetesObject[][] = [];
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], {
    backend: { async sync(_policies, _namespaces, pods) { snapshots.push(pods); } },
  });
  await agent.releasePod("stale-uid");
  await agent.initialize(new AbortController().signal);
  assert.ok(snapshots.at(-1)?.some((item) => item.metadata.uid === "web-uid"));
});

test("NetworkPolicy agent starts watches without a prior snapshot and honors aborted initialization", async () => {
  const api = new PolicyApi();
  let syncCalls = 0;
  const backend: NetworkPolicyBackend = { async sync() { syncCalls += 1; } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  const controller = new AbortController();
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    assert.deepEqual(api.queries.get(paths.policies), {});
  } finally {
    controller.abort();
    await running;
  }

  const aborted = new AbortController();
  aborted.abort();
  const canceledAgent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await canceledAgent.initialize(aborted.signal);
  assert.equal(syncCalls, 0);
});

test("NetworkPolicy refreshes overlays for Pods without UIDs and leaves unchanged protected Pods alone", async () => {
  const api = new PolicyApi();
  const snapshots: KubernetesObject[][] = [];
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], {
    backend: { async sync(_policies, _namespaces, pods) { snapshots.push(structuredClone(pods)); } },
  });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  await agent.protectPod(pod, ["10.0.0.1"]);
  await agent.protectPod({ ...pod, metadata: { ...pod.metadata, name: "bare", uid: "bare-uid" }, spec: undefined }, ["10.0.0.2"]);
  assert.equal(snapshots.at(-1)?.some((item) => item.metadata.uid === "bare-uid"), true);
  const protectedSnapshotCount = snapshots.length;
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    const withoutUid: KubernetesObject = {
      apiVersion: "v1", kind: "Pod", metadata: { name: "no-uid", namespace: "default", labels: { app: "client" } },
      spec: { nodeName: "worker" }, status: { podIP: "10.0.0.3" },
    };
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: withoutUid });
    await waitFor(() => api.listeners.has(paths.pods));
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: withoutUid });
    await waitFor(() => api.listeners.has(paths.pods));
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: pod });
    await waitFor(() => api.listeners.has(paths.pods));
    api.listeners.get(paths.pods)?.({ type: "DELETED", object: pod });
    await waitFor(() => api.listeners.has(paths.pods));
    assert.equal(snapshots.length, protectedSnapshotCount + 2);
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy coalesced sync skips a backend call after every caller is canceled", async () => {
  const api = new PolicyApi();
  let syncCalls = 0;
  const backend: NetworkPolicyBackend = { async sync() { syncCalls += 1; } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await agent.initialize(new AbortController().signal);
  const first = new AbortController(), second = new AbortController();
  const one = { ...pod, metadata: { ...pod.metadata, name: "one", uid: "one" } };
  const two = { ...pod, metadata: { ...pod.metadata, name: "two", uid: "two" } };
  const pending = [agent.protectPod(one, ["10.0.0.4"], first.signal), agent.protectPod(two, ["10.0.0.5"], second.signal)];
  first.abort();
  second.abort();
  assert.deepEqual((await Promise.allSettled(pending)).map((result) => result.status), ["rejected", "rejected"]);
  assert.equal(syncCalls, 1);
});

test("NetworkPolicy watch yields after 256 bookmark events and checks shutdown", async () => {
  const api = new PolicyApi();
  api.versionEvents = false;
  const controller = new AbortController();
  const originalSetImmediate = globalThis.setImmediate;
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    for (let index = 0; index < 256; index++) {
      await waitFor(() => api.listeners.has(paths.policies));
      api.listeners.get(paths.policies)?.({
        type: "BOOKMARK",
        object: { metadata: { resourceVersion: String(index + 4) } } as KubernetesObject,
      });
      if (index === 255) {
        globalThis.setImmediate = ((...args: Parameters<typeof setImmediate>) => {
          controller.abort();
          return originalSetImmediate(...args);
        }) as typeof setImmediate;
      }
    }
    await running;
  } finally {
    globalThis.setImmediate = originalSetImmediate;
    controller.abort();
    await running;
  }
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

test("NetworkPolicy batches watch changes and waits for Pod protection", async () => {
  const api = new PolicyApi(), snapshots: KubernetesObject[][] = [];
  let releaseFirst!: () => void, releaseSecond!: () => void;
  const first = new Promise<void>((resolve) => { releaseFirst = resolve; });
  const second = new Promise<void>((resolve) => { releaseSecond = resolve; });
  const backend: NetworkPolicyBackend = { async sync(_policies, _namespaces, pods) {
    snapshots.push(structuredClone(pods));
    if (snapshots.length === 2) await first;
    if (snapshots.length === 3) await second;
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  let protection: Promise<void> | undefined;
  try {
    await waitFor(() => api.listeners.size === 3);
    const update = (app: string): KubernetesObject => ({ ...pod, metadata: { ...pod.metadata, labels: { app } } });
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: update("first") });
    await waitFor(() => snapshots.length === 2 && api.listeners.has(paths.pods));
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: update("second") });
    await waitFor(() => api.listeners.has(paths.pods));
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: update("latest") });
    await waitFor(() => api.listeners.has(paths.pods));

    let protectedPod = false;
    const newPod = { ...pod, metadata: { ...pod.metadata, name: "new", uid: "new-uid" } };
    protection = agent.protectPod(newPod, ["10.0.0.9"]).then(() => { protectedPod = true; });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(protectedPod, false);
    assert.equal(snapshots.length, 2);
    releaseFirst();
    await waitFor(() => snapshots.length >= 3);
    assert.equal(protectedPod, false);
    assert.ok(snapshots[2]?.some((item) => item.metadata.uid === "new-uid" && item.status?.podIP === "10.0.0.9"));
    assert.ok(snapshots[2]?.some((item) => item.metadata.uid === "web-uid" && item.metadata.labels?.app === "latest"));
    releaseSecond();
    await protection;
    assert.equal(protectedPod, true);
  } finally {
    releaseFirst();
    releaseSecond();
    await protection;
    controller.abort();
    await running;
  }
});

test("NetworkPolicy projects watched Pods while retaining protected addresses", async () => {
  const api = new PolicyApi(), snapshots: KubernetesObject[][] = [];
  const backend: NetworkPolicyBackend = { podProjection: "network-policy", async sync(_policies, _namespaces, pods) {
    snapshots.push(structuredClone(pods));
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  await agent.protectPod(pod, ["10.0.0.1"]);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    const updated = { ...pod, metadata: { ...pod.metadata, labels: { app: "updated" }, annotations: { note: "payload" } },
      spec: { ...pod.spec, volumes: [{ name: "data" }], containers: [{ name: "web", image: "example",
        env: [{ name: "KEY", value: "payload" }], ports: [{ name: "http", containerPort: 8080 }] }] },
      status: { podIP: "10.0.0.2", containerStatuses: [{ imageID: "payload" }] } };
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: updated });
    await waitFor(() => snapshots.at(-1)?.[0]?.metadata.labels?.app === "updated");
    const projected = snapshots.at(-1)?.[0];
    assert.equal(projected?.status?.podIP, "10.0.0.1");
    assert.equal(projected?.metadata.annotations, undefined);
    assert.equal(projected?.spec?.volumes, undefined);
    assert.equal(projected?.status?.containerStatuses, undefined);
    assert.deepEqual(projected?.spec?.containers, [{ name: "web", ports: [{ name: "http", protocol: undefined, containerPort: 8080 }] }]);
  } finally { controller.abort(); await running; }
});

test("NetworkPolicy coalesced protection respects each caller's cancellation and failure", async () => {
  const api = new PolicyApi();
  let calls = 0, release!: () => void, fail = false;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const backend: NetworkPolicyBackend = { async sync() {
    if (++calls === 2) await gate;
    if (fail) throw new Error("backend unavailable");
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await agent.initialize(new AbortController().signal);
  const first = agent.protectPod(pod, ["10.0.0.1"]);
  await waitFor(() => calls === 2);
  const canceled = new AbortController();
  const another = (uid: string): KubernetesObject => ({ ...pod, metadata: { ...pod.metadata, name: uid, uid } });
  const results = Promise.allSettled([
    agent.protectPod(another("canceled"), ["10.0.0.2"], canceled.signal),
    agent.protectPod(another("valid"), ["10.0.0.3"]),
  ]);
  canceled.abort();
  release();
  await first;
  assert.deepEqual((await results).map((result) => result.status), ["rejected", "fulfilled"]);
  assert.equal(calls, 3);

  fail = true;
  const failed = await Promise.allSettled([
    agent.protectPod(another("one"), ["10.0.0.4"]),
    agent.protectPod(another("two"), ["10.0.0.5"]),
  ]);
  assert.deepEqual(failed.map((result) => result.status), ["rejected", "rejected"]);
  assert.equal(calls, 4);
  fail = false;
  await agent.protectPod(another("two"), ["10.0.0.5"]);
  assert.equal(calls, 5);
});

test("NetworkPolicy shutdown waits for an in-flight watch reconciliation", async () => {
  const api = new PolicyApi();
  let calls = 0, release!: () => void;
  const gate = new Promise<void>((resolve) => { release = resolve; });
  const backend: NetworkPolicyBackend = { async sync() { if (++calls === 2) await gate; } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  const controller = new AbortController();
  await agent.initialize(controller.signal);
  let stopped = false;
  const running = agent.run(controller.signal).then(() => { stopped = true; });
  try {
    await waitFor(() => api.listeners.size === 3);
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: { ...pod, status: { podIP: "10.0.0.2" } } });
    await waitFor(() => calls === 2);
    controller.abort();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(stopped, false);
    release();
    await running;
    assert.equal(stopped, true);
  } finally { release(); controller.abort(); await running; }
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

test("NetworkPolicy backs off repeated expiration until the watch makes progress", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const api = new PolicyApi(), controller = new AbortController();
  const expired = new KubernetesApiError(410, "Expired", "resource version expired");
  api.watchFailures.set(paths.policies, [expired, expired, expired]);
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  const advance = async (ms: number) => {
    context.mock.timers.tick(ms);
    await new Promise(resolve => setImmediate(resolve));
    return api.watchCalls.get(paths.policies);
  };
  try {
    assert.equal(await advance(0), 2);
    assert.equal(await advance(249), 2);
    assert.equal(await advance(1), 3);
    assert.equal(await advance(499), 3);
    assert.equal(await advance(1), 4);
    api.listeners.get(paths.policies)?.({ type: "BOOKMARK", object: { metadata: { resourceVersion: "5" } } });
    await advance(0);
    api.watchFailures.set(paths.policies, [expired]);
    api.listeners.get(paths.policies)?.(undefined);
    assert.equal(await advance(0), 6);
  } finally { controller.abort(); await running; }
});

test("NetworkPolicy keeps healthy watches open until the safety relist", async (context) => {
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const api = new PolicyApi(), controller = new AbortController();
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(api.listeners.size, 3);
    context.mock.timers.tick(300_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(api.listCalls.get(paths.pods), 1);
    context.mock.timers.tick(3_300_000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(api.listCalls.get(paths.pods), 2);
    assert.equal(api.listCalls.get(paths.policies), 2);
    assert.equal(api.listCalls.get(paths.namespaces), 2);
  } finally { controller.abort(); await running; }
});

test("NetworkPolicy relists when a watch event has an uncertain resource version", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const api = new PolicyApi(), controller = new AbortController(), snapshots: KubernetesObject[][] = [];
  api.versionEvents = false;
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], {
    backend: { async sync(_policies, _namespaces, pods) { snapshots.push(structuredClone(pods)); } },
  });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    api.listeners.get(paths.pods)?.({ type: "MODIFIED", object: { ...pod, metadata: { ...pod.metadata, labels: { app: "unversioned" } } } });
    await waitFor(() => (api.listCalls.get(paths.pods) ?? 0) >= 2 && api.listeners.has(paths.pods));
    assert.ok(snapshots.every((pods) => pods[0]?.metadata.labels?.app === "web"));
  } finally { controller.abort(); await running; }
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

test("NetworkPolicy exits a failed relist reconciliation after shutdown", async (context) => {
  context.mock.method(console, "error", () => undefined);
  const api = new PolicyApi();
  const controller = new AbortController();
  let syncCalls = 0;
  const backend: NetworkPolicyBackend = { async sync() {
    syncCalls += 1;
    if (syncCalls === 2) {
      controller.abort();
      throw new Error("relist reconciliation failed");
    }
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  await waitFor(() => api.listeners.size === 3);
  api.listeners.get(paths.policies)?.(undefined);
  await running;
  assert.equal(syncCalls, 2);
});

test("NetworkPolicy exits a relist after the API aborts during a failed list", async (context) => {
  const api = new PolicyApi();
  const controller = new AbortController();
  const originalList = api.list.bind(api);
  let failRelist = false;
  context.mock.method(api, "list", async (path: string) => {
    if (failRelist && new URL(path, "http://localhost").pathname === paths.policies) {
      controller.abort();
      throw new Error("relist list failed");
    }
    return originalList(path);
  });
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  const running = agent.run(controller.signal);
  await waitFor(() => api.listeners.size === 3);
  failRelist = true;
  api.listeners.get(paths.policies)?.(undefined);
  await running;
});

test("NetworkPolicy watch contains state-update errors and continues after a relist", async (context) => {
  const api = new PolicyApi();
  const controller = new AbortController();
  const messages: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => { messages.push(args); });
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    const spec: Record<string, unknown> = { ...(policy.spec as Record<string, unknown>) };
    spec.cycle = spec;
    api.listeners.get(paths.policies)?.({ type: "MODIFIED", object: { ...policy, spec } });
    await waitFor(() => messages.some((args) => args[0] === "NetworkPolicy state update failed"));
    await waitFor(() => (api.watchCalls.get(paths.policies) ?? 0) >= 2);
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy exits a watch when the API aborts during a yielded event", async () => {
  const controller = new AbortController();
  const api = {
    async list() { return { metadata: { resourceVersion: "1" }, items: [] }; },
    async *watch(path: string): AsyncGenerator<KubernetesWatchEvent> {
      if (path === paths.policies) {
        controller.abort();
        yield { type: "BOOKMARK", object: { metadata: { resourceVersion: "2" } } };
        return;
      }
      if (!controller.signal.aborted) {
        await new Promise<void>((resolve) => controller.signal.addEventListener("abort", () => resolve(), { once: true }));
      }
    },
  };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  await agent.run(controller.signal);
  assert.equal(controller.signal.aborted, true);
});

test("NetworkPolicy ignores update errors raised after watch shutdown", async () => {
  const api = new PolicyApi();
  const controller = new AbortController();
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    const spec = { toJSON() {
      controller.abort();
      throw new Error("state update interrupted");
    } };
    api.listeners.get(paths.policies)?.({ type: "MODIFIED", object: { ...policy, spec } });
    await running;
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy skips watch synchronization when an update aborts mid-fingerprint", async () => {
  const api = new PolicyApi();
  const controller = new AbortController();
  let syncCalls = 0;
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], {
    backend: { async sync() { syncCalls += 1; } },
  });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    const spec = { toJSON: () => {
      controller.abort();
      return { podSelector: { matchLabels: { app: "web" } }, policyTypes: ["Egress"] };
    } };
    api.listeners.get(paths.policies)?.({ type: "MODIFIED", object: { ...policy, spec } });
    await running;
    assert.equal(syncCalls, 1);
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy watch retry wait resolves when logging aborts the agent", async (context) => {
  const api = new PolicyApi();
  api.watchFailures.set(paths.policies, [new Error("temporary watch failure")]);
  const controller = new AbortController();
  context.mock.method(console, "error", (...args: unknown[]) => {
    if (args[0] === "NetworkPolicy watch failed") controller.abort();
  });
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  await agent.initialize(controller.signal);
  await agent.run(controller.signal);
  assert.equal(controller.signal.aborted, true);
});

test("NetworkPolicy suppresses reconciliation errors after aborting an in-flight watch sync", async () => {
  const api = new PolicyApi();
  const controller = new AbortController();
  let syncCalls = 0;
  let rejectSync!: (error: Error) => void;
  let markSyncStarted!: () => void;
  const syncStarted = new Promise<void>((resolve) => { markSyncStarted = resolve; });
  const backend: NetworkPolicyBackend = { async sync() {
    syncCalls += 1;
    if (syncCalls === 2) {
      markSyncStarted();
      await new Promise<void>((_resolve, reject) => { rejectSync = reject; });
    }
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  await waitFor(() => api.listeners.size === 3);
  const changed = { ...policy, spec: { ...policy.spec, policyTypes: ["Ingress", "Egress"] } };
  api.listeners.get(paths.policies)?.({ type: "MODIFIED", object: changed });
  await syncStarted;
  controller.abort();
  rejectSync(new Error("backend rejected during shutdown"));
  await running;
  assert.equal(syncCalls, 2);
});

test("NetworkPolicy exits when a failed watch is aborted before retry", async () => {
  const controller = new AbortController();
  const api = {
    async list() { return { metadata: { resourceVersion: "1" }, items: [] }; },
    async *watch(path: string, _query: Record<string, string>, signal: AbortSignal): AsyncGenerator<KubernetesWatchEvent> {
      if (path === paths.policies) {
        controller.abort();
        throw new Error("watch ended during shutdown");
      }
      if (!signal.aborted) {
        await new Promise<void>((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
      }
      yield { type: "BOOKMARK", object: { metadata: { resourceVersion: "1" } } };
    },
  };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend: { async sync() {} } });
  await agent.run(controller.signal);
  assert.equal(controller.signal.aborted, true);
});

test("NetworkPolicy ignores repeated retry requests and stops an aborted retry timer", async (context) => {
  const api = new PolicyApi();
  const controller = new AbortController();
  let syncCalls = 0;
  const failures: unknown[][] = [];
  context.mock.method(console, "error", (...args: unknown[]) => {
    if (args[0] === "NetworkPolicy watch reconciliation failed") failures.push(args);
  });
  const backend: NetworkPolicyBackend = { async sync() {
    syncCalls += 1;
    if (syncCalls === 2 || syncCalls === 3) throw new Error("temporary backend failure");
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  try {
    await waitFor(() => api.listeners.size === 3);
    api.listeners.get(paths.policies)?.({ type: "MODIFIED", object: {
      ...policy, spec: { ...policy.spec, policyTypes: ["Egress"] },
    } });
    await waitFor(() => failures.length === 1 && api.listeners.has(paths.policies));
    api.listeners.get(paths.policies)?.({ type: "MODIFIED", object: {
      ...policy, spec: { ...policy.spec, policyTypes: ["Ingress", "Egress"] },
    } });
    await waitFor(() => failures.length === 2 && api.listeners.has(paths.policies));
    controller.abort();
    await running;
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(syncCalls, 3);
  } finally {
    controller.abort();
    await running;
  }
});

test("NetworkPolicy suppresses failures from an in-flight scheduled retry after shutdown", async (context) => {
  const api = new PolicyApi();
  const controller = new AbortController();
  const messages: unknown[][] = [];
  let syncCalls = 0;
  let markRetryStarted!: () => void;
  let rejectRetry!: (error: Error) => void;
  const retryStarted = new Promise<void>((resolve) => { markRetryStarted = resolve; });
  context.mock.method(console, "error", (...args: unknown[]) => {
    if (args[0] === "NetworkPolicy watch reconciliation failed") messages.push(args);
  });
  const backend: NetworkPolicyBackend = { async sync() {
    syncCalls += 1;
    if (syncCalls === 2) throw new Error("initial reconciliation failed");
    if (syncCalls === 3) {
      markRetryStarted();
      await new Promise<void>((_resolve, reject) => { rejectRetry = reject; });
    }
  } };
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], { backend });
  await agent.initialize(controller.signal);
  const running = agent.run(controller.signal);
  await waitFor(() => api.listeners.size === 3);
  api.listeners.get(paths.policies)?.({ type: "MODIFIED", object: {
    ...policy, spec: { ...policy.spec, policyTypes: ["Egress"] },
  } });
  await waitFor(() => messages.length === 1);
  await retryStarted;
  controller.abort();
  rejectRetry(new Error("scheduled retry failed during shutdown"));
  await running;
  assert.equal(syncCalls, 3);
});

test("NetworkPolicy restarts a coalesced sync requested as its task finishes", async () => {
  const api = new PolicyApi();
  const agent = new NetworkPolicyAgent(api as unknown as KubernetesApiClient, "worker", [], {
    backend: { async sync() {} },
  });
  const internal = agent as unknown as {
    requestWatchSync(signal: AbortSignal): void;
    sync(signal?: AbortSignal): Promise<void>;
    watchSyncTask: Promise<void> | undefined;
  };
  const controller = new AbortController();
  let completeFirstSync!: () => void;
  let markFirstSyncStarted!: () => void;
  const firstSyncStarted = new Promise<void>((resolve) => { markFirstSyncStarted = resolve; });
  const firstSync = new Promise<void>((resolve) => { completeFirstSync = resolve; });
  let syncCalls = 0;
  internal.sync = () => {
    syncCalls += 1;
    if (syncCalls === 1) {
      markFirstSyncStarted();
      return firstSync;
    }
    return Promise.resolve();
  };

  internal.requestWatchSync(controller.signal);
  await firstSyncStarted;
  firstSync.then(() => internal.requestWatchSync(controller.signal));
  completeFirstSync();
  await waitFor(() => syncCalls === 2 && internal.watchSyncTask === undefined);
  controller.abort();
  assert.equal(syncCalls, 2);
});
