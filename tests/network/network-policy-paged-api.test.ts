import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubernetesApiClient, type KubernetesList } from "../../src/node/kubernetes-api-client.js";
import { NetworkPolicyAgent, type NetworkPolicyBackend } from "../../src/node/network-policy-agent.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("NetworkPolicy reads complete policy, Namespace and Pod snapshots over the API", { timeout: 60_000 }, async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resource = registry.getByPlural("pods");
  assert.ok(resource);
  const pod = (index: number): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: {
    name: `pod-${String(index).padStart(3, "0")}`, namespace: "default", uid: `uid-${index}`, labels: { app: "web" },
  }, spec: { nodeName: "worker", containers: [{ name: "app", image: "example", env: [{ name: "KEY", value: "payload" }],
    ports: [{ name: "http", containerPort: 8080 }] }] }, status: { podIP: `10.0.${index >> 8}.${index & 255}` } });
  const namespaces = registry.getByPlural("namespaces")!;
  const policies = registry.getByPlural("networkpolicies", "networking.k8s.io")!;
  for (let index = 0; index < 501; index++) {
    const name = "tenant-" + index;
    await store.create(namespaces, { apiVersion: "v1", kind: "Namespace", metadata: { name } });
    await store.create(policies, { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
      metadata: { namespace: name, name: "web" }, spec: { podSelector: {} } });
    await store.create(resource, pod(index));
  }
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, registry, store, bearerToken: "admin-token" });
  try {
    await server.listen();
    const address = (server as unknown as { server: { address(): { port: number } | string | null } }).server.address();
    assert.ok(address !== null && typeof address !== "string");
    const client = new KubernetesApiClient(`http://127.0.0.1:${address.port}`, "admin-token");
    const list = client.list.bind(client), revisions: string[] = [];
    const continuations: string[] = [];
    client.list = async <T = KubernetesObject>(path: string, signal?: AbortSignal): Promise<KubernetesList<T>> => {
      const result = await list<T>(path, signal);
      const url = new URL(path, "http://localhost");
      if (url.searchParams.has("continue")) continuations.push(url.pathname);
      if (url.pathname === "/api/v1/pods") {
        revisions.push(result.metadata?.resourceVersion ?? "");
        if (revisions.length === 1) await store.create(resource, pod(999));
      }
      return result;
    };
    let snapshot: KubernetesObject[] = [];
    const backend: NetworkPolicyBackend = { podProjection: "network-policy", async sync(policies, namespaces, pods) {
      const tenants = [...namespaces.keys()].filter(name => name.startsWith("tenant-"));
      assert.equal(tenants.length, 501);
      assert.deepEqual(policies.map(policy => policy.namespace).sort(), tenants.sort());
      snapshot = pods;
    } };
    await new NetworkPolicyAgent(client, "worker", [], { backend }).initialize(new AbortController().signal);
    assert.deepEqual(continuations.sort(), ["/api/v1/namespaces", "/api/v1/pods", "/apis/networking.k8s.io/v1/networkpolicies"]);
    assert.equal(revisions.length, 2);
    assert.ok(revisions[0]);
    assert.equal(revisions[0], revisions[1]);
    assert.equal(snapshot.length, 501);
    assert.ok(!snapshot.some((item) => item.metadata.uid === "uid-999"));
    assert.equal((snapshot[0]?.spec?.containers as Array<Record<string, unknown>>)[0]?.env, undefined);
  } finally { await server.close(); await store.close(); }
});
