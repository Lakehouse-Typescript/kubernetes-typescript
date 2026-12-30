import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { validatePodSpecUpdate } from "../../src/server/pod-update-validation.js";

function pod(spec: Record<string, unknown> = {}): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name: "p" },
    spec: { containers: [{ name: "app", image: "app:v1" }], ...spec } };
}

function rejected(next: KubernetesObject, old: KubernetesObject): void {
  assert.throws(() => validatePodSpecUpdate(next, old), (error: unknown) => error instanceof ApiError && error.reason === "Invalid");
}

test("Pod updates allow images and decreasing deadlines while protecting other fields", () => {
  const old = pod({ activeDeadlineSeconds: 60 });
  validatePodSpecUpdate(pod({ containers: [{ name: "app", image: "app:v2" }], activeDeadlineSeconds: 30 }), old);
  rejected(pod({ activeDeadlineSeconds: 61 }), old);
  rejected(pod(), old);
  rejected(pod({ activeDeadlineSeconds: 60, nodeName: "other" }), old);
  rejected(pod({ containers: [{ name: "app", image: "app:v1", command: ["other"] }], activeDeadlineSeconds: 60 }), old);
  rejected(pod({ containers: [{ name: "app", image: " app:v2" }], activeDeadlineSeconds: 60 }), old);
  rejected(pod({ containers: [], activeDeadlineSeconds: 60 }), old);
});

test("scheduling gates can be removed and gated node constraints can be tightened", () => {
  const term = { matchExpressions: [{ key: "zone", operator: "In", values: ["a"] }] };
  const affinity = (terms: unknown[]) => ({ nodeAffinity: {
    requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: terms },
  } });
  const old = pod({ schedulingGates: [{ name: "example.com/hold" }], nodeSelector: { pool: "a" }, affinity: affinity([term]) });
  const tightened = { matchExpressions: [...term.matchExpressions, { key: "disk", operator: "In", values: ["ssd"] }] };
  validatePodSpecUpdate(pod({ nodeSelector: { pool: "a", zone: "a" }, affinity: affinity([tightened]) }), old);
  rejected(pod({ schedulingGates: [{ name: "example.com/new" }], nodeSelector: { pool: "a" }, affinity: affinity([term]) }), old);
  rejected(pod({ nodeSelector: { pool: "b" }, affinity: affinity([term]) }), old);
  rejected(pod({ nodeSelector: { pool: "a" }, affinity: affinity([{ matchExpressions: [] }]) }), old);
  rejected(pod({ nodeSelector: { pool: "a", zone: "a" }, affinity: affinity([term]) }),
    pod({ nodeSelector: { pool: "a" }, affinity: affinity([term]) }));
});

test("Pod API accepts image updates and rejects changes to immutable fields", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/api/v1/namespaces/default/pods";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const created = await fetch(base, { method: "POST", headers, body: JSON.stringify(pod()) });
    assert.equal(created.status, 201);
    const patch = (spec: unknown) => fetch(base + "/p", { method: "PATCH",
      headers: { ...headers, "content-type": "application/strategic-merge-patch+json" }, body: JSON.stringify({ spec }) });
    assert.equal((await patch({ containers: [{ name: "app", image: "app:v2" }] })).status, 200);
    assert.equal((await patch({ nodeName: "other" })).status, 422);
    assert.equal((await patch({ containers: [{ name: "app", image: "app:v2", command: ["other"] }] })).status, 422);
  } finally { await server.close(); await server.store.close?.(); }
});

test("Pod resize updates resources while preserving the rest of the Pod", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/api/v1/namespaces/default/pods";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const created = await fetch(base, { method: "POST", headers, body: JSON.stringify(pod({
      containers: [{ name: "app", image: "app:v1", resources: { requests: { cpu: "100m", memory: "64Mi" } } }],
      resources: { requests: { cpu: "100m", memory: "64Mi" } },
    })) });
    assert.equal(created.status, 201, await created.clone().text());
    const original = await created.json() as KubernetesObject;
    const candidate = structuredClone(original);
    const candidateSpec = candidate.spec as Record<string, unknown>;
    delete candidateSpec.resources;
    const containers = candidateSpec.containers as Array<Record<string, unknown>>;
    containers[0]!.image = "app:v2";
    containers[0]!.resources = { requests: { cpu: "200m", memory: "64Mi" } };

    const resized = await fetch(base + "/p/resize", { method: "PUT", headers, body: JSON.stringify(candidate) });
    assert.equal(resized.status, 200, await resized.clone().text());
    const result = await resized.json() as KubernetesObject;
    const resultSpec = result.spec as Record<string, unknown>;
    const resultContainers = resultSpec.containers as Array<Record<string, unknown>>;
    assert.equal(resultContainers[0]?.image, "app:v1");
    assert.deepEqual(resultContainers[0]?.resources, { requests: { cpu: "200m", memory: "64Mi" } });
    assert.deepEqual(resultSpec.resources, (original.spec as Record<string, unknown>).resources);
    assert.deepEqual(result.status, original.status);
  } finally { await server.close(); await server.store.close?.(); }
});

test("ordinary Pod updates preserve stored Pod-level resources", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/api/v1/namespaces/default/pods";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const created = await fetch(base, { method: "POST", headers, body: JSON.stringify(pod({
      containers: [{ name: "app", image: "app:v1" }],
      resources: { requests: { cpu: "500m", memory: "128Mi" } },
    })) });
    assert.equal(created.status, 201, await created.clone().text());
    const candidate = await created.json() as KubernetesObject;
    const originalResources = structuredClone(candidate.spec?.resources);
    const candidateSpec = candidate.spec as Record<string, unknown>;
    delete candidateSpec.resources;
    (candidateSpec.containers as Array<Record<string, unknown>>)[0]!.image = "app:v2";

    const updated = await fetch(base + "/p", { method: "PUT", headers, body: JSON.stringify(candidate) });
    assert.equal(updated.status, 200, await updated.clone().text());
    const result = await updated.json() as KubernetesObject;
    assert.deepEqual(result.spec?.resources, originalResources);
    assert.equal((result.spec?.containers as Array<Record<string, unknown>>)[0]?.image, "app:v2");
  } finally { await server.close(); await server.store.close?.(); }
});
