import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../src/api/errors.js";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";

const registry = new ResourceRegistry();
const nodes = registry.getByPlural("nodes")!;
const pods = registry.getByPlural("pods")!;
const runtimeClasses = registry.getByPlural("runtimeclasses", "node.k8s.io", "v1")!;

function invalidField(action: () => unknown, field: string): void {
  assert.throws(action, (error: unknown) => error instanceof ApiError && error.reason === "Invalid" &&
    !!error.details.causes?.some((cause) => cause.field === field));
}

test("Node taints validate keys, values, effects and unique key-effect pairs", () => {
  const create = (taints: unknown) => normalizeObject({
    metadata: { name: "worker" }, spec: { taints },
  }, nodes, undefined);
  create([{ key: "example.com/maintenance", effect: "NoExecute", value: "planned" },
    { key: "example.com/maintenance", effect: "NoSchedule" }]);
  invalidField(() => create([{ key: "invalid key", effect: "NoSchedule" }]), "spec.taints[0].key");
  invalidField(() => create([{ key: "key", effect: "Bad" }]), "spec.taints[0].effect");
  invalidField(() => create([{ key: "key", effect: "NoExecute", value: "bad value" }]), "spec.taints[0].value");
  invalidField(() => create([{ key: "key", effect: "NoExecute" }, { key: "key", effect: "NoExecute" }]), "spec.taints[1]");
});

test("Pod and RuntimeClass tolerations enforce operators and effect constraints", () => {
  const create = (tolerations: unknown) => normalizeObject({
    metadata: { name: "p" }, spec: { containers: [{ name: "c", image: "example" }], tolerations },
  }, pods, "default");
  create([{ operator: "Exists" }, { key: "example.com/key", value: "v", effect: "NoExecute", tolerationSeconds: -1 }]);
  invalidField(() => create([{ operator: "Equal" }]), "spec.tolerations[0].operator");
  invalidField(() => create([{ key: "key", operator: "Exists", value: "v" }]), "spec.tolerations[0].value");
  invalidField(() => create([{ key: "key", effect: "NoSchedule", tolerationSeconds: 10 }]), "spec.tolerations[0].effect");
  invalidField(() => create([{ key: "key", operator: "Gt", value: "1" }]), "spec.tolerations[0].operator");
  invalidField(() => normalizeObject({ metadata: { name: "runtime" }, handler: "runc",
    scheduling: { tolerations: [{ key: "key", operator: "Invalid" }] } }, runtimeClasses, undefined),
  "scheduling.tolerations[0].operator");
});

test("Pod updates can add tolerations and change seconds while retaining existing identities", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/api/v1/namespaces/default/pods";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  const custom = { key: "maintenance", operator: "Exists", effect: "NoExecute", tolerationSeconds: 5 };
  try {
    const created = await fetch(base, { method: "POST", headers, body: JSON.stringify({
      apiVersion: "v1", kind: "Pod", metadata: { name: "p" },
      spec: { containers: [{ name: "c", image: "example" }], tolerations: [custom] },
    }) });
    assert.equal(created.status, 201, await created.clone().text());
    const result = await created.json() as { spec: { tolerations: Array<Record<string, unknown>> } };
    const tolerations = result.spec.tolerations;
    assert.equal(tolerations.length, 3);
    const patch = (items: unknown[]) => fetch(base + "/p", { method: "PATCH",
      headers: { ...headers, "content-type": "application/merge-patch+json" },
      body: JSON.stringify({ spec: { tolerations: items } }) });
    assert.equal((await patch([{ ...custom, tolerationSeconds: 20 }, ...tolerations.slice(1),
      { key: "another", operator: "Exists" }])).status, 200);
    assert.equal((await patch(tolerations.slice(1))).status, 422);
  } finally { await server.close(); await server.store.close?.(); }
});
