import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("FlowSchema updates reject an invalid matching precedence through the API", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } | string | null } }).server;
  const address = native.address();
  assert.ok(address !== null && typeof address !== "string");
  const url = "http://127.0.0.1:" + address.port + "/apis/flowcontrol.apiserver.k8s.io/v1/flowschemas";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const created = await fetch(url, { method: "POST", headers, body: JSON.stringify({
      apiVersion: "flowcontrol.apiserver.k8s.io/v1", kind: "FlowSchema", metadata: { name: "coverage-example" },
      spec: { matchingPrecedence: 100, distinguisherMethod: { type: "ByUser" },
        priorityLevelConfiguration: { name: "exempt" }, rules: [{ subjects: [{ kind: "User", user: { name: "alice" } }],
          resourceRules: [{ verbs: ["get"], apiGroups: [""], resources: ["pods"], clusterScope: true }] }] },
    }) });
    assert.equal(created.status, 201, await created.clone().text());
    const candidate = await created.json() as KubernetesObject;
    delete candidate.metadata.resourceVersion;
    (candidate.spec as Record<string, unknown>).matchingPrecedence = 10_001;

    const updated = await fetch(url + "/coverage-example", { method: "PUT", headers, body: JSON.stringify(candidate) });
    assert.equal(updated.status, 422, await updated.clone().text());
    const error = await updated.json() as { details?: { causes?: Array<{ field?: string }> } };
    assert.ok(error.details?.causes?.some((cause) => cause.field === "spec.matchingPrecedence"));
  } finally { await server.close(); }
});
