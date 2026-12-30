import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../../../src/api/json.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("built-in status updates follow their metadata and spec strategies", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const request = async (path: string, method: string, body: unknown) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, { method,
      headers: { authorization: "Bearer test",
        "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
      body: JSON.stringify(body) });
    const result = record(await response.json());
    assert.ok(response.ok, `${response.status}: ${JSON.stringify(result)}`);
    return result;
  };
  const jobs = "/apis/batch/v1/namespaces/default/jobs";
  try {
    await request(jobs, "POST", { apiVersion: "batch/v1", kind: "Job", metadata: { name: "work" },
      spec: { parallelism: 2, template: { spec: { restartPolicy: "Never",
        containers: [{ name: "work", image: "example" }] } } } });
    const updated = await request(jobs + "/work/status", "PATCH", {
      metadata: { annotations: { patchedstatus: "true" }, labels: { team: "example" } },
      spec: { parallelism: 9 }, status: { conditions: [{ type: "CustomCondition", status: "True" }] },
    });
    assert.equal(record(record(updated?.metadata)?.annotations)?.patchedstatus, "true");
    assert.equal(record(record(updated?.metadata)?.labels)?.team, "example");
    assert.equal(record(updated?.spec)?.parallelism, 2);
    assert.ok(record(updated?.status)?.conditions);
    const pods = "/api/v1/namespaces/default/pods";
    const owner = { apiVersion: "batch/v1", kind: "Job", name: "work", uid: "job-uid", controller: true };
    await request(pods, "POST", { apiVersion: "v1", kind: "Pod",
      metadata: { name: "task", ownerReferences: [owner] },
      spec: { containers: [{ name: "task", image: "example" }] } });
    const pod = await request(pods + "/task/status", "PATCH", {
      metadata: { annotations: { updated: "true" }, ownerReferences: [] }, status: { phase: "Running" },
    });
    assert.deepEqual(record(pod?.metadata)?.ownerReferences, [owner]);
    assert.equal(record(record(pod?.metadata)?.annotations)?.updated, "true");
    const deployments = "/apis/apps/v1/namespaces/default/deployments";
    await request(deployments, "POST", { apiVersion: "apps/v1", kind: "Deployment",
      metadata: { name: "web", labels: { team: "original" } },
      spec: { selector: { matchLabels: { app: "web" } }, template: { metadata: { labels: { app: "web" } },
        spec: { containers: [{ name: "web", image: "example" }] } } } });
    const deployment = await request(deployments + "/web/status", "PATCH", {
      metadata: { labels: { team: "changed" }, annotations: { updated: "true" } }, status: { replicas: 1 },
    });
    assert.equal(record(record(deployment?.metadata)?.labels)?.team, "original");
    assert.equal(record(record(deployment?.metadata)?.annotations)?.updated, "true");
  } finally {
    await server.close();
  }
});
