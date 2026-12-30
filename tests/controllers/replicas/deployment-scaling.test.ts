import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../../../src/api/json.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("scales active ReplicaSets proportionally during and while pausing a rollout", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/apis/apps/v1/namespaces/default`;
  const stop = new AbortController();
  let controller: Promise<void> | undefined;
  const create = async (path: string, body: unknown) => {
    const response = await fetch(base + path, { method: "POST", headers: {
      authorization: "Bearer test", "content-type": "application/json",
    }, body: JSON.stringify(body) });
    assert.equal(response.status, 201, await response.clone().text());
    return record(await response.json())!;
  };
  const cases: Array<{
    name: string;
    desired: number;
    paused: boolean;
    maxSurge: number | string;
    maxUnavailable: number | string;
    maxReplicas: number;
    sizes?: number[];
  }> = [
    { name: "up", desired: 30, paused: false, maxSurge: 3, maxUnavailable: 2, maxReplicas: 33, sizes: [20, 13] },
    { name: "paused-up", desired: 30, paused: true, maxSurge: 3, maxUnavailable: 2, maxReplicas: 33, sizes: [20, 13] },
    { name: "paused-down", desired: 4, paused: true, maxSurge: 3, maxUnavailable: 2, maxReplicas: 7, sizes: [4, 3] },
    { name: "zero", desired: 0, paused: true, maxSurge: 3, maxUnavailable: 2, maxReplicas: 3, sizes: [0, 0] },
    { name: "percentage-rounding", desired: 7, paused: true, maxSurge: "25%", maxUnavailable: "25%", maxReplicas: 9 },
  ];
  try {
    for (const { name, desired, paused, maxSurge, maxUnavailable } of cases) {
      const template = (image: string) => ({ metadata: { labels: { app: name } },
        spec: { containers: [{ name: "web", image }] } });
      const selector = { matchLabels: { app: name } };
      const deployment = await create("/deployments", { apiVersion: "apps/v1", kind: "Deployment",
        metadata: { name }, spec: { replicas: desired, paused, selector, template: template("new"),
          strategy: { type: "RollingUpdate", rollingUpdate: { maxSurge, maxUnavailable } } } });
      const owner = { apiVersion: "apps/v1", kind: "Deployment", name,
        uid: record(deployment.metadata)?.uid, controller: true };
      for (const [index, image, replicas] of [[0, "old", 8], [1, "new", 5]] as const) {
        await create("/replicasets", { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
          name: `${name}-${index}`, labels: { app: name }, ownerReferences: [owner], annotations: {
            "deployment.kubernetes.io/revision": String(index + 1),
            "deployment.kubernetes.io/desired-replicas": "10", "deployment.kubernetes.io/max-replicas": "13",
          },
        }, spec: { replicas, selector, template: template(image) } });
      }
    }
    controller = new DeploymentController(server.controllerStore, server.registry).run(stop.signal);
    const resource = server.registry.getByPlural("replicasets", "apps", "v1")!;
    const deadline = Date.now() + 10_000;
    for (;;) {
      let ready = true;
      for (const { name, desired, sizes, maxReplicas } of cases) {
        for (let index = 0; index < 2; index += 1) {
          const set = await server.controllerStore.get(resource, "default", `${name}-${index}`);
          const annotations = record(set?.metadata.annotations);
          const expectedSize = sizes?.[index];
          if ((expectedSize !== undefined && record(set?.spec)?.replicas !== expectedSize) ||
            annotations?.["deployment.kubernetes.io/desired-replicas"] !== String(desired) ||
            annotations?.["deployment.kubernetes.io/max-replicas"] !== String(maxReplicas)) ready = false;
        }
      }
      if (ready) break;
      if (Date.now() > deadline) assert.fail("ReplicaSets did not reach their proportional sizes");
      await new Promise<void>((resolve) => setTimeout(resolve, 30));
    }
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});
