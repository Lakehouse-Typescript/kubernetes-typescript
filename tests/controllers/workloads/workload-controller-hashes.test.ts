import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../../../src/api/json.js";
import { DaemonSetController } from "../../../src/cluster/daemon-set-controller.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { StatefulSetController } from "../../../src/cluster/stateful-set-controller.js";
import { controllerPodTemplateHash, controllerRevisionHash, workloadRevisionData } from "../../../src/cluster/workload-hash.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("workload controllers resolve hash collisions and publish revision patches", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/apis/apps/v1/namespaces/default/";
  const stop = new AbortController();
  const controllers: Promise<void>[] = [];
  const create = async (plural: string, body: unknown) => {
    const response = await fetch(base + plural, {
      method: "POST", headers: { authorization: "Bearer test", "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    assert.equal(response.status, 201, await response.clone().text());
    return record(await response.json())!;
  };
  const workloads = [
    { kind: "Deployment", plural: "deployments", name: "deploy" },
    { kind: "DaemonSet", plural: "daemonsets", name: "daemon" },
    { kind: "StatefulSet", plural: "statefulsets", name: "stateful" },
  ];
  try {
    const templates = new Map<string, unknown>();
    for (const { kind, plural, name } of workloads) {
      const template = { metadata: { labels: { app: name } }, spec: { containers: [{ name: "web", image: "example:v1" }] } };
      const object = await create(plural, { apiVersion: "apps/v1", kind, metadata: { name }, spec: {
        selector: { matchLabels: { app: name } }, template,
        ...(kind === "DaemonSet" ? {} : { replicas: 0 }),
        ...(kind === "StatefulSet" ? { serviceName: name } : {}),
      } });
      const actual = record(object.spec)?.template;
      templates.set(name, actual);
      const hash = kind === "StatefulSet" ? controllerRevisionHash(workloadRevisionData(actual)) : controllerPodTemplateHash(actual);
      if (kind === "Deployment") {
        await create("replicasets", { apiVersion: "apps/v1", kind: "ReplicaSet",
          metadata: { name: name + "-" + hash, labels: { app: "foreign" } },
          spec: { replicas: 0, selector: { matchLabels: { app: "foreign" } }, template: {
            metadata: { labels: { app: "foreign" } }, spec: { containers: [{ name: "web", image: "other" }] },
          } } });
      } else {
        await create("controllerrevisions", { apiVersion: "apps/v1", kind: "ControllerRevision",
          metadata: { name: name + "-" + hash, labels: { app: "foreign" } }, data: { other: true }, revision: 1 });
      }
    }
    controllers.push(
      new DeploymentController(server.controllerStore, server.registry).run(stop.signal),
      new DaemonSetController(server.controllerStore, server.registry).run(stop.signal),
      new StatefulSetController(server.controllerStore, server.registry).run(stop.signal),
    );
    const deadline = Date.now() + 10_000;
    for (;;) {
      let ready = true;
      for (const { kind, plural, name } of workloads) {
        const resource = server.registry.getByPlural(plural, "apps", "v1")!;
        const current = await server.controllerStore.get(resource, "default", name);
        if (record(current?.status)?.collisionCount !== 1) { ready = false; continue; }
        const hash = kind === "StatefulSet"
          ? controllerRevisionHash(workloadRevisionData(templates.get(name)), 1)
          : controllerPodTemplateHash(templates.get(name), 1);
        const childResource = server.registry.getByPlural(kind === "Deployment" ? "replicasets" : "controllerrevisions", "apps", "v1")!;
        const child = await server.controllerStore.get(childResource, "default", name + "-" + hash);
        assert.ok(child, kind + " did not create the expected child");
        if (kind !== "Deployment") {
          assert.deepEqual(child.data, workloadRevisionData(templates.get(name)));
          const label = kind === "DaemonSet" ? "controller-revision-hash" : "controller.kubernetes.io/hash";
          assert.equal(child.metadata.labels?.[label], hash);
        }
      }
      if (ready) break;
      if (Date.now() > deadline) assert.fail("Workload controllers did not resolve their collisions");
      await new Promise<void>((resolve) => setTimeout(resolve, 50));
    }
  } finally {
    stop.abort();
    await Promise.all(controllers);
    await server.close();
  }
});
