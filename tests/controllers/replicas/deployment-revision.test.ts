import assert from "node:assert/strict";
import test from "node:test";
import { record, records } from "../../../src/api/json.js";
import { DeploymentController } from "../../../src/cluster/deployment-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("adopted ReplicaSet revisions retain int64 precision", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/apis/apps/v1/namespaces/default`;
  const headers = { authorization: "Bearer test", "content-type": "application/json" };
  const stop = new AbortController();
  const controller = new DeploymentController(server.controllerStore, server.registry).run(stop.signal);
  const template = (image: string) => ({ metadata: { labels: { app: "web" } },
    spec: { containers: [{ name: "web", image }] } });
  const create = async (path: string, body: unknown) => {
    const response = await fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
    assert.equal(response.status, 201, await response.clone().text());
  };
  try {
    await create("/replicasets", { apiVersion: "apps/v1", kind: "ReplicaSet",
      metadata: { name: "old", labels: { app: "web" }, annotations: { "deployment.kubernetes.io/revision": "3546343826724305832" } },
      spec: { replicas: 1, selector: { matchLabels: { app: "web" } }, template: template("old") } });
    await create("/deployments", { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web" },
      spec: { replicas: 1, selector: { matchLabels: { app: "web" } }, template: template("new") } });
    const deadline = Date.now() + 10_000;
    for (;;) {
      const response = await fetch(base + "/replicasets", { headers });
      const sets = records(record(await response.json())?.items);
      const created = sets.find((set) => record(set.metadata)?.name !== "old");
      if (created !== undefined) {
        assert.equal(record(record(created.metadata)?.annotations)?.["deployment.kubernetes.io/revision"], "3546343826724305833");
        break;
      }
      if (Date.now() > deadline) assert.fail("Deployment did not create a ReplicaSet");
      await new Promise<void>((resolve) => setTimeout(resolve, 50));
    }
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});

test("rollover removes unavailable replicas before healthy older replicas", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/apis/apps/v1/namespaces/default`;
  const stop = new AbortController();
  let controller: Promise<void> | undefined;
  const request = async (path: string, method = "GET", body?: unknown) => {
    const response = await fetch(base + path, { method, headers: {
      authorization: "Bearer test", "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
    }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const result = record(await response.json()) ?? {};
    assert.ok(response.ok, `${method} ${path}: ${response.status} ${JSON.stringify(result)}`);
    return result;
  };
  const template = (image: string) => ({ metadata: { labels: { app: "web" } },
    spec: { containers: [{ name: "web", image }] } });
  try {
    const deployment = await request("/deployments", "POST", { apiVersion: "apps/v1", kind: "Deployment",
      metadata: { name: "web" }, spec: { replicas: 1, selector: { matchLabels: { app: "web" } },
        strategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 0, maxSurge: 1 } }, template: template("new") } });
    const owner = { apiVersion: "apps/v1", kind: "Deployment", name: "web", uid: record(deployment.metadata)?.uid, controller: true };
    for (const [name, image, replicas, available] of [["good", "good", 1, 1], ["bad", "bad", 1, 0], ["new", "new", 0, 0]] as const) {
      await request("/replicasets", "POST", { apiVersion: "apps/v1", kind: "ReplicaSet",
        metadata: { name, labels: { app: "web" }, ownerReferences: [owner] },
        spec: { replicas, selector: { matchLabels: { app: "web" } }, template: template(image) } });
      await request(`/replicasets/${name}/status`, "PATCH", { status: { replicas, readyReplicas: available, availableReplicas: available } });
      await new Promise<void>((resolve) => setTimeout(resolve, 5));
    }
    controller = new DeploymentController(server.controllerStore, server.registry).run(stop.signal);
    const deadline = Date.now() + 10_000;
    for (;;) {
      const sets = records((await request("/replicasets")).items);
      const count = (name: string) => record(sets.find((set) => record(set.metadata)?.name === name)?.spec)?.replicas;
      if (count("bad") === 0 && count("new") === 1) {
        assert.equal(count("good"), 1);
        break;
      }
      if (Date.now() > deadline) assert.fail(`Rollover did not clean up the unavailable set: ${JSON.stringify(sets)}`);
      await new Promise<void>((resolve) => setTimeout(resolve, 50));
    }
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});

test("reused ReplicaSets retain revision history and inherit Deployment annotations", { timeout: 20_000 }, async () => {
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
  const selector = { matchLabels: { app: "web" } };
  const template = (image: string) => ({ metadata: { labels: { app: "web" } },
    spec: { containers: [{ name: "web", image }] } });
  try {
    const deployment = await create("/deployments", { apiVersion: "apps/v1", kind: "Deployment", metadata: {
      name: "web", annotations: { team: "apps", "kubectl.kubernetes.io/last-applied-configuration": "original" },
    }, spec: { replicas: 0, paused: true, selector, template: template("previous") } });
    const owner = { apiVersion: "apps/v1", kind: "Deployment", name: "web",
      uid: record(deployment.metadata)?.uid, controller: true };
    for (const [name, image] of [["reused", "previous"], ["other", "current"]]) {
      await create("/replicasets", { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
        name, labels: { app: "web" }, ownerReferences: [owner], annotations: {
          "deployment.kubernetes.io/revision": "2", "deployment.kubernetes.io/revision-history": "1",
        },
      }, spec: { replicas: 0, selector, template: template(image!) } });
    }
    controller = new DeploymentController(server.controllerStore, server.registry).run(stop.signal);
    const resource = server.registry.getByPlural("replicasets", "apps", "v1")!;
    const deadline = Date.now() + 10_000;
    for (;;) {
      const reused = await server.controllerStore.get(resource, "default", "reused");
      const annotations = record(reused?.metadata.annotations);
      if (annotations?.["deployment.kubernetes.io/revision"] === "3") {
        assert.equal(annotations["deployment.kubernetes.io/revision-history"], "1,2");
        assert.equal(annotations.team, "apps");
        assert.equal(annotations["kubectl.kubernetes.io/last-applied-configuration"], undefined);
        break;
      }
      if (Date.now() > deadline) assert.fail("Reused ReplicaSet revision did not advance");
      await new Promise<void>((resolve) => setTimeout(resolve, 30));
    }
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});

test("Deployment history waits for rollout completion and observed ReplicaSet generations", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/apis/apps/v1/namespaces/default`;
  const stop = new AbortController();
  let controller: Promise<void> | undefined;
  const request = async (path: string, method: string, body: unknown) => {
    const response = await fetch(base + path, { method, headers: { authorization: "Bearer test",
      "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" }, body: JSON.stringify(body) });
    assert.ok(response.ok, await response.clone().text());
    return record(await response.json())!;
  };
  const selector = { matchLabels: { app: "web" } };
  const template = (image: string) => ({ metadata: { labels: { app: "web" } },
    spec: { containers: [{ name: "web", image }] } });
  try {
    const deployment = await request("/deployments", "POST", { apiVersion: "apps/v1", kind: "Deployment",
      metadata: { name: "web" }, spec: { replicas: 1, revisionHistoryLimit: 0, selector, template: template("new") } });
    const owner = { apiVersion: "apps/v1", kind: "Deployment", name: "web",
      uid: record(deployment.metadata)?.uid, controller: true };
    for (const [name, image, replicas, revision] of [["old", "old", 0, "1"], ["new", "new", 1, "2"]] as const) {
      await request("/replicasets", "POST", { apiVersion: "apps/v1", kind: "ReplicaSet", metadata: {
        name, labels: { app: "web" }, ownerReferences: [owner], annotations: { "deployment.kubernetes.io/revision": revision },
      }, spec: { replicas, selector, template: template(image) } });
    }
    controller = new DeploymentController(server.controllerStore, server.registry).run(stop.signal);
    const resource = server.registry.getByPlural("replicasets", "apps", "v1")!;
    await new Promise<void>((resolve) => setTimeout(resolve, 200));
    assert.ok(await server.controllerStore.get(resource, "default", "old"));
    await request("/replicasets/new/status", "PATCH", { status: { replicas: 1, readyReplicas: 1, availableReplicas: 1 } });
    await new Promise<void>((resolve) => setTimeout(resolve, 200));
    assert.ok(await server.controllerStore.get(resource, "default", "old"));
    const old = await server.controllerStore.get(resource, "default", "old");
    await request("/replicasets/old/status", "PATCH", { status: { replicas: 0, observedGeneration: old?.metadata.generation } });
    const deadline = Date.now() + 10_000;
    while (await server.controllerStore.get(resource, "default", "old")) {
      if (Date.now() > deadline) assert.fail("Observed ReplicaSet was not removed after rollout completion");
      await new Promise<void>((resolve) => setTimeout(resolve, 30));
    }
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});
