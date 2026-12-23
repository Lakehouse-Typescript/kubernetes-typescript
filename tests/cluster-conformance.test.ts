import assert from "node:assert/strict";
import test from "node:test";
import { record, records } from "../src/api/json.js";
import { ApiError } from "../src/api/errors.js";
import { DeploymentController } from "../src/cluster/deployment-controller.js";
import { GarbageCollectorController } from "../src/cluster/garbage-collector.js";
import { JobController } from "../src/cluster/job-controller.js";
import { ReplicaController } from "../src/cluster/replica-controller.js";
import { ServiceEndpointController } from "../src/cluster/service-endpoint-controller.js";
import { DefaultScheduler } from "../src/scheduler/default-scheduler.js";
import { KubeApiServer } from "../src/server/kube-api-server.js";

test("foreground deletion completes for cyclic owner references", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const stop = new AbortController();
  const collector = new GarbageCollectorController(server.controllerStore, server.registry,
    (resource, object) => server.updateObjectFromGarbageCollector(resource, object),
    (resource, object, policy) => server.deleteObjectFromGarbageCollector(resource, object, policy)).run(stop.signal);
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = `http://127.0.0.1:${port}/api/v1/namespaces/default/pods`;
  const headers = { authorization: "Bearer test", "content-type": "application/merge-patch+json" };
  try {
    const pods: Array<Record<string, unknown>> = [];
    for (const name of ["one", "two", "three"]) {
      const response = await fetch(base, { method: "POST", headers: { ...headers, "content-type": "application/json" },
        body: JSON.stringify({ apiVersion: "v1", kind: "Pod", metadata: { name },
          spec: { containers: [{ name: "main", image: "example" }], terminationGracePeriodSeconds: 0 } }) });
      assert.equal(response.status, 201, await response.clone().text());
      pods.push(record(record(await response.json())?.metadata)!);
    }
    for (let index = 0; index < pods.length; index += 1) {
      const owner = pods[(index + 2) % 3]!;
      const response = await fetch(`${base}/${String(pods[index]!.name)}`, { method: "PATCH", headers,
        body: JSON.stringify({ metadata: { ownerReferences: [{ apiVersion: "v1", kind: "Pod", name: owner.name,
          uid: owner.uid, controller: true, blockOwnerDeletion: true }] } }) });
      assert.equal(response.status, 200, await response.clone().text());
    }
    const deleted = await fetch(`${base}/one`, { method: "DELETE", headers: { ...headers, "content-type": "application/json" },
      body: JSON.stringify({ propagationPolicy: "Foreground", gracePeriodSeconds: 0 }) });
    assert.ok([200, 202].includes(deleted.status));
    const deadline = Date.now() + 10_000;
    for (;;) {
      const response = await fetch(base, { headers });
      const items = records(record(await response.json())?.items);
      if (items.length === 0) break;
      if (Date.now() > deadline) assert.fail(`Cyclic Pods remain ${JSON.stringify(items.map((item) => item.metadata))}`);
      await new Promise<void>((resolve) => setTimeout(resolve, 50));
    }
  } finally {
    stop.abort();
    await collector;
    await server.close();
  }
});

test("a Deployment schedules, rolls out, scales and garbage collects through the API", { timeout: 60_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "integration-token" });
  await server.listen();
  const native = (server as unknown as { server: { address(): { port: number } } }).server;
  const base = `http://127.0.0.1:${native.address().port}`;
  const stop = new AbortController();
  const errors: unknown[] = [];
  const onError = (error: unknown) => {
    if (!(error instanceof ApiError && error.reason === "Conflict")) errors.push(error);
  };
  const { controllerStore: store, registry } = server;
  const tasks = [
    new DefaultScheduler(store, registry, { onError }).run(stop.signal),
    new DeploymentController(store, registry, { onError }).run(stop.signal),
    new ReplicaController(store, registry, { onError }).run(stop.signal),
    new JobController(store, registry, { onError }).run(stop.signal),
    new ServiceEndpointController(store, registry, { onError }).run(stop.signal),
    new GarbageCollectorController(store, registry,
      (resource, object) => server.updateObjectFromGarbageCollector(resource, object),
      (resource, object, policy) => server.deleteObjectFromGarbageCollector(resource, object, policy)).run(stop.signal),
  ];
  const request = async (path: string, method = "GET", body?: unknown, expected: number | number[] = 200) => {
    const response = await fetch(base + path, { method, headers: {
      authorization: "Bearer integration-token",
      "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json",
    }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const result: unknown = await response.json();
    assert.ok((Array.isArray(expected) ? expected : [expected]).includes(response.status), `${method} ${path}: ${response.status} ${JSON.stringify(result)}`);
    return record(result) ?? {};
  };
  const waitFor = async (description: string, check: () => Promise<boolean>) => {
    const deadline = Date.now() + 12_000;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail(`${description}; controller errors: ${errors.map(String).join(", ")}`);
      await new Promise<void>((resolve) => setTimeout(resolve, 50));
    }
  };
  const namespace = "/api/v1/namespaces/conformance";
  const deployments = "/apis/apps/v1/namespaces/conformance/deployments";
  const pods = namespace + "/pods";
  const listPods = async () => records((await request(pods)).items);
  const addresses = new Map<string, string>();
  const markReady = async () => {
    for (const pod of await listPods()) {
      const name = record(pod.metadata)?.name;
      if (typeof name !== "string" || !record(pod.spec)?.nodeName) continue;
      if (records(record(pod.status)?.conditions).some((condition) => condition.type === "Ready" && condition.status === "True")) continue;
      if (!addresses.has(name)) addresses.set(name, `10.244.0.${addresses.size + 1}`);
      await request(`${pods}/${name}/status`, "PATCH", { status: { phase: "Running", podIP: addresses.get(name), conditions: [
        { type: "Ready", status: "True" }, { type: "ContainersReady", status: "True" },
      ] } }, [200, 404]);
    }
  };
  try {
    await request("/api/v1/namespaces", "POST", { apiVersion: "v1", kind: "Namespace", metadata: { name: "conformance" } }, 201);
    await request("/api/v1/nodes", "POST", { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } }, 201);
    await request("/api/v1/nodes/worker/status", "PATCH", { status: {
      allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }],
    } });
    await request(namespace + "/services", "POST", { apiVersion: "v1", kind: "Service", metadata: { name: "web", namespace: "conformance" },
      spec: { selector: { app: "web" }, ports: [{ port: 80, targetPort: 8080 }] } }, 201);
    await request(deployments, "POST", { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "web", namespace: "conformance" },
      spec: { replicas: 2, selector: { matchLabels: { app: "web" } }, template: {
        metadata: { labels: { app: "web" } }, spec: { terminationGracePeriodSeconds: 0,
          containers: [{ name: "web", image: "example:v1", resources: { requests: { cpu: "100m", memory: "32Mi" } } }] },
      } },
    }, 201);
    await waitFor("initial Pods were not scheduled", async () => {
      const items = await listPods();
      return items.length === 2 && items.every((pod) => record(pod.spec)?.nodeName === "worker");
    });
    await markReady();
    await waitFor("initial Deployment did not become available", async () =>
      record((await request(`${deployments}/web`)).status)?.availableReplicas === 2);
    await waitFor("Service endpoints did not become ready", async () => {
      const slices = records((await request("/apis/discovery.k8s.io/v1/namespaces/conformance/endpointslices")).items);
      const endpoints = slices.flatMap((slice) => records(slice.endpoints));
      return endpoints.filter((endpoint) => record(endpoint.conditions)?.ready === true).length === 2;
    });
    await request(`${deployments}/web`, "PATCH", { spec: { template: { spec: { containers: [{ name: "web", image: "example:v2",
      resources: { requests: { cpu: "100m", memory: "32Mi" } } }] } } } });
    await waitFor("rollout Pods were not scheduled", async () => {
      await markReady();
      const items = await listPods();
      return items.length === 2 && items.every((pod) => records(record(pod.spec)?.containers)[0]?.image === "example:v2" &&
        record(pod.spec)?.nodeName === "worker");
    });
    await markReady();
    await waitFor("rollout did not complete", async () => {
      const status = record((await request(`${deployments}/web`)).status);
      return status?.updatedReplicas === 2 && status?.availableReplicas === 2;
    });
    await request(`${deployments}/web/scale`, "PATCH", { spec: { replicas: 1 } });
    await waitFor("scale down did not complete", async () => (await listPods()).length === 1);
    await request(`${deployments}/web`, "DELETE", { propagationPolicy: "Foreground" }, [200, 202]);
    await waitFor("foreground deletion did not remove dependents", async () =>
      (await listPods()).length === 0 && records((await request(deployments)).items).length === 0);
    const jobs = "/apis/batch/v1/namespaces/conformance/jobs";
    await request(jobs, "POST", { apiVersion: "batch/v1", kind: "Job", metadata: { name: "task", namespace: "conformance" },
      spec: { completions: 1, template: { spec: { restartPolicy: "Never", containers: [{ name: "task", image: "example:task" }] } } },
    }, 201);
    await waitFor("Job Pod was not scheduled", async () => (await listPods()).some((pod) => record(pod.spec)?.nodeName === "worker"));
    const task = (await listPods()).find((pod) => record(pod.spec)?.nodeName === "worker");
    const taskName = record(task?.metadata)?.name;
    assert.equal(typeof taskName, "string");
    await request(`${pods}/${String(taskName)}/status`, "PATCH", { status: { phase: "Succeeded" } });
    await waitFor("Job did not complete", async () => records(record((await request(`${jobs}/task`)).status)?.conditions)
      .some((condition) => condition.type === "Complete" && condition.status === "True"));
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await Promise.allSettled(tasks);
    await server.close();
  }
});
