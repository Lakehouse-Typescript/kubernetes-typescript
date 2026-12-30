import assert from "node:assert/strict";
import test from "node:test";
import { record, records } from "../../../src/api/json.js";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("Jobs readopt matching orphans and release Pods that stop matching", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const stop = new AbortController();
  const errors: unknown[] = [];
  const controller = new JobController(server.controllerStore, server.registry, { onError: (error) => errors.push(error) })
    .run(stop.signal);
  const request = async (path: string, method = "GET", body?: unknown) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method, headers: { authorization: "Bearer test",
        "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const result = record(await response.json()) ?? {};
    assert.ok(response.ok, `${method} ${path}: ${response.status} ${JSON.stringify(result)}`);
    return result;
  };
  const waitFor = async (check: () => Promise<boolean>) => {
    const deadline = Date.now() + 8_000;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail(`Job reconciliation stalled: ${errors.map(String).join(", ")}`);
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
  };
  const pods = "/api/v1/namespaces/default/pods";
  try {
    const job = await request("/apis/batch/v1/namespaces/default/jobs", "POST", {
      apiVersion: "batch/v1", kind: "Job", metadata: { name: "work" },
      spec: { template: { spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] } } },
    });
    const uid = record(job.metadata)?.uid;
    let name = "";
    await waitFor(async () => {
      const pod = records((await request(pods)).items)[0];
      name = String(record(pod?.metadata)?.name ?? "");
      return name !== "";
    });
    await request(`${pods}/${name}`, "PATCH", { metadata: { ownerReferences: null } });
    await waitFor(async () => records(record((await request(`${pods}/${name}`)).metadata)?.ownerReferences)
      .some((reference) => reference.uid === uid && reference.controller === true));
    await request(`${pods}/${name}`, "PATCH", { metadata: { labels: null } });
    await waitFor(async () => {
      const metadata = record((await request(`${pods}/${name}`)).metadata) ?? {};
      return records(metadata.ownerReferences).every((reference) => reference.uid !== uid) &&
        !(Array.isArray(metadata.finalizers) && metadata.finalizers.includes("batch.kubernetes.io/job-tracking"));
    });
    await waitFor(async () => records((await request(pods)).items).some((pod) =>
      record(pod.metadata)?.name !== name && records(record(pod.metadata)?.ownerReferences)
        .some((reference) => reference.uid === uid)));
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});

for (const completionMode of ["NonIndexed", "Indexed"] as const) {
  test(`${completionMode} Jobs yield to suspension during large Pod creation`, { timeout: 10_000 }, async () => {
    const registry = new ResourceRegistry();
    const jobs = registry.getByPlural("jobs", "batch", "v1")!;
    let created = 0;
    let suspend!: () => void;
    let suspendFailed!: (error: unknown) => void;
    const suspended = new Promise<void>((resolve, reject) => { suspend = resolve; suspendFailed = reject; });
    class SuspendingStore extends MemoryObjectStore {
      override async create(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
        const result = await super.create(resource, object);
        if (resource.plural === "pods" && ++created === 1) {
          setImmediate(() => {
            void (async () => {
              const current = (await this.get(jobs, "default", "work"))!;
              current.spec = { ...current.spec, suspend: true };
              await this.update(jobs, current, current.metadata.resourceVersion);
              suspend();
            })().catch(suspendFailed);
          });
        }
        return result;
      }
    }
    const store = new SuspendingStore();
    await store.create(jobs, {
      apiVersion: "batch/v1", kind: "Job",
      metadata: { name: "work", namespace: "default", uid: "job-uid" },
      spec: { parallelism: 80, completions: 80, completionMode, manualSelector: true,
        selector: { matchLabels: { app: "work" } },
        template: { metadata: { labels: { app: "work" } },
          spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] } } },
    });
    const stop = new AbortController();
    const errors: unknown[] = [];
    const controller = new JobController(store, registry, { onError: (error) => errors.push(error) }).run(stop.signal);
    try {
      await suspended;
      assert.ok(created > 0 && created < 80, `Created ${created} Pods before observing suspension`);
      assert.deepEqual(errors, []);
    } finally {
      stop.abort();
      await controller;
    }
  });
}

test("Job success policies and work queues preserve completion conditions", { timeout: 20_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const stop = new AbortController();
  const controller = new JobController(server.controllerStore, server.registry, {
    deletePod: (resource, pod) => server.deleteObjectFromGarbageCollector(resource, pod, "Background"),
  }).run(stop.signal);
  const request = async (path: string, method = "GET", body?: unknown) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method, headers: { authorization: "Bearer test",
        "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const result = record(await response.json()) ?? {};
    assert.ok(response.ok, `${method} ${path}: ${response.status} ${JSON.stringify(result)}`);
    return result;
  };
  const waitFor = async (check: () => Promise<boolean>) => {
    const deadline = Date.now() + 8_000;
    while (!(await check())) {
      if (Date.now() > deadline) assert.fail("Job did not complete");
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
  };
  const pods = "/api/v1/namespaces/default/pods";
  const jobs = "/apis/batch/v1/namespaces/default/jobs";
  try {
    await request(jobs, "POST", { apiVersion: "batch/v1", kind: "Job", metadata: { name: "policy" },
      spec: { parallelism: 2, completions: 5, completionMode: "Indexed", successPolicy: { rules: [{ succeededCount: 1 }] },
        template: { spec: { restartPolicy: "Never", containers: [{ name: "work", image: "example" }] } } } });
    let first = "";
    await waitFor(async () => {
      const items = records((await request(pods)).items);
      first = String(record(items.find((pod) => record(record(pod.metadata)?.labels)?.["batch.kubernetes.io/job-completion-index"] === "0")?.metadata)?.name ?? "");
      return first !== "" && items.length === 2;
    });
    await request("/api/v1/nodes", "POST", { apiVersion: "v1", kind: "Node", metadata: { name: "worker" } });
    for (const pod of records((await request(pods)).items)) {
      const name = String(record(pod.metadata)?.name);
      await request(`${pods}/${name}/binding`, "POST", { apiVersion: "v1", kind: "Binding", metadata: { name },
        target: { apiVersion: "v1", kind: "Node", name: "worker" } });
    }
    await request(`${pods}/${first}/status`, "PATCH", { status: { phase: "Succeeded" } });
    let terminating = "";
    await waitFor(async () => {
      const items = records((await request(pods)).items);
      const pod = items.find((item) => record(item.metadata)?.deletionTimestamp !== undefined);
      terminating = String(record(pod?.metadata)?.name ?? "");
      return terminating !== "";
    });
    await request(`${pods}/${terminating}/status`, "PATCH", { status: { phase: "Failed" } });
    await waitFor(async () => {
      const conditions = records(record((await request(jobs + "/policy")).status)?.conditions);
      const complete = conditions.find((condition) => condition.type === "Complete" && condition.status === "True");
      if (complete === undefined) return false;
      assert.equal(complete.reason, "SuccessPolicy");
      assert.equal(complete.message, "Matched rules at index 0");
      assert.equal(conditions.find((condition) => condition.type === "SuccessCriteriaMet")?.reason, "SuccessPolicy");
      return true;
    });
    await request(jobs, "POST", { apiVersion: "batch/v1", kind: "Job", metadata: { name: "queue" },
      spec: { parallelism: 2, template: { spec: { restartPolicy: "Never",
        containers: [{ name: "work", image: "example" }] } } } });
    let queuePods: Array<Record<string, unknown>> = [];
    await waitFor(async () => {
      queuePods = records((await request(pods)).items)
        .filter((pod) => record(record(pod.metadata)?.labels)?.["batch.kubernetes.io/job-name"] === "queue");
      return queuePods.length === 2;
    });
    const names = queuePods.map((pod) => String(record(pod.metadata)?.name));
    await request(`${pods}/${names[0]}/status`, "PATCH", { status: { phase: "Succeeded" } });
    await waitFor(async () => {
      const status = record((await request(jobs + "/queue")).status);
      if (status?.succeeded !== 1) return false;
      assert.equal(records(status.conditions).some((condition) => condition.type === "Complete"), false);
      assert.equal(record((await request(`${pods}/${names[1]}`)).metadata)?.deletionTimestamp, undefined);
      return true;
    });
    await request(`${pods}/${names[1]}/status`, "PATCH", { status: { phase: "Succeeded" } });
    await waitFor(async () => {
      const conditions = records(record((await request(jobs + "/queue")).status)?.conditions);
      const complete = conditions.find((condition) => condition.type === "Complete" && condition.status === "True");
      if (complete === undefined) return false;
      assert.equal(complete.reason, "CompletionsReached");
      assert.equal(conditions.find((condition) => condition.type === "SuccessCriteriaMet")?.reason, "CompletionsReached");
      return true;
    });
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});
