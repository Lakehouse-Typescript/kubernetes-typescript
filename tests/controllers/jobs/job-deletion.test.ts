import assert from "node:assert/strict";
import test from "node:test";
import { record, records } from "../../../src/api/json.js";
import { CronJobController } from "../../../src/cluster/cron-job-controller.js";
import { GarbageCollectorController } from "../../../src/cluster/garbage-collector.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

const jobs = "/apis/batch/v1/namespaces/default/jobs";
const cronJobs = "/apis/batch/v1/namespaces/default/cronjobs";
const pods = "/api/v1/namespaces/default/pods";
const template = {
  spec: {
    nodeName: "worker",
    restartPolicy: "Never",
    terminationGracePeriodSeconds: 600,
    containers: [{ name: "work", image: "example" }],
  },
};

async function eventually(description: string, check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 12_000;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail(description);
    await new Promise<void>((resolve) => setTimeout(resolve, 25));
  }
}

async function fixture() {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const stop = new AbortController();
  const errors: unknown[] = [];
  const onError = (error: unknown) => { errors.push(error); };
  const { controllerStore: store, registry } = server;
  const tasks = [
    new JobController(store, registry, { onError }).run(stop.signal),
    new CronJobController(store, registry, { onError }).run(stop.signal),
    new GarbageCollectorController(store, registry,
      (resource, object) => server.updateObjectFromGarbageCollector(resource, object),
      (resource, object, policy) => server.deleteObjectFromGarbageCollector(resource, object, policy)).run(stop.signal),
  ];
  const request = async (path: string, method = "GET", body?: unknown, expected: number[] = [200]) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method,
      headers: { authorization: "Bearer test",
        "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const result = record(await response.json()) ?? {};
    assert.ok(expected.includes(response.status), `${method} ${path}: ${response.status} ${JSON.stringify(result)}`);
    return { status: response.status, body: result };
  };
  return {
    request,
    async close() {
      stop.abort();
      await Promise.allSettled(tasks);
      await server.close();
      assert.deepEqual(errors, []);
    },
  };
}

test("Job deletion follows background, foreground and orphan propagation", { timeout: 60_000 }, async () => {
  const { request, close } = await fixture();
  try {
    for (const policy of ["Background", "Foreground", "Orphan"] as const) {
      const name = policy.toLowerCase();
      const created = await request(jobs, "POST", { apiVersion: "batch/v1", kind: "Job",
        metadata: { name }, spec: { template } }, [201]);
      const metadata = record(created.body.metadata)!;
      let podName = "";
      await eventually(`${name} Pod was not created`, async () => {
        const pod = records((await request(pods)).body.items).find((item) =>
          records(record(item.metadata)?.ownerReferences).some((owner) => owner.uid === metadata.uid));
        const candidate = record(pod?.metadata)?.name;
        if (typeof candidate !== "string") return false;
        podName = candidate;
        return true;
      });
      await request(`${pods}/${podName}/status`, "PATCH", { status: { phase: "Running" } });
      await request(`${jobs}/${name}`, "DELETE", { propagationPolicy: policy }, [200, 202]);
      const getJob = () => request(`${jobs}/${name}`, "GET", undefined, [200, 404]);
      const getPod = async () => record((await request(`${pods}/${podName}`)).body.metadata)!;
      if (policy === "Background") {
        assert.equal((await getJob()).status, 404);
      } else if (policy === "Foreground") {
        assert.equal((await getJob()).status, 200);
      }
      if (policy === "Orphan") {
        await eventually("orphan Job was not removed", async () => (await getJob()).status === 404);
        await eventually("orphan Pod retained its owner", async () =>
          records((await getPod()).ownerReferences).every((owner) => owner.uid !== metadata.uid));
        assert.equal((await getPod()).deletionTimestamp, undefined);
      } else {
        await eventually(`${name} Pod was not marked for deletion`, async () =>
          (await getPod()).deletionTimestamp !== undefined);
      }
      await eventually(`${name} Pod retained the tracking finalizer`, async () => {
        const finalizers = (await getPod()).finalizers;
        return !Array.isArray(finalizers) || !finalizers.includes("batch.kubernetes.io/job-tracking");
      });
      await request(`${pods}/${podName}`, "DELETE", { gracePeriodSeconds: 0 }, [200, 202]);
      await eventually(`${name} Job was not removed`, async () => (await getJob()).status === 404);
    }
  } finally {
    await close();
  }
});

test("CronJob deletion leaves propagation to garbage collection", { timeout: 45_000 }, async () => {
  const { request, close } = await fixture();
  try {
    for (const policy of ["Background", "Orphan"] as const) {
      const name = `cron-${policy.toLowerCase()}`;
      const cron = await request(cronJobs, "POST", { apiVersion: "batch/v1", kind: "CronJob", metadata: { name },
        spec: { schedule: "* * * * *", suspend: true, jobTemplate: { spec: { template } } } }, [201]);
      const uid = record(cron.body.metadata)!.uid;
      const childName = name + "-child";
      await request(jobs, "POST", { apiVersion: "batch/v1", kind: "Job", metadata: { name: childName,
        ownerReferences: [{ apiVersion: "batch/v1", kind: "CronJob", name, uid, controller: true, blockOwnerDeletion: true }] },
        spec: { suspend: true, template } }, [201]);
      await eventually("CronJob did not observe its child", async () =>
        records(record((await request(`${cronJobs}/${name}`)).body.status)?.active).some((ref) => ref.name === childName));
      await request(`${cronJobs}/${name}`, "DELETE", { propagationPolicy: policy }, [200, 202]);
      const getCron = () => request(`${cronJobs}/${name}`, "GET", undefined, [200, 404]);
      const getChild = () => request(`${jobs}/${childName}`, "GET", undefined, [200, 404]);
      if (policy === "Background") {
        assert.equal((await getCron()).status, 404);
        await eventually("background child was not removed", async () => (await getChild()).status === 404);
      } else {
        await eventually("orphan CronJob was not removed", async () => (await getCron()).status === 404);
        const child = await getChild();
        assert.equal(child.status, 200);
        assert.equal(records(record(child.body.metadata)?.ownerReferences).some((ref) => ref.uid === uid), false);
      }
    }
  } finally {
    await close();
  }
});
