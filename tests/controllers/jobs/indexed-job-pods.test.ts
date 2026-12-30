import assert from "node:assert/strict";
import test from "node:test";
import { record } from "../../../src/api/json.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("indexed Jobs assign stable hostnames and preserve completion-index environment overrides", { timeout: 10_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const stop = new AbortController();
  const errors: unknown[] = [];
  const controller = new JobController(server.controllerStore, server.registry, { onError: (error) => errors.push(error) }).run(stop.signal);
  const headers = { authorization: "Bearer test", "content-type": "application/json" };
  const jobs = `http://127.0.0.1:${port}/apis/batch/v1/namespaces/default/jobs`;
  const spec = { completionMode: "Indexed", completions: 2, parallelism: 1, template: { spec: {
    restartPolicy: "Never", hostname: "template-host", containers: [
      { name: "main", image: "example" },
      { name: "custom", image: "example", env: [{ name: "JOB_COMPLETION_INDEX", value: "custom" }] },
    ],
  } } };
  try {
    const invalid = await fetch(jobs, { method: "POST", headers, body: JSON.stringify({
      apiVersion: "batch/v1", kind: "Job", metadata: { name: "bad.name" }, spec,
    }) });
    assert.equal(invalid.status, 422, await invalid.text());
    const created = await fetch(jobs, { method: "POST", headers, body: JSON.stringify({
      apiVersion: "batch/v1", kind: "Job", metadata: { name: "indexed" }, spec,
    }) });
    assert.equal(created.status, 201, await created.text());
    let pod: Record<string, unknown> | undefined;
    const deadline = Date.now() + 5_000;
    while (pod === undefined && Date.now() < deadline) {
      const response = await fetch(`http://127.0.0.1:${port}/api/v1/namespaces/default/pods`, { headers });
      const list = record(await response.json());
      if (Array.isArray(list?.items)) pod = record(list.items[0]);
      if (pod === undefined) await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
    assert.ok(pod);
    const metadata = record(pod.metadata), podSpec = record(pod.spec);
    assert.equal(metadata?.generateName, "indexed-0-");
    assert.match(String(metadata?.name), /^indexed-0-[a-z0-9]{5}$/);
    assert.equal(podSpec?.hostname, "indexed-0");
    const containers = podSpec?.containers;
    assert.ok(Array.isArray(containers));
    assert.deepEqual(record(containers[0])?.env, [{ name: "JOB_COMPLETION_INDEX", valueFrom: { fieldRef: {
      apiVersion: "v1", fieldPath: "metadata.labels['batch.kubernetes.io/job-completion-index']",
    } } }]);
    assert.deepEqual(record(containers[1])?.env, [{ name: "JOB_COMPLETION_INDEX", value: "custom" }]);
    assert.deepEqual(errors, []);
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});
