import assert from "node:assert/strict";
import test from "node:test";
import { record, records } from "../../../src/api/json.js";
import { JobController } from "../../../src/cluster/job-controller.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("Job failure policies match current terminated containers and Pod conditions", { timeout: 30_000 }, async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const stop = new AbortController();
  const controller = new JobController(server.controllerStore, server.registry).run(stop.signal);
  const request = async (path: string, method = "GET", body?: unknown) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method,
      headers: { authorization: "Bearer test",
        "content-type": method === "PATCH" ? "application/merge-patch+json" : "application/json" },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const result = record(await response.json()) ?? {};
    assert.ok(response.ok, `${method} ${path}: ${response.status} ${JSON.stringify(result)}`);
    return result;
  };
  const waitFor = async <T>(check: () => Promise<T | undefined>): Promise<T> => {
    const deadline = Date.now() + 8_000;
    for (;;) {
      const value = await check();
      if (value !== undefined) return value;
      if (Date.now() > deadline) assert.fail("Job reconciliation stalled");
      await new Promise<void>((resolve) => setTimeout(resolve, 20));
    }
  };
  const containerStatus = { ready: false, restartCount: 0, image: "example", imageID: "example" };
  const terminated = (name: string, exitCode: number) => ({ ...containerStatus, name, state: { terminated: { exitCode } } });
  const cases = [
    { name: "one-match", rule: { onExitCodes: { operator: "In", values: [42] } },
      status: { containerStatuses: [terminated("first", 1), terminated("second", 42)] }, match: true },
    { name: "init-match", rule: { onExitCodes: { operator: "NotIn", values: [1] } },
      status: { containerStatuses: [terminated("first", 1)], initContainerStatuses: [terminated("init", 2)] }, match: true },
    { name: "previous-exit", rule: { onExitCodes: { operator: "In", values: [42] } },
      status: { containerStatuses: [{ ...containerStatus, name: "first", state: { waiting: {} }, lastState: { terminated: { exitCode: 42 } } }] }, match: false },
    { name: "zero-exit", rule: { onExitCodes: { operator: "NotIn", values: [1] } },
      status: { containerStatuses: [terminated("first", 0)] }, match: false },
    { name: "condition-match", rule: { onPodConditions: [{ type: "DisruptionTarget", status: "True" }] },
      status: { conditions: [{ type: "DisruptionTarget", status: "True" }] }, match: true },
    { name: "index-failure", action: "FailIndex", rule: { onExitCodes: { operator: "In", values: [42] } },
      status: { containerStatuses: [terminated("first", 42)] }, match: false },
  ];
  const jobs = "/apis/batch/v1/namespaces/default/jobs";
  const pods = "/api/v1/namespaces/default/pods";
  try {
    for (const entry of cases) {
      await request(jobs, "POST", { apiVersion: "batch/v1", kind: "Job", metadata: { name: entry.name },
        spec: { ...(entry.action === "FailIndex" ? { completionMode: "Indexed", completions: 1, backoffLimitPerIndex: 1 } : {}),
          podFailurePolicy: { rules: [{ action: entry.action ?? "FailJob", ...entry.rule }] },
          template: { spec: { restartPolicy: "Never", initContainers: [{ name: "init", image: "example" }],
            containers: [{ name: "first", image: "example" }, { name: "second", image: "example" }] } } } });
      const name = await waitFor(async () => {
        const pod = records((await request(pods)).items)
          .find((item) => record(record(item.metadata)?.labels)?.["batch.kubernetes.io/job-name"] === entry.name);
        return typeof record(pod?.metadata)?.name === "string" ? record(pod?.metadata)?.name as string : undefined;
      });
      await request(`${pods}/${name}/status`, "PATCH", { status: { phase: "Failed", ...entry.status } });
      await waitFor(async () => {
        const status = record((await request(`${jobs}/${entry.name}`)).status);
        if (typeof status?.failed !== "number" || status.failed < 1) return undefined;
        const target = records(status.conditions).find((condition) => condition.type === "FailureTarget");
        assert.equal(target?.reason === "PodFailurePolicy", entry.match, entry.name);
        if (entry.action === "FailIndex") assert.equal(status.failedIndexes, "0");
        return true;
      });
    }
  } finally {
    stop.abort();
    await controller;
    await server.close();
  }
});
