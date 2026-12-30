import assert from "node:assert/strict";
import { appendFile, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { KubernetesObject } from "../../../src/api/types.js";
import { PodRuntimeReconciler, PodStreamError } from "../../../src/node/pod-runtime-reconciler.js";

test("Pod logs select the correct restart and follow while the runtime is unavailable", { timeout: 10_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "kts-log-selection-"));
  const stop = new AbortController();
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "ns", uid: "uid" },
    spec: { nodeName: "worker", containers: [{ name: "app" }] }, status: { containerStatuses: [
      { name: "app", restartCount: 2, state: { running: {} }, lastState: { terminated: { exitCode: 1 } } },
    ] } };
  let queries = 0;
  const runtime = Object.assign(Object.create(PodRuntimeReconciler.prototype) as object, {
    nodeName: "worker", podLogsDirectory: directory, api: { async get() { return pod; } },
    cri: { async listContainers() { queries++; throw new Error("runtime unavailable"); } },
  }) as unknown as PodRuntimeReconciler;
  const logs = (query: string, container = "app", uid: string | undefined = "uid") =>
    runtime.containerLogs("ns", "web", uid, container, new URLSearchParams(query), stop.signal);
  const collect = async (source: AsyncGenerator<Buffer>) => {
    const chunks: Buffer[] = [];
    for await (const chunk of source) chunks.push(chunk);
    return Buffer.concat(chunks).toString();
  };
  const status = (code: number) => (error: unknown) => error instanceof PodStreamError && error.statusCode === code;
  try {
    const path = join(directory, "ns_web_uid", "app");
    await mkdir(path, { recursive: true });
    for (const attempt of [1, 2]) await writeFile(join(path, `${attempt}.log`), `2026-01-01T00:00:00Z stdout F attempt ${attempt}\n`);
    assert.equal(await collect(await logs("previous=true")), "attempt 1\n");
    assert.equal(await collect(await logs("")), "attempt 2\n");
    const container = (pod.status?.containerStatuses as Array<Record<string, unknown>>)[0]!;
    container.state = { waiting: {} };
    assert.equal(await collect(await logs("previous=true")), "attempt 2\n");
    container.restartCount = 0;
    delete container.lastState;
    await assert.rejects(logs("previous=true"), status(400));
    await assert.rejects(logs(""), status(400));
    await assert.rejects(logs("", "missing"), status(404));
    await assert.rejects(logs("", "app", "other"), status(404));
    await assert.rejects(runtime.containerLogs("bad namespace", "web", "uid", "app", new URLSearchParams(), stop.signal), status(400));
    await assert.rejects(runtime.containerLogs("ns", "bad/name", "uid", "app", new URLSearchParams(), stop.signal), status(400));
    await assert.rejects(runtime.containerLogs("ns", "web", "bad uid", "app", new URLSearchParams(), stop.signal), status(400));
    container.restartCount = 2;
    container.state = { running: {} };
    const follow = await logs("follow=true");
    assert.equal((await follow.next()).value?.toString(), "attempt 2\n");
    const next = follow.next();
    for (let attempt = 0; queries === 0 && attempt < 100; attempt++) await delay(10);
    assert.ok(queries > 0);
    await appendFile(join(path, "2.log"), "2026-01-01T00:00:01Z stdout F later\n");
    assert.equal((await next).value?.toString(), "later\n");
    stop.abort();
    await follow.return(undefined);
  } finally {
    stop.abort();
    await rm(directory, { recursive: true, force: true });
  }
});
