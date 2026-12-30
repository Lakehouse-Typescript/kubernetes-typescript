import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubernetesApiClient, KubernetesApiError } from "../../../src/node/kubernetes-api-client.js";
import { PodEventRecorder } from "../../../src/node/pod-event-recorder.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("repeated Pod warnings update one Event and recover after it expires", async () => {
  const calls: Array<{ verb: string; path: string; body: Record<string, unknown> }> = [];
  let nextName = 0;
  let failure: KubernetesApiError | undefined;
  const api = {
    async create(path: string, body: Record<string, unknown>) {
      calls.push({ verb: "create", path, body });
      return { metadata: { name: `event-${++nextName}` } };
    },
    async patch(path: string, body: Record<string, unknown>) {
      calls.push({ verb: "patch", path, body });
      if (failure !== undefined) { const error = failure; failure = undefined; throw error; }
      return {};
    },
  } as unknown as KubernetesApiClient;
  const recorder = new PodEventRecorder(api, "worker");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" } };
  await Promise.all([1, 2, 3].map(() => recorder.warning(pod, "Failed", "Cannot start")));
  assert.deepEqual(calls.map((call) => call.verb), ["create", "patch", "patch"]);
  assert.equal(calls[0]?.body.count, 1);
  assert.equal(calls[0]?.body.reportingInstance, "worker");
  assert.equal(calls[1]?.body.count, 2);
  assert.equal(calls[2]?.body.count, 3);
  assert.equal(calls[2]?.path, "/api/v1/namespaces/default/events/event-1");
  failure = new KubernetesApiError(404, "NotFound", "expired");
  await recorder.warning(pod, "Failed", "Cannot start");
  assert.deepEqual(calls.slice(-2).map((call) => call.verb), ["patch", "create"]);
  failure = new KubernetesApiError(403, "Forbidden", "denied");
  await assert.rejects(recorder.warning(pod, "Failed", "Cannot start"), /denied/);
  await recorder.warning(pod, "Failed", "Cannot start");
  assert.equal(calls.at(-1)?.body.count, 2);
  await recorder.warning(pod, "Failed", "Different failure");
  assert.equal(calls.at(-1)?.verb, "create");
  await recorder.normal(pod, "Failed", "Different failure");
  assert.equal(calls.at(-1)?.body.type, "Normal");
  assert.equal(calls.at(-1)?.verb, "create");
  await recorder.normal(pod, "Started", "Container started", undefined, "spec.containers{one}");
  await recorder.normal(pod, "Started", "Container started", undefined, "spec.containers{two}");
  assert.equal(calls.at(-1)?.verb, "create");
  assert.equal((calls.at(-1)?.body.involvedObject as { fieldPath: string }).fieldPath, "spec.containers{two}");
  const length = calls.length;
  await recorder.warning(pod, "Failed", "Cancelled", AbortSignal.abort());
  assert.equal(calls.length, length);
  const queuedAbort = new AbortController();
  const queuedWarning = recorder.warning(pod, "Cancelled", "Cancelled before sending", queuedAbort.signal);
  queuedAbort.abort();
  await queuedWarning;
  assert.equal(calls.length, length);
});

test("Pod Event recorder evicts the oldest cached Event name", async () => {
  let creates = 0;
  let patches = 0;
  const api = {
    async create() { creates += 1; return { metadata: { name: `event-${creates}` } }; },
    async patch() { patches += 1; return {}; },
  } as unknown as KubernetesApiClient;
  const recorder = new PodEventRecorder(api, "worker");
  const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" } };

  for (let index = 0; index < 4_097; index += 1) await recorder.warning(pod, `Reason-${index}`, "event");
  await recorder.warning(pod, "Reason-0", "event");

  assert.equal(creates, 4_098);
  assert.equal(patches, 0);
});

test("node credentials can update the same Event through the API", async () => {
  const directory = await mkdtemp(join(tmpdir(), "pod-events-"));
  const tokenFile = join(directory, "tokens.csv");
  await writeFile(tokenFile, "node-token,system:node:worker,,system:nodes\n");
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token", tokenAuthFile: tokenFile });
  try {
    await server.listen();
    const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
    const endpoint = `http://127.0.0.1:${port}`;
    const recorder = new PodEventRecorder(new KubernetesApiClient(endpoint, "node-token"), "worker");
    const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default", uid: "uid" } };
    await recorder.warning(pod, "Failed", "Cannot start");
    await recorder.warning(pod, "Failed", "Cannot start");
    const events = await new KubernetesApiClient(endpoint, "admin-token").list<KubernetesObject>("/api/v1/namespaces/default/events");
    assert.equal(events.items.length, 1);
    assert.equal(events.items[0]?.count, 2);
  } finally {
    await server.close();
    await server.store.close?.();
    await rm(directory, { recursive: true, force: true });
  }
});
