import assert from "node:assert/strict";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { DefaultScheduler } from "../../src/scheduler/default-scheduler.js";
import { parseSchedulerExtenders, SchedulerExtenders } from "../../src/scheduler/scheduler-extenders.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function pod(name: string, priority: number, nodeName?: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
    spec: { priority, nodeName, containers: [{ name: "app", resources: { requests: { "example.com/gpu": "1" } } }] } };
}

function node(name: string): KubernetesObject {
  return { apiVersion: "v1", kind: "Node", metadata: { name } };
}

async function close(server: Server): Promise<void> {
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}

test("scheduler extenders validate configuration and unique managed resources", () => {
  assert.deepEqual(parseSchedulerExtenders(undefined), []);
  for (const config of [
    {}, [{ urlPrefix: "relative" }], [{ urlPrefix: "http://localhost", prioritizeVerb: "score" }],
    [{ urlPrefix: "http://localhost", httpTimeout: "bad" }],
    [{ urlPrefix: "http://localhost", managedResources: [{ name: "cpu" }] }],
    [{ urlPrefix: "http://localhost", bindVerb: "bind" }, { urlPrefix: "http://localhost", bindVerb: "bind" }],
    [{ urlPrefix: "http://localhost", managedResources: [{ name: "example.com/gpu" }, { name: "example.com/gpu" }] }],
  ]) assert.throws(() => parseSchedulerExtenders(config));
  const [config] = parseSchedulerExtenders([{ urlPrefix: "http://localhost/ext/", httpTimeout: "1s250ms",
    managedResources: [{ name: "example.com/gpu", ignoredByScheduler: true }] }]);
  assert.equal(config?.urlPrefix, "http://localhost/ext");
  assert.equal(config?.timeoutMs, 1250);
});

test("scheduler extenders filter, prioritize, bind and validate preemption responses", async () => {
  const requests: Array<{ path: string; body: Record<string, unknown> }> = [];
  let invalid = false;
  let invalidPreemption = false;
  const server = createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(Buffer.from(chunk as Uint8Array));
    const body = JSON.parse(Buffer.concat(chunks).toString()) as Record<string, unknown>;
    const path = request.url ?? "";
    requests.push({ path, body });
    const result: Record<string, unknown> = {
      "/filter": invalid ? { NodeNames: ["unknown"] } : { NodeNames: ["n1"], FailedAndUnresolvableNodes: { n2: "unavailable" } },
      "/score": [{ Host: "n1", Score: 7 }, { Host: "unknown", Score: 5 }, { Host: "n2", Score: 99 }],
      "/bind": {},
      "/preempt": { NodeNameToMetaVictims: { n1: { Pods: invalidPreemption ? "invalid" : [{ UID: invalid ? "missing" : "victim" }], NumPDBViolations: 1 } } },
    };
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify(result[path]));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const urlPrefix = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const config = parseSchedulerExtenders([{ urlPrefix, filterVerb: "filter", prioritizeVerb: "score", bindVerb: "bind",
      preemptVerb: "preempt", weight: 2, nodeCacheCapable: true,
      managedResources: [{ name: "example.com/gpu", ignoredByScheduler: true }] }]);
    const errors: unknown[] = [];
    const extenders = new SchedulerExtenders(config, (error) => errors.push(error));
    const workload = pod("work", 10), victim = pod("victim", 1, "n1"), nodes = [node("n1"), node("n2")];
    assert.equal(extenders.configured, true);
    assert.deepEqual(extenders.ignoredResources, ["example.com/gpu"]);
    const filtered = await extenders.filter(workload, nodes);
    assert.deepEqual(filtered.nodes, [nodes[0]]);
    assert.deepEqual([...filtered.unresolvable], ["n2"]);
    assert.equal(filtered.reasons.get("n2"), "unavailable");
    assert.deepEqual([...await extenders.prioritize(workload, nodes)], [["n1", 140]]);
    assert.equal(await extenders.bind(workload, "n1"), true);
    const victims = new Map([["n1", { victims: [victim], pdbViolations: 0 }]]);
    assert.deepEqual((await extenders.preempt(workload, victims, [victim])).get("n1"), { victims: [victim], pdbViolations: 1 });
    assert.deepEqual(requests[0]?.body.NodeNames, ["n1", "n2"]);
    assert.deepEqual(requests[2]?.body, { PodName: "work", PodNamespace: "default", PodUID: "work", Node: "n1" });
    invalid = true;
    await assert.rejects(extenders.filter(workload, nodes), /unknown or duplicate node/);
    await assert.rejects(extenders.preempt(workload, victims, [victim]), /invalid preemption victim/);
    invalidPreemption = true;
    await assert.rejects(extenders.preempt(workload, victims, [victim]), /invalid preemption victims/);
    const ignorable = new SchedulerExtenders([{ ...config[0]!, ignorable: true }], (error) => errors.push(error));
    assert.deepEqual((await ignorable.filter(workload, nodes)).nodes, nodes);
    assert.equal(errors.length, 1);
    assert.deepEqual(await ignorable.preempt(workload, victims, [victim]), victims);
    assert.equal(errors.length, 2);
    const unrelated = { ...workload, spec: { containers: [{ name: "app" }] } };
    const count = requests.length;
    assert.deepEqual((await extenders.filter(unrelated, nodes)).nodes, nodes);
    assert.equal(await extenders.bind(unrelated, "n1"), false);
    assert.equal(requests.length, count);
  } finally { await close(server); }
});

test("extenders exchange full node objects and handle unavailable responses", async () => {
  const requests: Array<{ path: string; body: Record<string, unknown> }> = [];
  let mode: "normal" | "http-error" | "invalid-json" = "normal";
  const server = createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(Buffer.from(chunk as Uint8Array));
    const body = JSON.parse(Buffer.concat(chunks).toString()) as Record<string, unknown>;
    const path = request.url ?? "";
    requests.push({ path, body });
    if (mode === "http-error") { response.writeHead(503).end(); return; }
    if (mode === "invalid-json") { response.end("{"); return; }
    const results: Record<string, unknown> = {
      "/filter": { Nodes: { items: [node("n2")] }, FailedNodes: { n1: "busy", absent: "unknown" } },
      "/score": [{ Host: "n2", Score: 8 }, { Host: "n1", Score: -1 }, null],
      "/bind": { Error: "binding unavailable" },
      "/preempt": { NodeNameToMetaVictims: { n2: { Pods: [{ UID: "victim" }], NumPDBViolations: 0 } } },
    };
    response.end(JSON.stringify(results[path]));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    const urlPrefix = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const configs = parseSchedulerExtenders([{ urlPrefix, filterVerb: "filter", prioritizeVerb: "score", bindVerb: "bind",
      preemptVerb: "preempt", weight: 1 }]);
    const errors: unknown[] = [];
    const extenders = new SchedulerExtenders(configs, (error) => errors.push(error));
    const workload = pod("work", 10), victim = pod("victim", 1, "n2"), nodes = [node("n1"), node("n2")];
    const filtered = await extenders.filter(workload, nodes);
    assert.deepEqual(filtered.nodes, [nodes[1]]);
    assert.deepEqual([...filtered.reasons], [["n1", "busy"]]);
    assert.deepEqual((requests[0]?.body.Nodes as { items: unknown[] }).items, nodes);
    assert.equal(requests[0]?.body.NodeNames, null);
    assert.deepEqual([...await extenders.prioritize(workload, nodes)], [["n2", 80]]);
    await assert.rejects(extenders.bind(workload, "n2"), /binding unavailable/);
    const candidates = new Map([["n2", { victims: [victim], pdbViolations: 0 }]]);
    assert.deepEqual((await extenders.preempt(workload, candidates, [victim])).get("n2"), candidates.get("n2"));
    assert.deepEqual((requests[3]?.body.NodeNameToVictims as Record<string, { Pods: unknown[] }>).n2?.Pods, [victim]);
    mode = "http-error";
    await assert.rejects(extenders.filter(workload, nodes), /HTTP 503/);
    const optional = new SchedulerExtenders([{ ...configs[0]!, ignorable: true }], (error) => errors.push(error));
    assert.deepEqual((await optional.filter(workload, nodes)).nodes, nodes);
    mode = "invalid-json";
    assert.deepEqual([...await extenders.prioritize(workload, nodes)], []);
    assert.equal(errors.length, 2);
    const cancelled = new AbortController();
    cancelled.abort();
    optional.setSignal(cancelled.signal);
    assert.deepEqual((await optional.filter(workload, nodes)).nodes, nodes);
    assert.equal(errors.length, 3);
    const empty = new SchedulerExtenders([], () => assert.fail("No extender should run"));
    assert.equal(empty.configured, false);
    assert.equal(await empty.bind(workload, "n2"), false);
    assert.deepEqual((await empty.filter(workload, nodes)).nodes, nodes);
  } finally { await close(server); }
});

test("scheduler reports an extender bind response that leaves the Pod unbound", async () => {
  const server = createServer((_request, response) => {
    response.setHeader("content-type", "application/json");
    response.end("{}");
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
  const groups = registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1")!;
  const urlPrefix = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const scheduler = new DefaultScheduler(store, registry, {
    genericWorkload: true,
    extenders: parseSchedulerExtenders([{ urlPrefix, bindVerb: "bind" }]),
  });
  try {
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "web", namespace: "default" },
      spec: { containers: [{ name: "web", image: "example" }] } });
    await store.create(groups, { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: "batch", namespace: "default" }, spec: { schedulingPolicy: { gang: { minCount: 1 } } } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "worker", namespace: "default" },
      spec: { schedulingGroup: { podGroupName: "batch" }, containers: [{ name: "worker", image: "example" }] } });
    const internal = scheduler as unknown as { reconcile(): Promise<void> };
    await assert.rejects(() => internal.reconcile(), (error: unknown) => error instanceof AggregateError &&
      error.errors.length === 2 && error.errors.every((item) => item instanceof Error &&
        item.message === "scheduler extender did not bind the Pod to node"));
    assert.equal((await store.get(pods, "default", "web"))?.spec?.nodeName, undefined);
    assert.equal((await store.get(pods, "default", "worker"))?.spec?.nodeName, undefined);
  } finally {
    await store.close();
    await close(server);
  }
});

test("extender configuration validates durations and optional settings", () => {
  for (const duration of ["0", "0s", "1us", "2µs", "1ns", "2m3s", "1h"] as const) {
    const [config] = parseSchedulerExtenders([{ urlPrefix: "http://localhost", httpTimeout: duration }]);
    assert.ok(config && config.timeoutMs > 0);
  }
  for (const config of [
    [{ urlPrefix: "http://localhost", httpTimeout: 5 }],
    [{ urlPrefix: "http://localhost", httpTimeout: "1s!" }],
    [{ urlPrefix: "http://localhost", httpTimeout: "1000h" }],
    [{ urlPrefix: "http://localhost", nodeCacheCapable: "true" }],
    [{ urlPrefix: "http://localhost", tlsConfig: [] }],
    [{ urlPrefix: "http://localhost", managedResources: {} }],
    [{ urlPrefix: "http://localhost", managedResources: [null] }],
    [{ urlPrefix: "http://localhost", unexpected: true }],
  ]) assert.throws(() => parseSchedulerExtenders(config));
});
