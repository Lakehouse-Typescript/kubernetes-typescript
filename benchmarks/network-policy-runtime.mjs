import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { setImmediate as turn } from "node:timers/promises";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  scenario: { type: "string", default: "list" }, pods: { type: "string" }, payload: { type: "string" },
  local: { type: "string", default: "50" }, changes: { type: "string", default: "100" },
  projection: { type: "string" }, build: { type: "string" }, hours: { type: "string", default: "1" },
} });
const scenario = values.scenario, count = Number(values.pods ?? (scenario === "burst" ? 2_500 : 12_000));
const payload = Number(values.payload ?? (scenario === "burst" ? 0 : 32));
const local = Number(values.local), changes = Number(values.changes), hours = Number(values.hours);
const projection = values.projection ?? (scenario === "burst" ? "full" : "policy");
if (!["list", "burst", "relist"].includes(scenario) || !["full", "policy"].includes(projection) ||
    ![count, local, changes, hours].every((value) => Number.isSafeInteger(value) && value > 0) ||
    !Number.isSafeInteger(payload) || payload < 0 || count + local > 16_777_214 ||
    (scenario === "burst" && (changes - 1) * 25 >= count)) {
  throw new Error("Use list|burst, full|policy, positive counts and enough Pods for the burst");
}
if (typeof global.gc !== "function") throw new Error("Run with --expose-gc");
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const extension = values.build ? ".js" : ".ts";
const { NetworkPolicyAgent, buildNetworkPolicyPlan } = await import(new URL("node/network-policy-agent" + extension, root));
function makePod(index, isLocal, client) {
  const env = Array.from({ length: payload }, (_, item) => ({ name: `VAR_${item}`, value: `value-${index}-${item}-` + "x".repeat(32) }));
  return { apiVersion: "v1", kind: "Pod", metadata: { name: `pod-${index}`, namespace: "default", uid: `uid-${index}`,
    labels: { app: isLocal ? "web" : client ? "client" : "other" }, ...(payload ? { annotations: { description: "d".repeat(128) } } : {}) },
    spec: { nodeName: isLocal ? "worker" : "remote", containers: Array.from({ length: payload ? 3 : 1 }, (_, item) => ({
      name: `app-${item}`, image: "example/image", ...(payload ? { env } : {}), ports: [{ name: "http", containerPort: 8080 }],
    })), ...(payload ? { volumes: Array.from({ length: 8 }, (_, item) => ({ name: `vol-${item}`, emptyDir: {} })) } : {}) },
    status: { podIP: `10.${(index >> 16) & 255}.${(index >> 8) & 255}.${index & 255}`,
      ...(payload ? { containerStatuses: [{ name: "app", imageID: "i".repeat(256) }] } : {}) } };
}
const namespace = { apiVersion: "v1", kind: "Namespace", metadata: { name: "default" } };
const spec = { podSelector: { matchLabels: { app: "web" } },
  ingress: [{ from: [{ podSelector: { matchLabels: { app: "client" } } }], ports: [{ port: "http" }] }] };
const policy = { apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: "web", namespace: "default" }, spec };
const pods = scenario === "burst" ? Array.from({ length: count + local }, (_, i) => makePod(i, i < local, i >= local && (i - local) % 25 === 0)) : [];
const updates = scenario === "burst" ? Array.from({ length: changes }, (_, i) => ({
  ...pods[local + i * 25], metadata: { ...pods[local + i * 25].metadata, resourceVersion: String(i + 2) },
  status: { podIP: `10.1.${(i >> 8) & 255}.${i & 255}` },
})) : [];
let complete, calls = 0, podCount = 0, podLists = 0, finalApplied = false;
const done = new Promise((resolve) => { complete = resolve; });
const api = {
  async list(path) {
    if (path.endsWith("networkpolicies")) return { metadata: { resourceVersion: "1" }, items: [policy] };
    if (path.endsWith("namespaces")) return { metadata: { resourceVersion: "1" }, items: [namespace] };
    const url = new URL(path, "http://local"), start = Number(url.searchParams.get("continue") ?? 0);
    if (start === 0) podLists++;
    const total = scenario === "burst" ? pods.length : count, limit = Number(url.searchParams.get("limit") ?? total);
    const end = Math.min(total, start + limit);
    const items = scenario === "burst" ? pods.slice(start, end) :
      Array.from({ length: end - start }, (_, i) => makePod(start + i, (start + i) % 100 === 0, (start + i) % 25 === 0));
    return { metadata: { resourceVersion: "1", ...(end < total ? { continue: String(end) } : {}) }, items };
  },
  async *watch(path, _query, signal) {
    if (path.endsWith("/pods")) for (const object of updates) yield { type: "MODIFIED", object };
    if (!signal.aborted) await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
  },
};
const backend = {
  ...(projection === "policy" ? { podProjection: "network-policy" } : {}),
  async sync(policies, namespaces, objects, addresses, node) {
    calls++;
    podCount = objects.length;
    if (scenario !== "burst") return;
    const plan = buildNetworkPolicyPlan(4, policies, namespaces, objects, addresses, node);
    const last = updates.at(-1).status.podIP;
    if (objects.some((pod) => pod.status?.podIP === last)) {
      finalApplied = [...plan.chains.values()].some((rules) => rules.some((rule) => rule.includes(last)));
    }
    await turn();
    if (finalApplied) complete();
  },
};
const agent = new NetworkPolicyAgent(api, "worker", [], { backend }), stop = new AbortController();
const heap = () => { global.gc(); global.gc(); return process.memoryUsage().heapUsed; };
let running, timeout, timers;
try {
  if (scenario !== "list") await agent.initialize(stop.signal);
  if (scenario === "relist") {
    timers = (await import("node:test")).mock.timers;
    timers.enable({ apis: ["setTimeout"] });
  }
  const before = heap(), cpu = process.cpuUsage(), start = performance.now(), initialCalls = calls, initialLists = podLists;
  if (scenario === "list") await agent.initialize(stop.signal);
  else if (scenario === "burst") {
    running = agent.run(stop.signal);
    try {
      await Promise.race([done, new Promise((_, reject) => {
        timeout = setTimeout(() => reject(new Error("Final policy was not applied")), 120_000);
      })]);
    } finally { stop.abort(); await running; }
    if (!finalApplied) throw new Error("Final policy was not applied");
  } else {
    running = agent.run(stop.signal);
    for (let minute = 0; minute < hours * 60; minute++) {
      timers.tick(60_000);
      await turn();
    }
    stop.abort();
    await running;
  }
  const used = process.cpuUsage(cpu), elapsedMs = +(performance.now() - start).toFixed(2);
  const retainedHeapMiB = +((heap() - before) / 1_048_576).toFixed(2);
  let peakRss = process.resourceUsage().maxRSS * 1024;
  try {
    const match = /^VmHWM:\s+(\d+) kB$/m.exec(readFileSync("/proc/self/status", "utf8"));
    if (match) peakRss = Number(match[1]) * 1024;
  } catch { /* Other platforms use the process high-water mark. */ }
  console.log(JSON.stringify({ scenario, projection, pods: podCount, payload, ...(scenario === "burst" ? { local, changes } : {}),
    ...(scenario === "relist" ? { hours, podRelists: podLists - initialLists } : {}),
    backendCalls: calls - initialCalls, cpuMs: +((used.user + used.system) / 1000).toFixed(2),
    elapsedMs, retainedHeapMiB, peakRssMiB: +(peakRss / 1_048_576).toFixed(2) }));
} finally { clearTimeout(timeout); stop.abort(); await running; timers?.reset(); }
