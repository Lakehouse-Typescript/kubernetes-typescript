import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  scenario: { type: "string", default: "csi" }, nodes: { type: "string", default: "200" },
  pods: { type: "string", default: "10000" }, cycles: { type: "string", default: "50" },
  "attachments-per-node": { type: "string", default: "0" }, "assign-each-cycle": { type: "boolean", default: false },
  limited: { type: "boolean", default: false },
  build: { type: "string" },
} });
const nodeCount = Number(values.nodes), podCount = Number(values.pods), cycles = Number(values.cycles);
const attachmentsPerNode = Number(values["attachments-per-node"]);
if (!["csi", "rwop", "inline"].includes(values.scenario) ||
  ![nodeCount, cycles].every((value) => Number.isSafeInteger(value) && value > 0) ||
  ![podCount, attachmentsPerNode].every((value) => Number.isSafeInteger(value) && value >= 0) || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes and scenario");
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (file) => import(new URL(file + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { DefaultScheduler }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("scheduler/default-scheduler"),
]);
const store = new MemoryObjectStore(), scheduler = new DefaultScheduler(store, new ResourceRegistry());
const driver = "example.csi.test";
const storage = { claimsByKey: new Map(), volumesByName: new Map(), storageClassesByName: new Map(),
  csiDriversByName: new Map(), csiNodesByName: new Map(), volumeAttachments: [], capacities: [], assumedVolumeClaims: new Map() };
const dynamic = { claimsByKey: new Map(), deviceClassesByName: new Map(), deviceClassesByExtendedResourceName: new Map(),
  devices: [], devicesById: new Map(), sharedCountersByPool: new Map() };
const selectors = { services: [], replicationControllers: [], replicaSets: [], statefulSets: [] };
const nodes = Array.from({ length: nodeCount }, (_, index) => {
  const name = `node-${index}`;
  storage.csiNodesByName.set(name, { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name },
    spec: { drivers: [{ name: driver, allocatable: { count: Math.ceil(podCount / nodeCount) + cycles + 10 } }] } });
  for (let item = 0; item < attachmentsPerNode; item++) storage.volumeAttachments.push({
    apiVersion: "storage.k8s.io/v1", kind: "VolumeAttachment", metadata: { name: `attachment-${index}-${item}` },
    spec: { nodeName: name, attacher: driver, source: { inlineVolumeSpec: { csi: { driver, volumeHandle: `attachment-${index}-${item}` } } } },
  });
  return { apiVersion: "v1", kind: "Node", metadata: { name }, status: {
    allocatable: { cpu: "1000", memory: "1Ti", pods: "100000" }, conditions: [{ type: "Ready", status: "True" }],
  } };
});
function volumeFor(name) {
  if (values.scenario === "inline") return { name: "disk", iscsi: { iqn: `iqn.example:${name}` } };
  const claimName = `claim-${name}`, volumeName = `volume-${name}`;
  const accessModes = [values.scenario === "rwop" ? "ReadWriteOncePod" : "ReadWriteOnce"];
  const claim = { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: claimName, namespace: "default", uid: claimName,
    annotations: { "pv.kubernetes.io/bind-completed": "yes" } }, spec: {
    volumeName, accessModes, resources: { requests: { storage: "1Gi" } },
  } };
  storage.claimsByKey.set(`default/${claimName}`, claim);
  storage.volumesByName.set(volumeName, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: volumeName },
    spec: { capacity: { storage: "1Gi" }, accessModes, claimRef: { name: claimName, namespace: "default", uid: claimName },
      csi: { driver, volumeHandle: `handle-${name}` } } });
  return { name: "data", persistentVolumeClaim: { claimName } };
}
function pod(name, volume, nodeName) {
  return { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name },
    spec: { containers: [{ name: "app", resources: { requests: { cpu: "10m", memory: "8Mi" } } }], volumes: [volume],
      ...(nodeName === undefined ? {} : { nodeName }) } };
}
const pods = Array.from({ length: podCount }, (_, index) => pod(`resident-${index}`, volumeFor(`resident-${index}`), `node-${index % nodeCount}`));
const usage = scheduler.assignedUsageFor(pods, nodes), ports = new Map();
let next = 0;
const pending = values["assign-each-cycle"] ? undefined : pod("pending", volumeFor("pending"));
async function candidates() {
  const incoming = pending ?? pod(`pending-${next}`, volumeFor(`pending-${next}`));
  const result = await scheduler.candidatesForPod(incoming, pods, nodes, [], usage, ports, storage, dynamic, selectors, !values.limited);
  if (result.length === 0) throw new Error("No feasible nodes");
  if (values["assign-each-cycle"]) {
    const name = result[0].name, assigned = { ...incoming, spec: { ...incoming.spec, nodeName: name } };
    scheduler.updatePodIndexes(pods, undefined, assigned);
    pods.push(assigned);
    const nodeUsage = usage.get(name) ?? new Map(), requests = scheduler.schedulingRequests(assigned);
    requests.set("pods", 1n);
    for (const [resource, amount] of requests) nodeUsage.set(resource, (nodeUsage.get(resource) ?? 0n) + amount);
    usage.set(name, nodeUsage);
    next++;
  }
  return result;
}
try {
  global.gc(); global.gc();
  const initialHeap = process.memoryUsage().heapUsed, coldCpu = process.cpuUsage(), coldStart = performance.now();
  await candidates();
  const coldElapsed = performance.now() - coldStart, coldUsed = process.cpuUsage(coldCpu);
  global.gc(); global.gc();
  const retainedHeap = (process.memoryUsage().heapUsed - initialHeap) / (1024 * 1024);
  for (let index = 1; index < 3; index++) await candidates();
  global.gc(); global.gc();
  const cpu = process.cpuUsage(), start = performance.now(), samples = [];
  let result;
  for (let index = 0; index < cycles; index++) {
    const begin = performance.now();
    result = await candidates();
    samples.push(performance.now() - begin);
  }
  const used = process.cpuUsage(cpu), elapsed = performance.now() - start;
  samples.sort((left, right) => left - right);
  const signature = createHash("sha256").update(JSON.stringify(result.map(({ name, score }) => [name, score]))).digest("hex");
  const round = (value) => +value.toFixed(2);
  console.log(JSON.stringify({ scenario: values.scenario, nodes: nodeCount, pods: podCount, cycles, attachmentsPerNode,
    assignEachCycle: values["assign-each-cycle"], limited: values.limited, signature, coldCpuMs: round((coldUsed.user + coldUsed.system) / 1000),
    coldElapsedMs: round(coldElapsed), retainedHeapMiB: round(retainedHeap),
    cpuMs: round((used.user + used.system) / 1000), elapsedMs: round(elapsed),
    p50Ms: round(samples[Math.floor(samples.length / 2)]), p95Ms: round(samples[Math.ceil(samples.length * 0.95) - 1]) }));
} finally { await store.close(); }
