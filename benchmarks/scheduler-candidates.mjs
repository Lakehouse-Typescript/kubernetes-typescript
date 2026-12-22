import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  nodes: { type: "string", default: "200" }, volumes: { type: "string", default: "8" },
  cycles: { type: "string", default: "200" }, mode: { type: "string", default: "plain" }, build: { type: "string" },
  "assigned-pods": { type: "string", default: "0" }, "nominated-pods": { type: "string", default: "0" },
  "matching-service": { type: "boolean", default: false },
  "assign-each-cycle": { type: "boolean", default: false },
  "hard-topology": { type: "string" },
  services: { type: "string", default: "1" },
} });
const nodesCount = Number(values.nodes), volumeCount = Number(values.volumes), cycles = Number(values.cycles);
const assigned = Number(values["assigned-pods"]), nominated = Number(values["nominated-pods"]);
const servicesCount = Number(values.services);
const hardTopology = values["hard-topology"];
if (![nodesCount, volumeCount, cycles].every((value) => Number.isSafeInteger(value) && value > 0) ||
    !Number.isSafeInteger(servicesCount) || servicesCount < 1 ||
    ![assigned, nominated].every((value) => Number.isSafeInteger(value) && value >= 0) ||
    (hardTopology !== undefined && !["hostname", "zone"].includes(hardTopology)) ||
    !["plain", "claims"].includes(values.mode) || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes and mode");
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (file) => import(new URL(file + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { DefaultScheduler }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("scheduler/default-scheduler"),
]);
const store = new MemoryObjectStore(), scheduler = new DefaultScheduler(store, new ResourceRegistry());
const nodes = Array.from({ length: nodesCount }, (_, index) => ({
  apiVersion: "v1", kind: "Node", metadata: { name: "node-" + index, labels: {
    "kubernetes.io/hostname": "node-" + index,
    ...(values["matching-service"] || hardTopology ? { "topology.kubernetes.io/zone": "zone-" + index % 3 } : {}),
  } },
  status: { allocatable: { cpu: "8", memory: "32Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] },
}));
const volumes = Array.from({ length: volumeCount }, (_, index) => values.mode === "plain"
  ? { name: "scratch-" + index, emptyDir: {} }
  : { name: "data-" + index, persistentVolumeClaim: { claimName: "data-" + index } });
const labels = values["matching-service"] || hardTopology ? { app: "web" } : undefined;
const pod = { apiVersion: "v1", kind: "Pod", metadata: { name: "pending", namespace: "default", uid: "pending", labels },
  spec: { containers: [{ name: "app", image: "example/image", resources: { requests: { cpu: "100m", memory: "128Mi" } } }], volumes,
    ...(hardTopology ? { topologySpreadConstraints: [{ maxSkew: 1,
      topologyKey: hardTopology === "hostname" ? "kubernetes.io/hostname" : "topology.kubernetes.io/zone",
      whenUnsatisfiable: "DoNotSchedule", labelSelector: { matchLabels: { app: "web" } } }] } : {}) } };
const storage = { claimsByKey: new Map(), volumesByName: new Map(), storageClassesByName: new Map(),
  csiDriversByName: new Map(), csiNodesByName: new Map(), volumeAttachments: [], capacities: [], assumedVolumeClaims: new Map() };
for (let index = 0; index < volumeCount; index++) storage.claimsByKey.set("default/data-" + index, {
  apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data-" + index, namespace: "default" },
  spec: { storageClassName: "fast", resources: { requests: { storage: (index + 1) + "Gi" } } },
});
storage.storageClassesByName.set("fast", { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "fast" },
  volumeBindingMode: "WaitForFirstConsumer", provisioner: "example.csi.test" });
const dynamic = { claimsByKey: new Map(), deviceClassesByName: new Map(), deviceClassesByExtendedResourceName: new Map(),
  devices: [], devicesById: new Map(), sharedCountersByPool: new Map() };
const selectors = { services: values["matching-service"] ? Array.from({ length: servicesCount }, (_, index) => ({
  apiVersion: "v1", kind: "Service", metadata: { name: "service-" + index, namespace: "default" },
  spec: { selector: index === servicesCount - 1 ? labels : { app: "app-" + index } },
})) : [],
  replicationControllers: [], replicaSets: [], statefulSets: [] };
const pods = Array.from({ length: assigned + nominated }, (_, index) => ({
  apiVersion: "v1", kind: "Pod", metadata: { name: `existing-${index}`, namespace: "default", uid: `existing-${index}`,
    labels: labels === undefined ? undefined : { app: index % 5 === 0 ? "other" : "web" } },
  spec: { containers: pod.spec.containers, ...(index < assigned ? { nodeName: `node-${index % nodesCount}` } : { priority: -1 }) },
  status: index < assigned ? { phase: "Running" } : { nominatedNodeName: `node-${(index - assigned) % nodesCount}` },
}));
const usage = assigned === 0 ? new Map() : scheduler.assignedUsageFor(pods, nodes), ports = new Map(), namespaces = [];
let additions = 0;
async function candidates() {
  const result = await scheduler.candidatesForPod(pod, pods, nodes, namespaces, usage, ports, storage, dynamic, selectors, true);
  if (result.length === 0 || (!hardTopology && result.length !== nodes.length)) throw new Error("Unexpected candidate count");
  if (values["assign-each-cycle"]) {
    const nodeName = hardTopology ? result[0].name : "node-" + additions % nodesCount;
    const added = { apiVersion: "v1", kind: "Pod", metadata: { name: "added-" + additions, namespace: "default",
      uid: "added-" + additions, labels: labels === undefined ? undefined : { ...labels } },
      spec: { ...pod.spec, nodeName }, status: { phase: "Running" } };
    scheduler.updatePodIndexes(pods, undefined, added);
    pods.push(added);
    const nodeUsage = usage.get(nodeName) ?? new Map(), requests = scheduler.schedulingRequests(added);
    requests.set("pods", 1n);
    for (const [name, value] of requests) nodeUsage.set(name, (nodeUsage.get(name) ?? 0n) + value);
    usage.set(nodeName, nodeUsage);
    additions++;
  }
  return result;
}
try {
  for (let index = 0; index < 10; index++) await candidates();
  global.gc();
  global.gc();
  const cpu = process.cpuUsage(), start = performance.now(), samples = [];
  let result;
  for (let index = 0; index < cycles; index++) {
    const begin = performance.now();
    result = await candidates();
    samples.push(performance.now() - begin);
  }
  const used = process.cpuUsage(cpu);
  const elapsed = performance.now() - start;
  samples.sort((left, right) => left - right);
  const signature = createHash("sha256").update(JSON.stringify(result.map((candidate) =>
    [candidate.name, candidate.score, candidate.storageClaims.map((claim) => claim.metadata.name)]))).digest("hex");
  const round = (value) => +value.toFixed(2);
  console.log(JSON.stringify({ mode: values.mode, nodes: nodesCount, volumes: volumeCount, cycles, assigned, nominated,
    matchingService: values["matching-service"], hardTopology, services: selectors.services.length,
    assignEachCycle: values["assign-each-cycle"], signature,
    cpuMs: round((used.user + used.system) / 1000), elapsedMs: round(elapsed),
    p50Ms: round(samples[Math.floor(samples.length / 2)]), p95Ms: round(samples[Math.ceil(samples.length * 0.95) - 1]) }));
} finally { await store.close(); }
