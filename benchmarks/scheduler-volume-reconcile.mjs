import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";

const { values } = parseArgs({ options: {
  nodes: { type: "string", default: "50" }, assigned: { type: "string", default: "1000" },
  waiting: { type: "string", default: "50" }, scenario: { type: "string", default: "csi" }, build: { type: "string" },
} });
const nodeCount = Number(values.nodes), assigned = Number(values.assigned), waiting = Number(values.waiting);
if (![nodeCount, waiting].every((value) => Number.isSafeInteger(value) && value > 0) ||
  !Number.isSafeInteger(assigned) || assigned < 0 || !["csi", "rwop"].includes(values.scenario) || typeof global.gc !== "function") {
  throw new Error("Use --expose-gc and valid workload sizes and scenario");
}
const root = values.build ? pathToFileURL(resolve(values.build, "dist") + "/") : new URL("../src/", import.meta.url);
const load = (name) => import(new URL(name + (values.build ? ".js" : ".ts"), root));
const [{ ResourceRegistry }, { MemoryObjectStore }, { DefaultScheduler }] = await Promise.all([
  load("api/resources"), load("storage/memory-object-store"), load("scheduler/default-scheduler"),
]);
const registry = new ResourceRegistry(), store = new MemoryObjectStore(0);
const nodes = registry.getByPlural("nodes"), pods = registry.getByPlural("pods");
const claims = registry.getByPlural("persistentvolumeclaims"), volumes = registry.getByPlural("persistentvolumes");
const csiNodes = registry.getByPlural("csinodes", "storage.k8s.io", "v1");
if (!nodes || !pods || !claims || !volumes || !csiNodes) throw new Error("Storage and scheduling APIs are required");
const driver = "example.csi.test", errors = [];
const scheduler = new DefaultScheduler(store, registry, { onError: (error) => errors.push(String(error)) });
const accessModes = [values.scenario === "rwop" ? "ReadWriteOncePod" : "ReadWriteOnce"];
async function createPod(index, nodeName) {
  const name = "pod-" + String(index).padStart(8, "0"), claim = `claim-${index}`, volume = `volume-${index}`;
  await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: {
    name: claim, namespace: "default", uid: claim, annotations: { "pv.kubernetes.io/bind-completed": "yes" },
  }, spec: { volumeName: volume, accessModes, resources: { requests: { storage: "1Gi" } } } });
  await store.create(volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: volume, uid: volume }, spec: {
    capacity: { storage: "1Gi" }, accessModes, claimRef: { name: claim, namespace: "default", uid: claim },
    csi: { driver, volumeHandle: `handle-${index}` },
  } });
  await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "default", uid: name }, spec: {
    containers: [{ name: "app", resources: { requests: { cpu: "10m", memory: "8Mi" } } }],
    volumes: [{ name: "data", persistentVolumeClaim: { claimName: claim } }], ...(nodeName === undefined ? {} : { nodeName }),
  }, status: { phase: nodeName === undefined ? "Pending" : "Running" } });
}

try {
  for (let index = 0; index < nodeCount; index++) {
    const name = `node-${index}`;
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name, uid: name }, status: {
      allocatable: { cpu: "1000", memory: "1Ti", pods: String(assigned + waiting + 10) },
      conditions: [{ type: "Ready", status: "True" }],
    } });
    await store.create(csiNodes, { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name }, spec: {
      drivers: [{ name: driver, allocatable: { count: Math.ceil((assigned + waiting) / nodeCount) + 10 } }],
    } });
  }
  for (let index = 0; index < assigned + waiting; index++) {
    await createPod(index, index < assigned ? `node-${index % nodeCount}` : undefined);
  }
  global.gc(); global.gc();
  const cpu = process.cpuUsage(), start = performance.now();
  await scheduler.reconcile();
  const elapsed = performance.now() - start, used = process.cpuUsage(cpu);
  const scheduled = (await store.list(pods)).items.filter((pod) => Number(pod.metadata.name.slice(4)) >= assigned)
    .sort((left, right) => left.metadata.name.localeCompare(right.metadata.name));
  if (errors.length > 0 || scheduled.length !== waiting || scheduled.some((pod) => typeof pod.spec?.nodeName !== "string")) {
    throw new Error("Reconciliation did not bind every waiting Pod: " + errors.join(", "));
  }
  const signature = createHash("sha256").update(JSON.stringify(scheduled.map((pod) => [pod.metadata.name, pod.spec.nodeName]))).digest("hex");
  console.log(JSON.stringify({ scenario: values.scenario, nodes: nodeCount, assigned, waiting, signature,
    cpuMs: +((used.user + used.system) / 1000).toFixed(2), elapsedMs: +elapsed.toFixed(2),
    peakRssMiB: +(process.resourceUsage().maxRSS / 1024).toFixed(2) }));
} finally { scheduler.volumeBindings.close(); await store.close(); }
