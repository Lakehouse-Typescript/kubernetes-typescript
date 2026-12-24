// Schedules a backlog of Pods that use one costly scheduler feature each.
import { parseArgs } from "node:util";
import { ResourceRegistry } from "../src/api/resources.ts";
import { DefaultScheduler } from "../src/scheduler/default-scheduler.ts";
import { MemoryObjectStore } from "../src/storage/memory-object-store.ts";

const cases = ["plain", "spread", "affinity", "unschedulable", "preemption", "local-volumes", "devices"];
const { values } = parseArgs({ options: {
  case: { type: "string", default: "" }, nodes: { type: "string", default: "300" },
  pods: { type: "string", default: "3000" }, pending: { type: "string", default: "300" },
} });
const nodeCount = Number(values.nodes), podCount = Number(values.pods), pendingCount = Number(values.pending);
if (![nodeCount, podCount, pendingCount].every((count) => Number.isSafeInteger(count) && count > 0)) throw new Error("counts must be positive integers");
if (values.case !== "" && !cases.includes(values.case)) throw new Error("case must be one of " + cases.join(", "));

async function measure(name) {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const resource = (plural, group = "") => registry.getByPlural(plural, group, "v1");
  const pods = resource("pods"), perNode = Math.ceil(podCount / nodeCount);
  const cpu = name === "preemption" ? perNode : 1_000;
  for (let index = 0; index < nodeCount; index++) await store.create(resource("nodes"), { apiVersion: "v1", kind: "Node",
    metadata: { name: "node-" + index, labels: { "kubernetes.io/hostname": "node-" + index, "topology.kubernetes.io/zone": "zone-" + index % 3 } },
    status: { allocatable: { cpu: String(cpu), memory: "4Ti", pods: "2000" }, conditions: [{ type: "Ready", status: "True" }] } });
  for (let index = 0; index < 20; index++) await store.create(resource("services"), { apiVersion: "v1", kind: "Service",
    metadata: { name: "app-" + index, namespace: "default" }, spec: { selector: name === "spread" ? { app: "app-" + index } : { none: "app-" + index } } });
  const pod = (id, index, spec = {}) => {
    const labels = { app: "app-" + index % 20 };
    const affinity = name !== "affinity" ? undefined : { podAntiAffinity: { preferredDuringSchedulingIgnoredDuringExecution: [
      { weight: 100, podAffinityTerm: { topologyKey: "kubernetes.io/hostname", labelSelector: { matchLabels: labels } } }] } };
    return { apiVersion: "v1", kind: "Pod", metadata: { name: id, namespace: "default", uid: id, labels }, status: { phase: "Pending" },
      spec: { containers: [{ name: "app", image: "app", resources: { requests: { cpu: "1", memory: "64Mi" } } }],
        ...(affinity === undefined ? {} : { affinity }), ...spec } };
  };
  for (let index = 0; index < podCount; index++) await store.create(pods, pod("assigned-" + index, index, { nodeName: "node-" + index % nodeCount }));
  if (name === "local-volumes") {
    await store.create(resource("storageclasses", "storage.k8s.io"), { apiVersion: "storage.k8s.io/v1", kind: "StorageClass", metadata: { name: "local" },
      provisioner: "kubernetes.io/no-provisioner", volumeBindingMode: "WaitForFirstConsumer" });
    for (let index = 0; index < nodeCount; index++) await store.create(resource("persistentvolumes"), { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "volume-" + index }, spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], storageClassName: "local",
        local: { path: "/data" }, nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [
          { key: "kubernetes.io/hostname", operator: "In", values: ["node-" + index] }] }] } } } });
  }
  if (name === "devices") {
    await store.create(resource("deviceclasses", "resource.k8s.io"), { apiVersion: "resource.k8s.io/v1", kind: "DeviceClass", metadata: { name: "gpu" },
      spec: { selectors: [{ cel: { expression: "device.driver == 'example.com' && device.attributes['example.com'].model == 'large'" } }] } });
    for (let index = 0; index < nodeCount; index++) await store.create(resource("resourceslices", "resource.k8s.io"), { apiVersion: "resource.k8s.io/v1",
      kind: "ResourceSlice", metadata: { name: "slice-" + index }, spec: { driver: "example.com", nodeName: "node-" + index,
        pool: { name: "node-" + index, generation: 1, resourceSliceCount: 1 },
        devices: Array.from({ length: 8 }, (_, device) => ({ name: "gpu-" + device, attributes: { model: { string: "large" } } })) } });
  }
  const watch = await store.watch({ resource: pods, includeInitialState: false }), stop = new AbortController(), errors = [];
  const scheduler = new DefaultScheduler(store, registry, {
    onError: (error) => errors.push(String(error)),
    onPreempt: async (preemptor, node, victims) => {
      const latest = await store.get(pods, "default", preemptor.metadata.name);
      await store.update(pods, { ...latest, status: { ...latest.status, nominatedNodeName: node } }, latest.metadata.resourceVersion);
      for (const victim of victims) await store.delete(pods, "default", victim.metadata.name);
    },
  });
  const waiting = new Set();
  for (let index = 0; index < pendingCount; index++) {
    const id = "pending-" + index, spec = {};
    if (name === "unschedulable") spec.nodeSelector = { none: "none" };
    if (name === "preemption") spec.priority = 1_000;
    if (name === "local-volumes") {
      if (index >= nodeCount) break;
      spec.volumes = [{ name: "data", persistentVolumeClaim: { claimName: id } }];
      await store.create(resource("persistentvolumeclaims"), { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: id, namespace: "default", uid: id },
        spec: { storageClassName: "local", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
    }
    if (name === "devices") {
      if (index >= nodeCount * 8) break;
      spec.resourceClaims = [{ name: "gpu", resourceClaimName: id }];
      await store.create(resource("resourceclaims", "resource.k8s.io"), { apiVersion: "resource.k8s.io/v1", kind: "ResourceClaim",
        metadata: { name: id, namespace: "default", uid: id }, spec: { devices: { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu" } }] } } });
    }
    waiting.add(id);
    await store.create(pods, pod(id, index, spec));
  }
  const total = waiting.size, wall = performance.now(), before = process.cpuUsage();
  const running = scheduler.run(stop.signal), timeout = setTimeout(() => watch.close(), 110_000);
  // A Pod with a local volume is done once its volume is reserved: nothing here completes the binding.
  const reserved = name !== "local-volumes" ? undefined : (async () => {
    const claims = await store.watch({ resource: resource("persistentvolumes"), includeInitialState: false });
    for await (const event of claims.events) if (event.object?.spec?.claimRef !== undefined && waiting.delete(event.object.spec.claimRef.name) &&
      waiting.size === 0) { claims.close(); watch.close(); }
  })();
  for await (const event of watch.events) {
    if (event.type === "BOOKMARK") continue;
    const { metadata, spec, status } = event.object;
    if (name === "unschedulable" ? status?.conditions !== undefined : spec?.nodeName !== undefined) waiting.delete(metadata.name);
    if (waiting.size === 0) break;
  }
  void reserved;
  clearTimeout(timeout);
  const used = process.cpuUsage(before), ms = performance.now() - wall;
  stop.abort();
  watch.close();
  await running;
  await store.close();
  console.log(JSON.stringify({ case: name, nodes: nodeCount, pods: podCount, pending: total, unfinished: waiting.size, ms: Math.round(ms),
    cpuMs: Math.round((used.user + used.system) / 1_000), msPerPod: +(ms / total).toFixed(2), errors: errors.slice(0, 2) }));
}

for (const name of values.case === "" ? cases : [values.case]) await measure(name);
process.exit(0);
