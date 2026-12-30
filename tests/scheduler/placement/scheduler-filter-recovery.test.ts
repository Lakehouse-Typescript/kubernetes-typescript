import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

function fixture() {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const pods = registry.getByPlural("pods")!, nodes = registry.getByPlural("nodes")!;
  const claims = registry.getByPlural("persistentvolumeclaims")!, volumes = registry.getByPlural("persistentvolumes")!;
  const drivers = registry.getByPlural("csidrivers", "storage.k8s.io")!, csiNodes = registry.getByPlural("csinodes", "storage.k8s.io")!;
  const scheduler = new DefaultScheduler(store, registry);
  const internal = scheduler as unknown as { reconcile(): Promise<void>; volumeBindings: { close(): void } };
  const pod = (name: string, spec: Record<string, unknown>) => store.create(pods, {
    apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "ns", uid: name },
    spec: { containers: [{ name: "app", image: "example" }], ...spec },
  });
  const current = (name: string) => store.get(pods, "ns", name);
  const node = () => store.create(nodes, { apiVersion: "v1", kind: "Node",
    metadata: { name: "node", labels: { "topology.kubernetes.io/zone": "east" } },
    status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
  const close = async () => { internal.volumeBindings.close(); await store.close(); };
  return { store, pods, claims, volumes, drivers, csiNodes, pod, current, node, reconcile: () => internal.reconcile(), close };
}

function scheduledCondition(pod: KubernetesObject | undefined) {
  return (pod?.status?.conditions as Array<{ type: string; status: string; message: string }> | undefined)
    ?.find((condition) => condition.type === "PodScheduled");
}

test("scheduler reports host port conflicts and schedules after the port is released", async () => {
  const f = fixture();
  const containers = [{ name: "app", image: "example", ports: [{ containerPort: 8080, hostPort: 8080 }] }];
  try {
    await f.node();
    const owner = await f.pod("owner", { nodeName: "node", containers });
    await f.pod("waiting", { containers });
    await f.reconcile();
    assert.match(scheduledCondition(await f.current("waiting"))?.message ?? "", /free ports/);
    await f.store.delete(f.pods, "ns", "owner", owner.metadata.resourceVersion);
    await f.reconcile();
    assert.equal((await f.current("waiting"))?.spec?.nodeName, "node", JSON.stringify(scheduledCondition(await f.current("waiting"))));
  } finally { await f.close(); }
});

test("scheduler reports missing claims and volume zones before binding", async () => {
  const f = fixture();
  try {
    await f.node();
    await f.pod("waiting", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
    await f.reconcile();
    const missing = scheduledCondition(await f.current("waiting"));
    assert.equal(missing?.status, "False");
    assert.match(missing?.message ?? "", /persistent volumes|disk|volume zone/);
    await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "ns", uid: "claim", annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { volumeName: "disk", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } }, status: { phase: "Bound" } });
    const volume = await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume",
      metadata: { name: "disk", labels: { "topology.kubernetes.io/zone": "west" } },
      spec: { claimRef: { name: "data", namespace: "ns", uid: "claim" }, accessModes: ["ReadWriteOnce"],
        capacity: { storage: "1Gi" }, csi: { driver: "example.csi.test", volumeHandle: "disk" } }, status: { phase: "Bound" } });
    await f.reconcile();
    assert.match(scheduledCondition(await f.current("waiting"))?.message ?? "", /volume zone/);
    await f.store.update(f.volumes, { ...volume, metadata: { ...volume.metadata,
      labels: { "topology.kubernetes.io/zone": "east" } } });
    await f.reconcile();
    assert.equal((await f.current("waiting"))?.spec?.nodeName, "node", JSON.stringify(scheduledCondition(await f.current("waiting"))));
  } finally { await f.close(); }
});

test("scheduler waits for a required CSI driver registration and resumes when it appears", async () => {
  const f = fixture(), driver = "example.csi.test";
  try {
    await f.node();
    await f.store.create(f.drivers, { apiVersion: "storage.k8s.io/v1", kind: "CSIDriver", metadata: { name: driver },
      spec: { preventPodSchedulingIfMissing: true } });
    await f.store.create(f.claims, { apiVersion: "v1", kind: "PersistentVolumeClaim",
      metadata: { name: "data", namespace: "ns", uid: "claim", annotations: { "pv.kubernetes.io/bind-completed": "yes" } },
      spec: { volumeName: "disk", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } }, status: { phase: "Bound" } });
    await f.store.create(f.volumes, { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" },
      spec: { claimRef: { name: "data", namespace: "ns", uid: "claim" }, accessModes: ["ReadWriteOnce"],
        capacity: { storage: "1Gi" }, csi: { driver, volumeHandle: "disk" } }, status: { phase: "Bound" } });
    await f.pod("waiting", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] });
    await f.reconcile();
    assert.match(scheduledCondition(await f.current("waiting"))?.message ?? "", /max volume count/);
    await f.store.create(f.csiNodes, { apiVersion: "storage.k8s.io/v1", kind: "CSINode", metadata: { name: "node" },
      spec: { drivers: [{ name: driver, nodeID: "node", allocatable: { count: 1 } }] } });
    await f.reconcile();
    assert.equal((await f.current("waiting"))?.spec?.nodeName, "node", JSON.stringify(scheduledCondition(await f.current("waiting"))));
  } finally { await f.close(); }
});
