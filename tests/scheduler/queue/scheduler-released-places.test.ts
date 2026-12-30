import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry, type ResourceDefinition } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { WatchedObjects } from "../../../src/scheduler/watched-objects.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";
import type { StoreUpdateOptions } from "../../../src/storage/object-store.js";

const registry = new ResourceRegistry();
const resource = (plural: string, group = ""): ResourceDefinition => registry.getByPlural(plural, group, "v1")!;
const pods = resource("pods"), nodes = resource("nodes"), claims = resource("persistentvolumeclaims");

/** Runs something between the decision for a Pod and the write of its binding. */
class BindingStore extends MemoryObjectStore {
  beforeBinding = async (_pod: KubernetesObject): Promise<void> => undefined;
  override async update(target: ResourceDefinition, object: KubernetesObject, version?: string, options?: StoreUpdateOptions): Promise<KubernetesObject> {
    if (options?.subresource === "binding") await this.beforeBinding(object);
    return super.update(target, object, version);
  }
}

const node = (name: string): KubernetesObject => ({ apiVersion: "v1", kind: "Node", metadata: { name, uid: "node-" + name }, spec: {},
  status: { allocatable: { cpu: "1", memory: "4Gi", pods: "10" }, conditions: [{ type: "Ready", status: "True" }] } });
const pod = (name: string, spec: Record<string, unknown> = {}): KubernetesObject => ({ apiVersion: "v1", kind: "Pod",
  metadata: { name, namespace: "default", uid: "uid-" + name },
  spec: { containers: [{ name: "app", image: "app", resources: { requests: { cpu: "1" } } }], ...spec } });

interface Cluster {
  store: BindingStore;
  preemptions: string[];
  start(): void;
  /** The node of the Pod once it has one. The retry of last resort would take 300 seconds. */
  placed(name: string): Promise<string>;
  retries(): string[];
}

async function withCluster(names: string[], run: (cluster: Cluster) => Promise<void>): Promise<void> {
  const store = new BindingStore(), stop = new AbortController(), preemptions: string[] = [];
  for (const name of names) await store.create(nodes, node(name));
  const scheduler = new DefaultScheduler(store, registry, {
    podInitialBackoffSeconds: 0.05, podMaxBackoffSeconds: 0.1, onError: () => undefined,
    onPreempt: async (preemptor, nodeName, victims) => {
      preemptions.push(`${preemptor.metadata.name} evicts ${victims.map((victim) => victim.metadata.name).join()} from ${nodeName}`);
      const latest = (await store.get(pods, "default", preemptor.metadata.name!))!;
      await store.update(pods, { ...latest, status: { ...latest.status, nominatedNodeName: nodeName } }, latest.metadata.resourceVersion);
      for (const victim of victims) await store.delete(pods, "default", victim.metadata.name!);
    },
  });
  let running: Promise<void> | undefined;
  try {
    await run({ store, preemptions, start: () => { running = scheduler.run(stop.signal); },
      placed: async (name) => {
        for (const end = Date.now() + 5_000; Date.now() < end; await new Promise((resolve) => setTimeout(resolve, 10))) {
          const found = (await store.get(pods, "default", name))?.spec?.nodeName;
          if (typeof found === "string") return found;
        }
        return "(waiting)";
      },
      retries: () => [...(scheduler as unknown as { backoff: { failures: Map<string, unknown> } }).backoff.failures.keys()],
    });
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
}

test("a Pod that is deleted while its binding is written makes room for the Pods that wait", () => withCluster(["a"], async (cluster) => {
  const { store } = cluster;
  store.beforeBinding = async (bound) => {
    if (bound.metadata.name !== "first") return;
    await new Promise((resolve) => setTimeout(resolve, 60));
    await store.delete(pods, "default", "first");
  };
  await store.create(pods, pod("first", { priority: 10 }));
  await store.create(pods, pod("second"));
  cluster.start();
  assert.equal(await cluster.placed("second"), "a");
  assert.deepEqual(cluster.retries(), [], "nothing is remembered about the deleted Pod");
}));

test("no Pod is evicted when the room becomes free before the preemption", () => withCluster(["a", "b"], async (cluster) => {
  const { store } = cluster;
  await store.create(pods, pod("running", { nodeName: "b" }));
  store.beforeBinding = async (bound) => {
    if (bound.metadata.name !== "top") return;
    await new Promise((resolve) => setTimeout(resolve, 40));
    await store.delete(pods, "default", "top");
  };
  await store.create(pods, pod("top", { priority: 1_000 }));
  await store.create(pods, pod("middle", { priority: 500 }));
  cluster.start();
  assert.equal(await cluster.placed("middle"), "a");
  assert.deepEqual(cluster.preemptions, []);
  assert.equal(await cluster.placed("running"), "b");
}));

test("a Pod that waited for its volume can be preempted as soon as it is bound", () => withCluster(["a"], async (cluster) => {
  const { store } = cluster;
  await store.create(resource("storageclasses", "storage.k8s.io"), { apiVersion: "storage.k8s.io/v1", kind: "StorageClass",
    metadata: { name: "wait" }, provisioner: "example.com/p", volumeBindingMode: "WaitForFirstConsumer" });
  await store.create(claims, { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data", namespace: "default", uid: "data" },
    spec: { storageClassName: "wait", accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } });
  await store.create(pods, pod("low", { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "data" } }] }));
  cluster.start();
  let claim = (await store.get(claims, "default", "data"))!;
  while (claim.metadata.annotations?.["volume.kubernetes.io/selected-node"] !== "a") {
    await new Promise((resolve) => setTimeout(resolve, 10));
    claim = (await store.get(claims, "default", "data"))!;
  }
  await store.create(pods, pod("high", { priority: 1_000 }));
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.deepEqual(cluster.preemptions, [], "a Pod that still waits for its volume is no victim");

  await store.create(resource("persistentvolumes"), { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "volume", uid: "volume" },
    spec: { capacity: { storage: "1Gi" }, accessModes: ["ReadWriteOnce"], storageClassName: "wait",
      claimRef: { name: "data", namespace: "default", uid: "data" }, csi: { driver: "example.com/p", volumeHandle: "x" } } });
  await store.update(claims, { ...claim, metadata: { ...claim.metadata,
    annotations: { ...claim.metadata.annotations, "pv.kubernetes.io/bind-completed": "yes" } },
  spec: { ...claim.spec, volumeName: "volume" }, status: { phase: "Bound" } }, claim.metadata.resourceVersion);
  assert.equal(await cluster.placed("high"), "a");
  assert.deepEqual(cluster.preemptions, ["high evicts low from a"]);
}));

test("a late answer to a binding does not bring back a Pod that a new watch no longer reports", () => {
  for (const others of [0, 1]) {
    const watched = new WatchedObjects([pods], () => undefined);
    const at = (version: string, name: string, spec: Record<string, unknown> = {}): KubernetesObject => {
      const result = pod(name, spec);
      return { ...result, metadata: { ...result.metadata, resourceVersion: version } };
    };
    watched.seed(pods, [{ type: "ADDED", revision: "5", object: at("5", "gone") }], "5");
    // Bound at revision 6 and deleted at revision 7. The new watch starts at revision 8.
    watched.seed(pods, Array.from({ length: others }, () => ({ type: "ADDED" as const, revision: "8", object: at("4", "other") })), "8");
    watched.written(pods, at("6", "gone", { nodeName: "a" }));
    watched.flush();
    assert.deepEqual(watched.list(pods).map((object) => object.metadata.name), others === 0 ? [] : ["other"]);
  }
});
