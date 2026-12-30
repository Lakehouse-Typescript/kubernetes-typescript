import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ApiError } from "../../src/api/errors.js";
import { ResourceRegistry, type ResourceDefinition } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { CsiControllerManager } from "../../src/cluster/csi-controller-manager.js";
import { csiAttachmentName } from "../../src/storage/csi-identifiers.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

type Message = Record<string, unknown>;
type Callback = (error: Error | null, response: Message) => void;
const registry = new ResourceRegistry(), driver = "example.csi.test";
const resource = (plural: string, group = "") => registry.getByPlural(plural, group, "v1")!;
const attachments = resource("volumeattachments", "storage.k8s.io"), pods = resource("pods"), nodes = resource("nodes");
const events = resource("events");

function object(apiVersion: string, kind: string, name: string, spec: Message, namespace?: string): KubernetesObject {
  return { apiVersion, kind, metadata: { name, uid: name, ...(namespace === undefined ? {} : { namespace }) }, spec };
}

async function fixture(options: { store?: MemoryObjectStore; publish?: (request: Message, callback: Callback) => void } = {}) {
  const store = options.store ?? new MemoryObjectStore(), errors: unknown[] = [], published: string[] = [], unpublished: string[] = [];
  const manager = new CsiControllerManager(store, registry, { onError: (error) => errors.push(error), retryIntervalMs: 50 });
  const internal = manager as unknown as { clients: Map<string, object>; reconcile(signal: AbortSignal): Promise<void> };
  const unary = (handler: (request: Message, callback: Callback) => void) =>
    (request: Message, _metadata: unknown, _options: unknown, callback: Callback) => {
      handler(request, callback);
      return { cancel() {} };
    };
  internal.clients.set(driver, {
    close() {},
    controllerGetCapabilities: unary((_request, callback) => callback(null, { capabilities: [] })),
    controllerPublishVolume: unary((request, callback) => {
      published.push(`${String(request.volume_id)}@${String(request.node_id)}`);
      if (options.publish === undefined) callback(null, {});
      else options.publish(request, callback);
    }),
    controllerUnpublishVolume: unary((request, callback) => {
      unpublished.push(`${String(request.volume_id)}@${String(request.node_id)}`);
      callback(null, {});
    }),
  });
  for (const name of ["one", "two"]) {
    await store.create(nodes, { ...object("v1", "Node", name, {}), status: { conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(resource("csinodes", "storage.k8s.io"),
      object("storage.k8s.io/v1", "CSINode", name, { drivers: [{ name: driver, nodeID: name }] }));
  }
  const disk = async (name: string, accessModes = ["ReadWriteOnce"]) => {
    await store.create(resource("persistentvolumes"), object("v1", "PersistentVolume", name, { accessModes, csi: { driver, volumeHandle: name } }));
    await store.create(resource("persistentvolumeclaims"), object("v1", "PersistentVolumeClaim", name, { volumeName: name }, "ns"));
  };
  const pod = (name: string, nodeName: string, claimName: string) => store.create(pods, object("v1", "Pod", name, {
    nodeName, volumes: [{ name: "data", persistentVolumeClaim: { claimName } }] }, "ns"));
  const attached = async (name: string, node: string) =>
    (await store.get(attachments, undefined, csiAttachmentName(name, driver, node)))?.status?.attached === true;
  return { store, manager, errors, published, unpublished, disk, pod, attached,
    reconcile: () => internal.reconcile(new AbortController().signal) };
}

test("a CSI driver call that hangs holds up only its own volume", { timeout: 20_000 }, async () => {
  const f = await fixture({ publish: (request, callback) => { if (request.volume_id !== "a") callback(null, {}); } });
  for (const name of ["a", "b"]) {
    await f.disk(name);
    await f.pod(name, "one", name);
  }
  const start = performance.now();
  await f.reconcile();
  assert.ok(await f.attached("b", "one"));
  await f.disk("c");
  await f.pod("c", "two", "c");
  await f.reconcile();
  assert.ok(await f.attached("c", "two"));
  assert.ok(performance.now() - start < 10_000);
  assert.deepEqual(f.published.sort(), ["a@one", "b@one", "c@two"]);
  await f.store.close();
});

test("a volume for one node is not attached to a second node until the first one let it go", async () => {
  const f = await fixture();
  await f.disk("single");
  await f.disk("shared", ["ReadWriteMany"]);
  for (const name of ["single", "shared"]) {
    await f.pod(name + "-1", "one", name);
    await f.pod(name + "-2", "two", name);
  }
  await f.reconcile();
  await f.reconcile();
  assert.deepEqual(f.published.sort(), ["shared@one", "shared@two", "single@one"]);
  const reports = (await f.store.list(events, "ns")).items;
  assert.equal(reports.length, 1);
  assert.equal(reports[0]?.reason, "FailedAttachVolume");
  assert.match(String(reports[0]?.message), /Multi-Attach error for volume "single"/);

  await f.store.delete(pods, "ns", "single-1");
  for (let pass = 0; pass < 3; pass++) await f.reconcile();
  assert.deepEqual(f.unpublished, ["single@one"]);
  assert.ok(await f.attached("single", "two"));
  await f.store.close();
});

test("a volume that the kubelet still has mounted is not detached", async () => {
  const f = await fixture();
  await f.disk("data");
  await f.pod("web", "one", "data");
  await f.reconcile();
  const setNode = async (change: (node: KubernetesObject) => KubernetesObject) => {
    const node = (await f.store.get(nodes, undefined, "one"))!;
    await f.store.update(nodes, change(node), node.metadata.resourceVersion);
  };
  await setNode((node) => ({ ...node, status: { ...node.status, volumesInUse: [`kubernetes.io/csi/${driver}^data`] } }));
  await f.store.delete(pods, "ns", "web");
  for (let pass = 0; pass < 2; pass++) await f.reconcile();
  assert.deepEqual(f.unpublished, []);
  assert.ok(await f.attached("data", "one"));

  await setNode((node) => ({ ...node, spec: { taints: [{ key: "node.kubernetes.io/out-of-service", effect: "NoExecute" }] } }));
  for (let pass = 0; pass < 2; pass++) await f.reconcile();
  assert.deepEqual(f.unpublished, ["data@one"]);
  await f.store.close();
});

test("an attachment that cannot be stored does not stop other volumes", async () => {
  class RejectingStore extends MemoryObjectStore {
    override async create(target: ResourceDefinition, value: KubernetesObject): Promise<KubernetesObject> {
      if (value.metadata.name === csiAttachmentName("a", driver, "one")) throw new ApiError("Forbidden", "denied by policy");
      return super.create(target, value);
    }
  }
  const f = await fixture({ store: new RejectingStore() });
  for (const name of ["a", "b"]) {
    await f.disk(name);
    await f.pod(name, "one", name);
  }
  await f.reconcile().catch(() => undefined);
  assert.ok(await f.attached("b", "one"));
  assert.match(String(f.errors[0]), /denied by policy/);
  await f.store.close();
});

test("Pod status changes do not start a CSI pass each", async () => {
  class CountingStore extends MemoryObjectStore {
    lists = 0;
    override async list(...args: Parameters<MemoryObjectStore["list"]>) {
      if (args[0].plural === "volumeattachments") this.lists += 1;
      return super.list(...args);
    }
  }
  const store = new CountingStore(), f = await fixture({ store });
  await f.pod("web", "one", "none");
  const manager = new CsiControllerManager(store, registry, { retryIntervalMs: 60_000 });
  const stop = new AbortController(), running = manager.run(stop.signal);
  try {
    await delay(200);
    store.lists = 0;
    for (let change = 0; change < 20; change++) {
      const pod = (await store.get(pods, "ns", "web"))!;
      await store.update(pods, { ...pod, status: { podIP: "10.0.0." + change } }, pod.metadata.resourceVersion);
      await delay(1);
    }
    await delay(50);
    assert.equal(store.lists, 0);
  } finally {
    stop.abort();
    await running;
    await store.close();
  }
});
