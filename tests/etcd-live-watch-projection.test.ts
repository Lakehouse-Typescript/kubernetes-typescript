import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { ResourceRegistry } from "../src/api/resources.js";
import { projectEndpointPod, projectEndpointPodChange } from "../src/cluster/endpoint-pod.js";
import { EtcdV3ObjectStore } from "../src/storage/etcd-v3-object-store.js";
import type { StoreWatchEvent } from "../src/storage/object-store.js";

const endpoint = process.env.KUBERNETES_TEST_ETCD_ENDPOINT;

async function nextChange(events: AsyncIterable<StoreWatchEvent>): Promise<StoreWatchEvent> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const next = await Promise.race([events[Symbol.asyncIterator]().next(), new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error("watch timed out")), 5_000);
    })]);
    if (next.done) throw new Error("watch closed");
    return next.value;
  } finally { if (timer !== undefined) clearTimeout(timer); }
}

test("live etcd shares resource events across namespace watches", { skip: !endpoint, timeout: 30_000 }, async () => {
  const resource = new ResourceRegistry().getByPlural("configmaps")!;
  const options = { endpoints: [endpoint!], prefix: "/kts-namespace-watch/" + randomUUID(), compactionIntervalMs: 0 };
  const reader = new EtcdV3ObjectStore(options), writer = new EtcdV3ObjectStore(options);
  const watches: Array<Awaited<ReturnType<typeof reader.watch>>> = [];
  const created: Array<{ namespace: string; name: string }> = [];
  try {
    for (const namespace of ["first", "second", undefined]) {
      watches.push(await reader.watch({ resource, namespace, includeInitialState: false }));
    }
    for (const namespace of ["second", "first"]) {
      await writer.create(resource, { apiVersion: "v1", kind: "ConfigMap", metadata: { namespace, name: "sample" } });
      created.push({ namespace, name: "sample" });
    }
    for (const [index, namespaces] of [[0, ["first"]], [1, ["second"]], [2, ["second", "first"]]] as const) {
      for (const namespace of namespaces) {
        const event = await nextChange(watches[index]!.events);
        assert.equal(event.type, "ADDED");
        if (event.type !== "BOOKMARK") assert.equal(event.object.metadata.namespace, namespace);
      }
    }
  } finally {
    for (const watch of watches) watch.close();
    for (const { namespace, name } of created) await writer.delete(resource, namespace, name);
    await Promise.all([reader.close(), writer.close()]);
  }
});

test("live etcd filters endpoint Pod changes and retains selector history", { skip: !endpoint, timeout: 30_000 }, async () => {
  const pods = new ResourceRegistry().getByPlural("pods")!;
  const options = { endpoints: [endpoint!], prefix: "/kts-endpoint-watch/" + randomUUID(), compactionIntervalMs: 0 };
  const reader = new EtcdV3ObjectStore(options), writer = new EtcdV3ObjectStore(options);
  const watches: Array<Awaited<ReturnType<typeof reader.watch>>> = [];
  try {
    const initial = await writer.create(pods, { apiVersion: "v1", kind: "Pod", metadata: {
      name: "web", namespace: "default", uid: "web", labels: { app: "old" },
    }, spec: { nodeName: "worker", containers: [{ name: "web", image: "example", ports: [{ name: "http", containerPort: 80 }] }] },
    status: { phase: "Running", podIP: "10.0.0.1", conditions: [{ type: "Ready", status: "True" }] } });
    for (const node of [undefined, "worker"]) {
      watches.push(await reader.watch({ resource: pods, includeInitialState: true, ...(node === undefined ? {} : { podNodeName: node }),
        projectInitialObject: projectEndpointPod, projectLiveChange: projectEndpointPodChange, projectedObjectsOwned: true }));
    }
    const status = await writer.update(pods, { ...initial, status: { ...initial.status, containerStatuses: [{ restartCount: 1 }] } }, initial.metadata.resourceVersion);
    const moved = await writer.update(pods, { ...status, metadata: { ...status.metadata, labels: { app: "new" } },
      status: { ...status.status, podIP: "10.0.0.2" } }, status.metadata.resourceVersion);
    for (const watch of watches) {
      assert.equal(watch.initial[0]?.object.metadata.labels?.app, "old");
      const event = await nextChange(watch.events);
      assert.equal(event.type, "MODIFIED");
      if (event.type !== "MODIFIED") throw new Error("expected an update");
      assert.equal(event.object.status?.podIP, "10.0.0.2");
      assert.equal(event.previous?.metadata.labels?.app, "old");
      assert.equal(event.object.metadata.labels?.app, "new");
      event.object.metadata.labels!.app = "local";
    }
    assert.equal((await writer.get(pods, "default", "web"))?.metadata.labels?.app, "new");
    const reassigned = await writer.update(pods, { ...moved, spec: { ...moved.spec, nodeName: "other" } }, moved.metadata.resourceVersion);
    for (const [index, watch] of watches.entries()) {
      const event = await nextChange(watch.events);
      if (event.type !== "MODIFIED") throw new Error("expected a node move");
      assert.equal(event.object.spec?.nodeName, "other");
      assert.equal(event.previous?.spec?.nodeName, index === 1 ? "worker" : undefined);
    }
    const returned = await writer.update(pods, { ...reassigned, spec: { ...reassigned.spec, nodeName: "worker" } }, reassigned.metadata.resourceVersion);
    for (const [index, watch] of watches.entries()) {
      const event = await nextChange(watch.events);
      if (event.type !== "MODIFIED") throw new Error("expected a node move");
      assert.equal(event.object.spec?.nodeName, "worker");
      assert.equal(event.previous?.spec?.nodeName, index === 1 ? "other" : undefined);
    }
    await writer.delete(pods, "default", "web", returned.metadata.resourceVersion);
    for (const watch of watches) assert.equal((await nextChange(watch.events)).type, "DELETED");
  } finally {
    for (const watch of watches) watch.close();
    try { if (await writer.get(pods, "default", "web")) await writer.delete(pods, "default", "web"); }
    finally { await Promise.all([reader.close(), writer.close()]); }
  }
});
