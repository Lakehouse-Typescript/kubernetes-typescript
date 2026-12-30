import assert from "node:assert/strict";
import test from "node:test";
import { record, records } from "../../src/api/json.js";
import { KubeApiServer } from "../../src/server/kube-api-server.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

test("the Kubernetes Service publishes and retires API server endpoints across replicas", async () => {
  const store = new MemoryObjectStore();
  const first = new KubeApiServer({ host: "127.0.0.1", port: 0, advertisePort: 6443, store });
  const second = new KubeApiServer({ host: "127.0.0.1", port: 0, advertisePort: 6444, store });
  const services = first.registry.getByPlural("services")!;
  const endpoints = first.registry.getByPlural("endpoints")!;
  const slices = first.registry.getByPlural("endpointslices", "discovery.k8s.io", "v1")!;
  try {
    await first.listen();
    await second.listen();
    const service = await store.get(services, "default", "kubernetes");
    assert.equal(record(service?.spec)?.clusterIP, "10.96.0.1");
    assert.deepEqual(records(record(service?.spec)?.ports).map((port) => port.port), [443]);
    const ports = async () => records((await store.get(endpoints, "default", "kubernetes"))?.subsets)
      .flatMap((subset) => records(subset.ports).map((port) => port.port)).sort();
    assert.deepEqual(await ports(), [6443, 6444]);
    assert.equal((await store.list(slices, "default")).items.length, 2);
    await first.close();
    assert.deepEqual(await ports(), [6444]);
    assert.equal((await store.list(slices, "default")).items.length, 1);
  } finally {
    await first.close();
    await second.close();
  }
});
