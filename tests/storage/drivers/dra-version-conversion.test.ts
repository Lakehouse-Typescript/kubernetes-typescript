import assert from "node:assert/strict";
import test from "node:test";
import { convertDraVersion } from "../../../src/api/dra-version-conversion.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { DefaultScheduler } from "../../../src/scheduler/default-scheduler.js";
import { MemoryObjectStore } from "../../../src/storage/memory-object-store.js";

test("DRA beta1 converts exact requests and basic devices in both directions", () => {
  const claim: KubernetesObject = {
    apiVersion: "resource.k8s.io/v1beta1", kind: "ResourceClaim", metadata: { name: "claim" },
    spec: { devices: { requests: [
      { name: "gpu", deviceClassName: "gpu", allocationMode: "ExactCount", count: 2,
        selectors: [{ cel: { expression: "true" } }], capacity: { requests: { memory: "2Gi" } } },
      { name: "network", firstAvailable: [{ name: "fast", deviceClassName: "fast" }] },
    ] } },
  };
  const canonical = convertDraVersion(claim, "v1");
  assert.deepEqual((canonical.spec?.devices as { requests: unknown[] }).requests, [
    { name: "gpu", exactly: { deviceClassName: "gpu", allocationMode: "ExactCount", count: 2,
      selectors: [{ cel: { expression: "true" } }], capacity: { requests: { memory: "2Gi" } } } },
    { name: "network", firstAvailable: [{ name: "fast", deviceClassName: "fast" }] },
  ]);
  assert.deepEqual(convertDraVersion(canonical, "v1beta1"), claim);
  const slice: KubernetesObject = {
    apiVersion: "resource.k8s.io/v1beta1", kind: "ResourceSlice", metadata: { name: "slice" },
    spec: { driver: "example.com", nodeName: "node", pool: { name: "pool", generation: 1, resourceSliceCount: 1 },
      devices: [{ name: "gpu", basic: { attributes: { model: { string: "fast" } },
        capacity: { memory: { value: "8Gi" } }, nodeName: "node", allowMultipleAllocations: true } }] },
  };
  const stable = convertDraVersion(slice, "v1");
  assert.deepEqual((stable.spec?.devices as unknown[])[0], { name: "gpu", attributes: { model: { string: "fast" } },
    capacity: { memory: { value: "8Gi" } }, nodeName: "node", allowMultipleAllocations: true });
  assert.deepEqual(convertDraVersion(stable, "v1beta1"), slice);
});

test("DRA conversion omits empty request values and obsolete empty device fields", () => {
  const claim: KubernetesObject = {
    apiVersion: "resource.k8s.io/v1beta1", kind: "ResourceClaim", metadata: { name: "empty" },
    spec: { devices: { requests: [
      { name: "empty", deviceClassName: "", allocationMode: "", count: 0 },
      { name: "zero-count", count: 0 },
      { name: "count-only", count: 2 },
      { name: "other-fields", selectors: [] },
    ] } },
  };
  assert.deepEqual((convertDraVersion(claim, "v1").spec?.devices as { requests: unknown[] }).requests, [
    { name: "empty" }, { name: "zero-count" }, { name: "count-only", exactly: { count: 2 } },
    { name: "other-fields", exactly: { selectors: [] } },
  ]);

  const slice: KubernetesObject = {
    apiVersion: "resource.k8s.io/v1beta1", kind: "ResourceSlice", metadata: { name: "empty" },
    spec: { nodeName: "", allNodes: false, devices: [{ name: "device", basic: {} }] },
  };
  const converted = convertDraVersion(slice, "v1");
  assert.deepEqual(converted.spec, { devices: [{ name: "device" }] });
});

test("DRA clients and the scheduler share claims and slices across versions", async () => {
  const registry = new ResourceRegistry(), store = new MemoryObjectStore();
  const group = "resource.k8s.io";
  const beta = registry.getByPlural("resourceclaims", group, "v1beta1")!;
  const legacy = { ...beta, storageVersion: "v1beta1" };
  await store.create(legacy, {
    apiVersion: group + "/v1beta1", kind: "ResourceClaim", metadata: { name: "old", namespace: "default", uid: "old-uid" },
    spec: { devices: { requests: [{ name: "gpu", deviceClassName: "gpu" }] } },
  });
  const server = new KubeApiServer({ runtimeConfig: "resource.k8s.io/v1beta1=true,resource.k8s.io/v1beta2=true", host: "127.0.0.1", port: 0, store, bearerToken: "admin-token" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const base = "http://127.0.0.1:" + port + "/apis/" + group + "/";
  const headers = { authorization: "Bearer admin-token", "content-type": "application/json" };
  try {
    const old = await fetch(base + "v1/namespaces/default/resourceclaims/old", { headers });
    const converted = await old.json() as KubernetesObject;
    assert.equal(old.status, 200, JSON.stringify(converted));
    assert.deepEqual(converted.spec?.devices, { requests: [{ name: "gpu", exactly: { deviceClassName: "gpu" } }] });
    assert.equal(await store.get(legacy, "default", "old"), undefined);

    const template = {
      apiVersion: group + "/v1beta1", kind: "ResourceClaimTemplate", metadata: { name: "template" },
      spec: { spec: { devices: { requests: [{ name: "gpu", deviceClassName: "gpu" }] } } },
    };
    const created = await fetch(base + "v1beta1/namespaces/default/resourceclaimtemplates", {
      method: "POST", headers, body: JSON.stringify(template),
    });
    assert.equal(created.status, 201, await created.text());
    const stable = await fetch(base + "v1/namespaces/default/resourceclaimtemplates/template", { headers });
    const result = await stable.json() as KubernetesObject;
    assert.equal(stable.status, 200, JSON.stringify(result));
    assert.deepEqual(result.spec?.spec, { devices: { requests: [{ name: "gpu", exactly: {
      deviceClassName: "gpu", allocationMode: "ExactCount", count: 1,
    } }] } });
    const slice = {
      apiVersion: group + "/v1beta1", kind: "ResourceSlice", metadata: { name: "slice" },
      spec: { driver: "example.com", nodeName: "node", pool: { name: "pool", generation: 1, resourceSliceCount: 1 },
        devices: [{ name: "gpu", basic: { capacity: { memory: { value: "8Gi" } } } }] },
    };
    const published = await fetch(base + "v1beta1/resourceslices", { method: "POST", headers, body: JSON.stringify(slice) });
    assert.equal(published.status, 201, await published.text());
    const read = await fetch(base + "v1beta2/resourceslices/slice", { headers });
    const sliceResult = await read.json() as KubernetesObject;
    assert.equal(read.status, 200, JSON.stringify(sliceResult));
    assert.deepEqual((sliceResult.spec?.devices as unknown[])[0], { name: "gpu", capacity: { memory: { value: "8Gi" } } });
    assert.equal((await store.get(registry.getByPlural("resourceslices", group, "v1")!, undefined, "slice"))?.apiVersion, group + "/v1");

    const deviceClass = await fetch(base + "v1beta1/deviceclasses", {
      method: "POST", headers, body: JSON.stringify({ apiVersion: group + "/v1beta1", kind: "DeviceClass",
        metadata: { name: "gpu" }, spec: {} }),
    });
    assert.equal(deviceClass.status, 201, await deviceClass.text());
    const nodes = registry.getByPlural("nodes")!, pods = registry.getByPlural("pods")!;
    await store.create(nodes, { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      status: { allocatable: { cpu: "4", memory: "8Gi", pods: "100" }, conditions: [{ type: "Ready", status: "True" }] } });
    await store.create(pods, { apiVersion: "v1", kind: "Pod", metadata: { name: "app", namespace: "default", uid: "pod-uid" },
      spec: { containers: [{ name: "app", image: "example" }], resourceClaims: [{ name: "gpu", resourceClaimName: "old" }] } });
    const controller = new AbortController();
    const errors: unknown[] = [];
    const running = new DefaultScheduler(store, registry, { onError: (error) => errors.push(error) }).run(controller.signal);
    try {
      const deadline = Date.now() + 5_000;
      while ((await store.get(pods, "default", "app"))?.spec?.nodeName !== "node") {
        if (Date.now() > deadline) assert.fail("scheduler did not allocate the beta1 claim: " + String(errors));
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      }
      const allocated = await store.get(registry.getByPlural("resourceclaims", group, "v1")!, "default", "old");
      const allocation = allocated?.status?.allocation as { devices: { results: Array<{ device: string }> } };
      assert.equal(allocation.devices.results[0]?.device, "gpu");
      assert.deepEqual(allocated?.status?.reservedFor, [{ resource: "pods", name: "app", uid: "pod-uid" }]);
    } finally {
      controller.abort();
      await running;
    }
  } finally {
    await server.close();
    await server.store.close?.();
  }
});
