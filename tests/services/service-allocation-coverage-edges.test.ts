import assert from "node:assert/strict";
import test from "node:test";
import { ResourceRegistry } from "../../src/api/resources.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { ServiceAllocator } from "../../src/cluster/service-allocation.js";
import { MemoryObjectStore } from "../../src/storage/memory-object-store.js";

function service(name: string, spec: Record<string, unknown>): KubernetesObject {
  return { apiVersion: "v1", kind: "Service", metadata: { name, namespace: "default" }, spec };
}

test("Service allocation clears load balancer-only fields during type changes", async () => {
  const store = new MemoryObjectStore();
  const allocator = new ServiceAllocator(store, new ResourceRegistry(), { nodePortRange: "30000-30010" });
  try {
    await allocator.initialize();
    const loadBalancer = await allocator.create(service("transition", {
      type: "LoadBalancer",
      loadBalancerClass: null,
      externalTrafficPolicy: "Local",
      ports: [{ port: 80 }],
    }));
    assert.equal(loadBalancer.spec?.loadBalancerClass, undefined);
    assert.equal(typeof loadBalancer.spec?.healthCheckNodePort, "number");

    const clusterIP = await allocator.update({
      ...loadBalancer,
      spec: { ...loadBalancer.spec, type: "ClusterIP" },
      status: { loadBalancer: { ingress: [{ ip: "192.0.2.1" }] } },
    }, loadBalancer);
    assert.equal(clusterIP.spec?.allocateLoadBalancerNodePorts, undefined);
    assert.equal(clusterIP.spec?.externalTrafficPolicy, undefined);
    assert.equal(clusterIP.spec?.healthCheckNodePort, undefined);
    assert.deepEqual(clusterIP.status?.loadBalancer, {});

    const emptyPolicy = await allocator.create(service("empty-policy", {
      externalTrafficPolicy: "",
      ports: [{ port: 81 }],
    }));
    assert.equal(emptyPolicy.spec?.externalTrafficPolicy, undefined);
  } finally {
    await store.close();
  }
});
