import assert from "node:assert/strict";
import test from "node:test";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

test("API server prunes disabled workload fields and preserves stored values", async () => {
  const server = new KubeApiServer({
    host: "127.0.0.1",
    port: 0,
    hostnameOverride: false,
    atomicWriteVolumeUserFields: false,
    imageVolume: false,
    podLevelResources: false,
    genericWorkload: false,
    compositePodGroup: false,
    podGroupPreemptionPolicy: false,
    resizePreemption: false,
    nodeDeclaredFeatures: false,
    topologyAwareWorkloadScheduling: false,
  });
  const internal = server as unknown as {
    dropDisabledWorkloadFields(object: KubernetesObject, previous?: KubernetesObject, statusOnly?: boolean): void;
  };

  try {
    const pod: KubernetesObject = { apiVersion: "v1", kind: "Pod", metadata: { name: "pod" }, spec: {
      hostnameOverride: "custom-host",
      resources: { requests: { cpu: "1" } },
      schedulingGroup: "batch",
      volumes: [
        { name: "config", configMap: { name: "config", defaultUser: 1000, items: [{ key: "app", path: "app", user: 1000 }] } },
        { name: "image", image: { reference: "example/image" } },
      ],
      containers: [{ name: "app", image: "example/app" }],
    } };
    internal.dropDisabledWorkloadFields(pod);
    assert.equal(pod.spec?.hostnameOverride, undefined);
    assert.equal(pod.spec?.resources, undefined);
    assert.equal(pod.spec?.schedulingGroup, undefined);
    const podVolumes = pod.spec?.volumes as Array<{
      configMap?: { defaultUser?: unknown; items?: Array<Record<string, unknown>> };
      image?: unknown;
    }>;
    assert.equal(podVolumes[0]?.configMap?.defaultUser, undefined);
    assert.equal(podVolumes[0]?.configMap?.items?.[0]?.user, undefined);
    assert.equal(podVolumes[1]?.image, undefined);

    const node: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "node" },
      spec: { podPreemptionPolicy: "Never" }, status: { declaredFeatures: { cpu: true } } };
    internal.dropDisabledWorkloadFields(node);
    assert.equal(node.spec?.podPreemptionPolicy, undefined);
    assert.equal(node.status?.declaredFeatures, undefined);

    const podGroup: KubernetesObject = { apiVersion: "scheduling.k8s.io/v1beta1", kind: "PodGroup",
      metadata: { name: "group" }, spec: { preemptionPolicy: "Never", parentCompositePodGroupName: "parent",
        schedulingConstraints: { minCount: 2 } } };
    internal.dropDisabledWorkloadFields(podGroup);
    assert.equal(podGroup.spec?.parentCompositePodGroupName, undefined);
    assert.equal(podGroup.spec?.schedulingConstraints, undefined);

    const workload: KubernetesObject = { apiVersion: "scheduling.k8s.io/v1beta1", kind: "Workload",
      metadata: { name: "workload" }, spec: { podGroupTemplates: [
        { schedulingConstraints: { minCount: 2 }, podGroupTemplates: [{ schedulingConstraints: { minCount: 1 } }] },
      ], compositePodGroupTemplates: [{ name: "child" }] } };
    internal.dropDisabledWorkloadFields(workload);
    assert.equal(workload.spec?.compositePodGroupTemplates, undefined);
    const workloadTemplates = workload.spec?.podGroupTemplates as Array<{
      schedulingConstraints?: unknown;
      podGroupTemplates?: Array<{ schedulingConstraints?: unknown }>;
    }>;
    assert.equal(workloadTemplates[0]?.schedulingConstraints, undefined);
    assert.equal(workloadTemplates[0]?.podGroupTemplates?.[0]?.schedulingConstraints, undefined);

    const previousPod: KubernetesObject = { ...structuredClone(pod),
      metadata: { ...pod.metadata, name: "stored-pod" },
      spec: { hostnameOverride: "stored-host", resources: { requests: { cpu: "1" } }, schedulingGroup: "stored-group",
        volumes: [
          { name: "config", configMap: { name: "config", defaultUser: 1000, items: [{ key: "app", path: "app", user: 1000 }] } },
          { name: "image", image: { reference: "example/image" } },
        ], containers: [{ name: "app", image: "example/app" }] },
    };
    const updatedPod = structuredClone(previousPod);
    internal.dropDisabledWorkloadFields(updatedPod, previousPod);
    assert.equal(updatedPod.spec?.hostnameOverride, "stored-host");
    assert.ok(updatedPod.spec?.resources);
    assert.equal(updatedPod.spec?.schedulingGroup, "stored-group");
    assert.deepEqual((updatedPod.spec?.volumes as Array<{ image?: unknown }>)[1]?.image, { reference: "example/image" });

    const previousNode: KubernetesObject = { apiVersion: "v1", kind: "Node", metadata: { name: "stored-node" },
      spec: { podPreemptionPolicy: "Never" }, status: { declaredFeatures: { cpu: true } } };
    const updatedNode = structuredClone(previousNode);
    internal.dropDisabledWorkloadFields(updatedNode, previousNode);
    assert.equal(updatedNode.spec?.podPreemptionPolicy, "Never");
    assert.deepEqual(updatedNode.status?.declaredFeatures, { cpu: true });

    const previousGroup: KubernetesObject = { ...structuredClone(podGroup), spec: {
      preemptionPolicy: "Never", parentCompositePodGroupName: "parent", schedulingConstraints: { minCount: 2 },
    } };
    const updatedGroup = structuredClone(previousGroup);
    internal.dropDisabledWorkloadFields(updatedGroup, previousGroup);
    assert.equal(updatedGroup.spec?.parentCompositePodGroupName, "parent");
    assert.ok(updatedGroup.spec?.schedulingConstraints);

    const previousWorkload: KubernetesObject = { ...structuredClone(workload), spec: {
      podGroupTemplates: [{ schedulingConstraints: { minCount: 2 } }], compositePodGroupTemplates: [{ name: "child" }],
    } };
    const updatedWorkload = structuredClone(previousWorkload);
    internal.dropDisabledWorkloadFields(updatedWorkload, previousWorkload);
    assert.ok(updatedWorkload.spec?.compositePodGroupTemplates);
    assert.ok((updatedWorkload.spec?.podGroupTemplates as Array<Record<string, unknown>>)[0]?.schedulingConstraints);

    internal.dropDisabledWorkloadFields({ apiVersion: "v1", kind: "Pod", metadata: { name: "empty" } });
  } finally {
    await server.close();
  }
});
