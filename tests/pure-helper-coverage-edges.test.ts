import assert from "node:assert/strict";
import test from "node:test";
import { builtinDeprecation, introducedAfter } from "../src/api/api-deprecation.js";
import { builtinApiLifecycle } from "../src/api/builtin-api-lifecycle.js";
import { builtinStorageVersion, convertBuiltinToStorage, convertBuiltinVersion } from "../src/api/builtin-version-conversion.js";
import { applyHpaToleranceGate } from "../src/api/hpa-tolerance.js";
import { initializePersistentVolumeStatus, preparePersistentVolumeStatus } from "../src/api/persistent-volume-status.js";
import { computePodQosClass, getPodQosClass } from "../src/api/pod-qos.js";
import { dropDisabledGroupPreemptionPolicy } from "../src/api/workload-preemption-policy.js";
import type { ResourceDefinition } from "../src/api/resources.js";
import type { KubernetesObject } from "../src/api/types.js";
import { requiredNodeFeatures, nodeDeclaresFeatures } from "../src/scheduler/node-declared-features.js";
import { SysctlAllowlist } from "../src/node/sysctl-allowlist.js";
import { openStoreListSnapshot } from "../src/storage/list-snapshot.js";
import { storedObjectByteSize } from "../src/storage/object-size.js";
import type { ObjectStore } from "../src/storage/object-store.js";

const eventResource: ResourceDefinition = {
  apiVersion: "events.k8s.io/v1", group: "events.k8s.io", version: "v1", plural: "events", singularName: "event",
  kind: "Event", namespaced: true, verbs: ["get", "list"],
};

test("event version conversion preserves shared fields and supplies missing legacy fields", () => {
  const stored: KubernetesObject = {
    apiVersion: "v1", kind: "Event", metadata: { name: "warning" },
    involvedObject: { kind: "Pod", name: "worker" }, source: { component: "scheduler" }, message: "unschedulable", count: 2,
  };
  const served = convertBuiltinVersion(stored, eventResource, "v1");
  assert.equal(served.apiVersion, "events.k8s.io/v1");
  assert.equal(served.note, "unschedulable");
  assert.deepEqual(served.regarding, { kind: "Pod", name: "worker" });
  assert.equal(served.eventTime, null);
  const convertedBack = convertBuiltinToStorage(served, eventResource, "v1");
  assert.equal(convertedBack.apiVersion, "v1");
  assert.equal(convertedBack.message, "unschedulable");
  assert.deepEqual(convertBuiltinVersion(stored, { ...eventResource, customResourceDefinition: "events.example.test" }, "v2").metadata, stored.metadata);
  assert.equal(builtinStorageVersion(eventResource), "v1");
  assert.equal(builtinStorageVersion({ ...eventResource, customResourceDefinition: "events.example.test" }), undefined);
  const coreResource = { ...eventResource, apiVersion: "v1", group: "", version: "v1", plural: "configmaps", kind: "ConfigMap" };
  assert.equal(convertBuiltinToStorage({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings" } }, coreResource, "v1").apiVersion, "v1");

  const dra: ResourceDefinition = { ...eventResource, apiVersion: "resource.k8s.io/v1beta1", group: "resource.k8s.io",
    version: "v1beta1", plural: "resourceclaims", kind: "ResourceClaim" };
  const oldClaim: KubernetesObject = { apiVersion: "resource.k8s.io/v1beta1", kind: "ResourceClaim", metadata: { name: "claim" },
    spec: { devices: { requests: [{ deviceClassName: "gpu", allocationMode: "ExactCount", count: 1 }] } } };
  const claim = convertBuiltinVersion(oldClaim, dra, "v1");
  assert.deepEqual((claim.spec?.devices as { requests: Array<{ exactly: unknown }> }).requests[0]?.exactly,
    { deviceClassName: "gpu", allocationMode: "ExactCount", count: 1 });
  assert.equal(builtinStorageVersion(dra), "v1");

  const hpa: ResourceDefinition = { ...eventResource, apiVersion: "autoscaling/v1", group: "autoscaling", version: "v1",
    plural: "horizontalpodautoscalers", kind: "HorizontalPodAutoscaler" };
  const hpaV2 = convertBuiltinVersion({ apiVersion: "autoscaling/v1", kind: "HorizontalPodAutoscaler", metadata: { name: "scale" },
    spec: { targetCPUUtilizationPercentage: 60, maxReplicas: 4 } }, hpa, "v2");
  assert.equal(hpaV2.apiVersion, "autoscaling/v2");
  assert.equal(builtinStorageVersion(hpa), "v2");
  assert.equal(convertBuiltinVersion(hpaV2, hpa, "v1").apiVersion, "autoscaling/v1");
});

test("built-in API deprecation follows the selected emulation release", () => {
  const resource: ResourceDefinition = {
    apiVersion: "resource.k8s.io/v1beta2", group: "resource.k8s.io", version: "v1beta2", plural: "resourceslices",
    singularName: "resourceslice", kind: "ResourceSlice", namespaced: false, verbs: ["get"],
  };
  assert.equal(builtinDeprecation(resource, "1.35"), undefined);
  assert.deepEqual(builtinDeprecation(resource, "1.37"), {
    warning: "resource.k8s.io/v1beta2 ResourceSlice is deprecated in v1.36+, unavailable in v1.39+",
    removedRelease: "1.39",
  });
  assert.equal(builtinDeprecation({ ...resource, customResourceDefinition: "resourceslices.example.test" }), undefined);
  const introduced: ResourceDefinition = { ...resource, apiVersion: "scheduling.k8s.io/v1beta1", group: "scheduling.k8s.io",
    version: "v1beta1", plural: "workloads", kind: "Workload" };
  assert.equal(introducedAfter(introduced, "1.36"), true);
  assert.equal(introducedAfter(introduced, "1.37"), false);
  assert.equal(introducedAfter({ ...introduced, customResourceDefinition: "workloads.example.test" }, "1.36"), false);
});

test("core API deprecations without a removal release keep their warning shape", () => {
  const lifecycle = builtinApiLifecycle as Record<string, readonly [string, string | null]>;
  const key = "/v1/CoverageCoreResource";
  const previous = lifecycle[key];
  lifecycle[key] = ["1.36", null];
  try {
    const resource: ResourceDefinition = { ...eventResource, group: "", version: "v1", kind: "CoverageCoreResource" };
    assert.deepEqual(builtinDeprecation(resource), {
      warning: "v1 CoverageCoreResource is deprecated in v1.36+",
    });
  } finally {
    if (previous === undefined) delete lifecycle[key];
    else lifecycle[key] = previous;
  }
});

test("legacy HPA tolerance annotations handle missing, malformed, and non-object data", () => {
  const make = (raw?: string): KubernetesObject => ({
    apiVersion: "autoscaling/v1", kind: "HorizontalPodAutoscaler", metadata: {
      ...(raw === undefined ? {} : { annotations: { "autoscaling.alpha.kubernetes.io/behavior": raw } }),
    }, spec: { scaleTargetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "worker" }, maxReplicas: 5 },
  });
  assert.deepEqual(applyHpaToleranceGate(make(), undefined, false), []);
  assert.deepEqual(applyHpaToleranceGate(make("{"), undefined, false), []);
  assert.deepEqual(applyHpaToleranceGate(make("[]"), undefined, false), []);
  const tolerance = make(JSON.stringify({ ScaleUp: { Tolerance: "0.2" } }));
  assert.deepEqual(applyHpaToleranceGate(tolerance, undefined, false), []);
  assert.deepEqual(JSON.parse(tolerance.metadata.annotations!["autoscaling.alpha.kubernetes.io/behavior"]!), { ScaleUp: {} });
  const v2: KubernetesObject = { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata: { name: "scale" },
    spec: { behavior: { scaleUp: { tolerance: "invalid" } } } };
  assert.deepEqual(applyHpaToleranceGate(v2, undefined, true).map((cause) => cause.field), ["spec.behavior.scaleUp.tolerance"]);
  assert.deepEqual(applyHpaToleranceGate({ ...v2, spec: { behavior: { scaleUp: { tolerance: "0.1" } } } }, undefined, true), []);
  assert.deepEqual(applyHpaToleranceGate({ ...v2, spec: { behavior: "invalid" } }, undefined, true), []);
  const previous: KubernetesObject = { apiVersion: "autoscaling/v2", kind: "HorizontalPodAutoscaler", metadata: { name: "scale" },
    spec: { behavior: { scaleDown: { tolerance: "0.1" } } } };
  const retained = make(JSON.stringify({ ScaleDown: { Tolerance: "0.2" } }));
  assert.deepEqual(applyHpaToleranceGate(retained, previous, false), []);
  assert.match(retained.metadata.annotations!["autoscaling.alpha.kubernetes.io/behavior"]!, /Tolerance/);
});

test("PersistentVolume status preserves unchanged transition times and initializes missing status", () => {
  const volume: KubernetesObject = { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: "disk" } };
  initializePersistentVolumeStatus(volume);
  assert.equal((volume.status as { phase: string }).phase, "Pending");
  const previous = { ...volume, status: { phase: "Bound", lastPhaseTransitionTime: "2026-01-01T00:00:00Z" } };
  const next = { ...volume, status: { phase: "Bound" } };
  preparePersistentVolumeStatus(next, previous);
  assert.equal((next.status as { lastPhaseTransitionTime: string }).lastPhaseTransitionTime, "2026-01-01T00:00:00Z");
  const changed = { ...previous, status: { phase: "Released" } };
  preparePersistentVolumeStatus(changed, previous);
  assert.equal((changed.status as { phase: string; lastPhaseTransitionTime: string }).phase, "Released");
  assert.equal(typeof (changed.status as { lastPhaseTransitionTime: string }).lastPhaseTransitionTime, "string");
  const repeatedTime = { ...previous, status: { phase: "Released", lastPhaseTransitionTime: previous.status.lastPhaseTransitionTime } };
  preparePersistentVolumeStatus(repeatedTime, previous);
  assert.notEqual((repeatedTime.status as { lastPhaseTransitionTime: string }).lastPhaseTransitionTime, previous.status.lastPhaseTransitionTime);
  const malformed = { ...volume, status: "invalid" } as unknown as KubernetesObject;
  preparePersistentVolumeStatus(malformed, { ...volume, status: null } as unknown as KubernetesObject);
  assert.deepEqual(malformed.status, {});
});

test("Pod QoS combines container resources and honors reported classes", () => {
  assert.equal(computePodQosClass({ spec: { containers: [null, { resources: { requests: { cpu: "1" }, limits: { cpu: "2" } } }] } }), "Burstable");
  assert.equal(computePodQosClass({ spec: { resources: { requests: { cpu: "1", memory: "1Gi" }, limits: { cpu: "1", memory: "1Gi" } } } }), "Guaranteed");
  assert.equal(getPodQosClass({ spec: {}, status: { qosClass: "Burstable" } }), "Burstable");
  assert.equal(computePodQosClass({ spec: { containers: [] } }), "BestEffort");
  assert.equal(computePodQosClass({ spec: null }), "BestEffort");
  assert.equal(computePodQosClass({ spec: { containers: "invalid", initContainers: "invalid" } }), "BestEffort");
  assert.equal(computePodQosClass({ spec: { resources: { requests: { "hugepages-2Mi": "1Mi" } } } }), "BestEffort");
  assert.equal(computePodQosClass({ spec: { containers: [
    { resources: {} }, { resources: { requests: { cpu: "1", memory: "1Gi" }, limits: { cpu: "1", memory: "1Gi" } } },
  ] } }), "Burstable");
  assert.equal(computePodQosClass({ spec: { initContainers: [{ resources: {} }] } }), "BestEffort");
  assert.equal(getPodQosClass({ spec: { containers: [] } }), "BestEffort");
});

test("disabled workload preemption policy is dropped only when not retained", () => {
  const group: KubernetesObject = { kind: "PodGroup", spec: { preemptionPolicy: "Never" } };
  dropDisabledGroupPreemptionPolicy(group);
  assert.equal((group.spec as Record<string, unknown>).preemptionPolicy, undefined);
  const unchanged: KubernetesObject = { kind: "PodGroup", spec: { preemptionPolicy: "Never" } };
  dropDisabledGroupPreemptionPolicy(unchanged, { spec: { preemptionPolicy: "Never" } });
  assert.equal((unchanged.spec as Record<string, unknown>).preemptionPolicy, "Never");
  const workload: KubernetesObject = { kind: "Workload", spec: { podGroupTemplates: [null, { name: "group", preemptionPolicy: "Never" }] } };
  dropDisabledGroupPreemptionPolicy(workload);
  assert.equal(((workload.spec as { podGroupTemplates: Array<Record<string, unknown>> }).podGroupTemplates[1])?.preemptionPolicy, undefined);
  dropDisabledGroupPreemptionPolicy({ kind: "Other", spec: { preemptionPolicy: "Never" } });
  dropDisabledGroupPreemptionPolicy({ kind: "Workload", spec: "invalid" });
  const nested: KubernetesObject = { kind: "Workload", spec: { compositePodGroupTemplates: [
    { name: "keep", preemptionPolicy: "Never", podGroupTemplates: [{ name: "nested", preemptionPolicy: "Never" }] },
  ] } };
  const previous: KubernetesObject = { kind: "Workload", spec: { compositePodGroupTemplates: [
    { name: "keep", preemptionPolicy: "Never", podGroupTemplates: [{ name: "nested", preemptionPolicy: "Never" }] },
  ] } };
  dropDisabledGroupPreemptionPolicy(nested, previous);
  const composite = (nested.spec as { compositePodGroupTemplates: Array<{ podGroupTemplates: Array<Record<string, unknown>>; preemptionPolicy?: string }> })
    .compositePodGroupTemplates[0];
  assert.equal(composite?.preemptionPolicy, "Never");
  assert.equal(composite?.podGroupTemplates[0]?.preemptionPolicy, "Never");
});

test("sysctl allowlists tolerate unrecognized kernel versions and malformed entries", () => {
  const allowlist = new SysctlAllowlist(["net.ipv4.conf.*"], "unknown", "linux");
  assert.equal(allowlist.forbidden({ securityContext: { sysctls: [null, { name: 1 }, { name: "net.ipv4.conf.eth0.rp_filter" }] } }), undefined);
  assert.match(allowlist.forbidden({ securityContext: { sysctls: [{ name: "kernel.unknown" }] } }) ?? "", /not allowlisted/);
  assert.equal(allowlist.forbidden({ securityContext: "invalid" }), undefined);
  assert.equal(allowlist.forbidden({ securityContext: { sysctls: "invalid" } }), undefined);
});

test("required node features include bind mounts and host-network user namespaces", () => {
  assert.deepEqual(requiredNodeFeatures({}), []);
  assert.deepEqual(requiredNodeFeatures({ spec: { hostNetwork: true, hostUsers: false,
    containers: [{ volumeMounts: [{ bindMountOptions: ["ro"] }] }],
    initContainers: [{ restartPolicyRules: [{ action: "RestartAllContainers" }] }] } }),
  ["VolumeBindMountOptions", "RestartAllContainersOnContainerExits", "UserNamespacesHostNetworkSupport"]);
  assert.equal(nodeDeclaresFeatures({ status: { declaredFeatures: ["VolumeBindMountOptions"] } }, ["VolumeBindMountOptions"]), true);
  assert.equal(nodeDeclaresFeatures({ status: {} }, ["RestartAllContainersOnContainerExits"]), false);
});

test("paged snapshot fallback rejects empty pages that claim more results", async () => {
  const resource: ResourceDefinition = { apiVersion: "v1", group: "", version: "v1", plural: "configmaps", singularName: "configmap",
    kind: "ConfigMap", namespaced: true, verbs: ["list"] };
  const store = { listPage: async () => ({ revision: "1", items: [], more: true }) } as unknown as ObjectStore;
  const stopped = new AbortController();
  stopped.abort();
  const untouched = { listPage: async () => assert.fail("aborted snapshots should not start a storage read") } as unknown as ObjectStore;
  await assert.rejects(
    openStoreListSnapshot(untouched, resource, "default", { limit: 1, signal: stopped.signal }),
    { name: "AbortError" },
  );
  const active = new AbortController();
  const activeStore = { listPage: async () => ({ revision: "1", items: [], more: false }) } as unknown as ObjectStore;
  const activeSnapshot = await openStoreListSnapshot(activeStore, resource, "default", { limit: 1, signal: active.signal });
  await activeSnapshot.pages.next();
  assert.equal((await activeSnapshot.pages.next()).done, true);
  const snapshot = await openStoreListSnapshot(store, resource, "default", { limit: 1 });
  await assert.rejects(async () => {
    for await (const _page of snapshot.pages) { /* consume the first page */ }
  }, /empty list page with more results/);
  const calls: Array<{ after?: { namespace: string; name: string } }> = [];
  const paged = { listPage: async (_resource: ResourceDefinition, _namespace: string | undefined, options: { after?: { namespace: string; name: string } }) => {
    calls.push({ after: options.after });
    return calls.length === 1
      ? { revision: "2", items: [{ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "first" } }], more: true }
      : { revision: "2", items: [], more: false };
  } } as unknown as ObjectStore;
  const pagedSnapshot = await openStoreListSnapshot(paged, resource, undefined, { limit: 1 });
  for await (const _page of pagedSnapshot.pages) { /* exhaust the second page */ }
  assert.deepEqual(calls[1]?.after, { namespace: "", name: "first" });
});

test("stored object sizing safely reports unserializable values", () => {
  const object: KubernetesObject = {
    apiVersion: "v1", kind: "ConfigMap", metadata: { name: "large" }, spec: { value: 1n },
  };
  assert.equal(storedObjectByteSize(object), Number.POSITIVE_INFINITY);
  assert.equal(storedObjectByteSize(object), Number.POSITIVE_INFINITY);
});
