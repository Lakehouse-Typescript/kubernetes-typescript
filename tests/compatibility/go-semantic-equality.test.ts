import assert from "node:assert/strict";
import test from "node:test";
import { sameBuiltinField, sameBuiltinValue } from "../../src/api/go-semantic-equality.js";
import { normalizeObject, ResourceRegistry } from "../../src/api/resources.js";
import { updateResourceGeneration } from "../../src/api/resource-generation.js";
import type { KubernetesObject } from "../../src/api/types.js";
import { validateImmutableResourceFields } from "../../src/server/immutable-resource-fields.js";
import { validatePodResourcesImmutable, validatePodSpecUpdate } from "../../src/server/pod-update-validation.js";

const registry = new ResourceRegistry();
const podSpec = "io.k8s.api.core.v1.PodSpec";

test("fields that Go holds by value match their zero values", () => {
  const container = { name: "app", image: "example/app" };
  assert.ok(sameBuiltinValue(podSpec, { containers: [container] },
    { containers: [{ ...container, resources: {}, tty: false, command: [], workingDir: "" }], hostNetwork: false, nodeName: "" }));
  assert.ok(sameBuiltinValue(podSpec, { containers: [container], nodeSelector: {} }, { containers: [container], nodeSelector: null }));
  // Pointers distinguish a missing value from a zero one.
  assert.equal(sameBuiltinValue(podSpec, {}, { securityContext: {} }), false);
  assert.equal(sameBuiltinValue(podSpec, {}, { activeDeadlineSeconds: 0 }), false);
  assert.equal(sameBuiltinValue(podSpec, {}, { hostNetwork: true }), false);
  assert.equal(sameBuiltinValue(podSpec, { nodeSelector: { zone: "" } }, { nodeSelector: {} }), false);
});

test("quantities compare by amount and times by instant", () => {
  const resources = (cpu: unknown) => ({ containers: [{ name: "app", resources: { limits: { cpu } } }] });
  assert.ok(sameBuiltinValue(podSpec, resources("1000m"), resources("1")));
  assert.ok(sameBuiltinValue(podSpec, resources("-1000m"), resources(-1)));
  assert.equal(sameBuiltinValue(podSpec, resources("1"), resources("-1")), false);
  assert.equal(sameBuiltinValue(podSpec, resources("1"), resources("bad")), false);
  const template = "io.k8s.api.core.v1.PodTemplateSpec";
  assert.ok(sameBuiltinValue(template, { metadata: { creationTimestamp: "2026-01-01T00:00:00Z" } },
    { metadata: { creationTimestamp: "2026-01-01T01:00:00+01:00" } }));
  assert.ok(sameBuiltinField("io.k8s.api.apps.v1.StatefulSetSpec", "serviceName", undefined, ""));
  assert.equal(sameBuiltinField("io.k8s.api.apps.v1.StatefulSetSpec", "replicas", undefined, 0), false);
});

const template = {
  metadata: { labels: { app: "web" } },
  spec: { containers: [{ name: "app", image: "example/app", resources: { limits: { cpu: "1000m" }, requests: { cpu: "1000m" } } },
    { name: "helper", image: "example/helper" }] },
};

// What a Go client sends back after decoding the object and encoding it again.
function typed(object: KubernetesObject): KubernetesObject {
  const copy = structuredClone(object) as KubernetesObject & { spec: Record<string, unknown> };
  const pods = (copy.kind === "Pod" ? copy : copy.spec.template) as { metadata: Record<string, unknown>; spec: { containers: Array<Record<string, unknown>> } };
  if (copy.kind !== "Pod") pods.metadata.creationTimestamp = null;
  for (const container of pods.spec.containers) {
    container.resources ??= {};
    if (container.name === "app") container.resources = { limits: { cpu: "1" }, requests: { cpu: "1" } };
  }
  if (Array.isArray(copy.spec.volumeClaimTemplates)) {
    for (const claim of copy.spec.volumeClaimTemplates as Array<Record<string, Record<string, unknown>>>) {
      claim.metadata!.creationTimestamp = null;
      claim.status ??= {};
    }
  }
  if (copy.kind === "StatefulSet") copy.spec.serviceName ??= "";
  copy.status ??= {};
  return copy;
}

test("a typed client can write back every workload without changing it", () => {
  const selector = { matchLabels: { app: "web" } };
  const claims = [{ metadata: { name: "data" }, spec: { accessModes: ["ReadWriteOnce"], resources: { requests: { storage: "1Gi" } } } }];
  for (const [plural, group, spec] of [
    ["deployments", "apps", { selector, template }], ["daemonsets", "apps", { selector, template }],
    ["replicasets", "apps", { selector, template }], ["statefulsets", "apps", { selector, template, volumeClaimTemplates: claims }],
    ["jobs", "batch", { template: { ...template, spec: { ...template.spec, restartPolicy: "Never" } } }],
    ["pods", "", template.spec],
  ] as const) {
    const resource = registry.getByPlural(plural, group, "v1")!;
    const stored = normalizeObject({ metadata: { name: "web" }, spec }, resource, "default");
    // Stored before quantities were canonical.
    const podTemplate = (stored.kind === "Pod" ? stored : stored.spec!.template) as { spec: { containers: Array<Record<string, unknown>> } };
    podTemplate.spec.containers[0]!.resources = { limits: { cpu: "1000m" }, requests: { cpu: "1000m" } };
    stored.metadata.generation = 1;
    const updated = normalizeObject(typed(stored), resource, "default", { previous: stored });
    updateResourceGeneration(resource, updated, stored);
    assert.equal(updated.metadata.generation, 1, stored.kind);
    assert.doesNotThrow(() => validateImmutableResourceFields(resource, updated, stored, stored, "web"), stored.kind);
    if (stored.kind === "Pod") {
      assert.doesNotThrow(() => validatePodResourcesImmutable(updated, stored));
      assert.doesNotThrow(() => validatePodSpecUpdate(updated, stored));
    }
  }
});

test("empty expression lists do not change a pod's affinity", () => {
  const pod = (term: Record<string, unknown>): KubernetesObject => ({ apiVersion: "v1", kind: "Pod", metadata: { name: "web" }, spec: {
    containers: [{ name: "app", image: "example/app" }],
    affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [term] } } },
  } });
  const matchFields = [{ key: "metadata.name", operator: "In", values: ["node"] }];
  assert.doesNotThrow(() => validatePodSpecUpdate(pod({ matchFields, matchExpressions: [] }), pod({ matchFields })));
});
