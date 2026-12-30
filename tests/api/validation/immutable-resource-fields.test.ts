import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { ResourceRegistry } from "../../../src/api/resources.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { validateImmutableResourceFields } from "../../../src/server/immutable-resource-fields.js";

const registry = new ResourceRegistry();

function check(group: string, kind: string, previous: Record<string, unknown>, next: Record<string, unknown>, field?: string, version = "v1") {
  const resource = registry.getByKind(kind, group, version);
  assert.ok(resource, group + "/" + version + " " + kind);
  const before: KubernetesObject = { apiVersion: resource.apiVersion, kind, metadata: { name: "example" }, ...previous };
  const after: KubernetesObject = { ...before, ...next };
  const validate = () => validateImmutableResourceFields(resource, after, before, before, "example");
  if (field === undefined) assert.doesNotThrow(validate);
  else assert.throws(validate, (error: unknown) => error instanceof ApiError && error.reason === "Invalid" &&
    (error.details.causes?.some((cause) => cause.field === field) === true || field === "roleRef" && /roleRef/.test(error.message)));
}

test("network and quota updates preserve allocated fields", () => {
  check("networking.k8s.io", "IPAddress", { spec: { parentRef: { resource: "services", name: "web" } } },
    { spec: { parentRef: { group: "", resource: "services", namespace: "", name: "web" } } });
  check("networking.k8s.io", "IPAddress", { spec: { parentRef: { resource: "services", name: "web" } } },
    { spec: { parentRef: { resource: "services", name: "other" } } }, "spec.parentRef");
  check("networking.k8s.io", "ServiceCIDR", { spec: { cidrs: ["10.96.0.0/16"] } },
    { spec: { cidrs: ["10.96.0.0/16", "fd00::/112"] } });
  check("networking.k8s.io", "ServiceCIDR", { spec: { cidrs: ["10.96.0.0/16"] } },
    { spec: { cidrs: ["10.97.0.0/16"] } }, "spec.cidrs[0]");
  check("", "ResourceQuota", { spec: { scopes: ["BestEffort", "NotTerminating"] } },
    { spec: { scopes: ["NotTerminating", "BestEffort"] } });
  check("", "ResourceQuota", { spec: { scopes: ["BestEffort"] } }, { spec: { scopes: [] } }, "spec.scopes");
});

test("immutable configuration and node fields retain their original values", () => {
  check("", "ConfigMap", { immutable: true, data: null, binaryData: null }, { data: {}, binaryData: {} });
  check("", "ConfigMap", { immutable: true, data: { key: "one" } }, { data: { key: "two" } }, "data");
  check("", "ConfigMap", { immutable: true }, { immutable: false }, "immutable");
  check("", "Secret", { type: "Opaque", data: { key: "b25l" } }, { type: "other" }, "type");
  check("", "Secret", { type: "Opaque", immutable: true, data: { key: "b25l" } }, { data: {} }, "data");
  check("", "Node", { spec: {} }, { spec: { podCIDRs: ["10.1.0.0/24"], providerID: "example://one" } });
  check("", "Node", { spec: { podCIDRs: ["10.1.0.0/24"] } }, { spec: { podCIDRs: ["10.2.0.0/24"] } }, "spec.podCIDRs");
  check("", "Node", { spec: { providerID: "example://one" } }, { spec: { providerID: "example://two" } }, "spec.providerID");
});

test("Pod scheduling groups and existing toleration identities are immutable", () => {
  const spec = { schedulingGroup: { podGroupName: "group" }, tolerations: [{ key: "dedicated", value: "app", tolerationSeconds: 10 }] };
  check("", "Pod", { spec }, { spec: { ...spec, tolerations: [{ key: "dedicated", operator: "Equal", value: "app", tolerationSeconds: 20 },
    { key: "extra", operator: "Exists" }] } });
  check("", "Pod", { spec }, { spec: { ...spec, schedulingGroup: { podGroupName: "other" } } }, "spec.schedulingGroup");
  check("", "Pod", { spec }, { spec: { ...spec, tolerations: [] } }, "spec.tolerations");
});

test("workload and group updates allow gang minimum changes", () => {
  for (const [kind, field, version] of [["PodGroup", "minCount", "v1beta1"], ["CompositePodGroup", "minGroupCount", "v1alpha3"]]) {
    const spec = { schedulingPolicy: { gang: { [field!]: 2 } }, description: "original" };
    check("scheduling.k8s.io", kind!, { spec }, { spec: { ...spec, schedulingPolicy: { gang: { [field!]: 3 } } } }, undefined, version);
    check("scheduling.k8s.io", kind!, { spec }, { spec: { ...spec, description: "changed" } }, "spec", version);
  }
  const spec = { podGroupTemplates: [{ name: "b", schedulingPolicy: { gang: { minCount: 2 } } },
    { name: "a", schedulingPolicy: { gang: { minCount: 1 } } }], compositePodGroupTemplates: [{ name: "root", schedulingPolicy: { gang: { minGroupCount: 1 } } }] };
  const changed = structuredClone(spec);
  changed.podGroupTemplates.reverse();
  changed.podGroupTemplates[0]!.schedulingPolicy.gang.minCount = 4;
  changed.compositePodGroupTemplates[0]!.schedulingPolicy.gang.minGroupCount = 2;
  check("scheduling.k8s.io", "Workload", { spec }, { spec: changed }, undefined, "v1beta1");
  changed.podGroupTemplates[0]!.name = "other";
  check("scheduling.k8s.io", "Workload", { spec }, { spec: changed }, "spec", "v1beta1");
});

test("workload and batch controllers preserve immutable selectors and templates", () => {
  for (const kind of ["Deployment", "DaemonSet", "StatefulSet"]) {
    check("apps", kind, { spec: { selector: { matchLabels: { app: "one" } } } },
      { spec: { selector: { matchLabels: { app: "two" } } } }, "spec.selector");
  }
  for (const field of ["serviceName", "podManagementPolicy", "volumeClaimTemplates"]) {
    check("apps", "StatefulSet", { spec: { [field]: "one" } }, { spec: { [field]: "two" } }, "spec." + field);
  }
  for (const field of ["completionMode", "podFailurePolicy", "backoffLimitPerIndex", "managedBy", "successPolicy", "selector", "template"]) {
    check("batch", "Job", { spec: { [field]: "one" } }, { spec: { [field]: "two" } }, "spec." + field);
  }
  check("apps", "ControllerRevision", { data: { value: 1 } }, { data: { value: 2 } }, "data");
  check("rbac.authorization.k8s.io", "RoleBinding", { roleRef: { name: "one" } }, { roleRef: { name: "two" } }, "roleRef");
});

test("certificate request and trust bundle identities stay fixed", () => {
  check("certificates.k8s.io", "PodCertificateRequest", { spec: { podName: "one" } }, { spec: { podName: "two" } }, "spec", "v1");
  check("certificates.k8s.io", "ClusterTrustBundle", { spec: { signerName: "example.com/signer" } },
    { spec: { signerName: "example.com/other" } }, "spec.signerName", "v1");
});
