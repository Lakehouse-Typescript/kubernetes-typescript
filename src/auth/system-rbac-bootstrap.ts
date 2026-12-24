import { parallelBatch } from "../cluster/slow-start-batch.js";
import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { EmulationVersion } from "../config/effective-version.js";
import type { ObjectStore } from "../storage/object-store.js";
import { uncoveredPolicyRules } from "./rbac-policy-coverage.js";
import { systemRbacEntries, type BootstrapEntry, type BootstrapKind } from "./system-rbac-catalog.js";

const rbacGroup = "rbac.authorization.k8s.io";
const autoUpdate = "rbac.authorization.kubernetes.io/autoupdate";
const labels = { "kubernetes.io/bootstrapping": "rbac-defaults" };
const annotations = { [autoUpdate]: "true" };
const readVerbs = ["get", "list", "watch"];

const resources: Record<BootstrapKind, { plural: string; kind: string }> = {
  clusterRoles: { plural: "clusterroles", kind: "ClusterRole" },
  clusterRoleBindings: { plural: "clusterrolebindings", kind: "ClusterRoleBinding" },
  roles: { plural: "roles", kind: "Role" },
  roleBindings: { plural: "rolebindings", kind: "RoleBinding" },
};

// These roles support the bundled node services and can be bound to a dedicated identity.
const additionalRoles: BootstrapEntry[] = [
  {
    metadata: { name: "system:node-network-policy" },
    rules: [
      { apiGroups: [""], resources: ["pods", "namespaces"], verbs: readVerbs },
      { apiGroups: ["networking.k8s.io"], resources: ["networkpolicies"], verbs: readVerbs },
    ],
  },
  {
    metadata: { name: "system:dns" },
    rules: [
      { apiGroups: [""], resources: ["services", "pods", "namespaces"], verbs: readVerbs },
      { apiGroups: ["discovery.k8s.io"], resources: ["endpointslices"], verbs: readVerbs },
    ],
  },
  {
    metadata: { name: "system:node-runtimeclass" },
    rules: [{ apiGroups: ["node.k8s.io"], resources: ["runtimeclasses"], verbs: readVerbs }],
  },
  {
    metadata: { name: "system:node-cluster-trust-bundle" },
    rules: [{ apiGroups: ["certificates.k8s.io"], resources: ["clustertrustbundles"], verbs: readVerbs }],
  },
  {
    metadata: { name: "system:aggregated-metrics-reader", labels: { "rbac.authorization.k8s.io/aggregate-to-view": "true" } },
    rules: [{ apiGroups: ["metrics.k8s.io"], resources: ["pods", "nodes"], verbs: readVerbs }],
  },
];

function nodeServiceBinding(name: string): BootstrapEntry {
  return {
    metadata: { name },
    roleRef: { apiGroup: rbacGroup, kind: "ClusterRole", name },
    subjects: [{ apiGroup: rbacGroup, kind: "Group", name: "system:nodes" }],
  };
}

function sameSubject(left: unknown, right: unknown): boolean {
  if (!isRecord(left) || !isRecord(right)) return false;
  return ["kind", "apiGroup", "name", "namespace"].every((field) => (left[field] ?? "") === (right[field] ?? ""));
}

function sameRoleRef(left: unknown, right: unknown): boolean {
  if (!isRecord(left) || !isRecord(right)) return false;
  return ["apiGroup", "kind", "name"].every((field) => left[field] === right[field]);
}

function newObject(kind: string, entry: BootstrapEntry): KubernetesObject {
  const { metadata, ...fields } = structuredClone(entry);
  return {
    apiVersion: rbacGroup + "/v1",
    kind,
    metadata: {
      ...metadata, uid: randomUUID(), creationTimestamp: new Date().toISOString(),
      labels: { ...labels, ...metadata.labels }, annotations: { ...annotations, ...metadata.annotations },
    },
    ...fields,
  };
}

function reconcileRole(existing: KubernetesObject, entry: BootstrapEntry): void {
  const currentRules = Array.isArray(existing.rules) ? existing.rules : [];
  const missing = uncoveredPolicyRules(entry.rules ?? [], currentRules);
  if (missing.length > 0) existing.rules = [...currentRules, ...missing];

  if (entry.aggregationRule === undefined) {
    delete existing.aggregationRule;
  } else {
    const current = isRecord(existing.aggregationRule) ? existing.aggregationRule : {};
    const selectors = Array.isArray(current.clusterRoleSelectors) ? current.clusterRoleSelectors : [];
    const missingSelectors = entry.aggregationRule.clusterRoleSelectors.filter((selector) =>
      !selectors.some((value) => isDeepStrictEqual(value, selector)),
    );
    if (!isRecord(existing.aggregationRule) || missingSelectors.length > 0) {
      existing.aggregationRule = { ...current, clusterRoleSelectors: [...selectors, ...structuredClone(missingSelectors)] };
    }
  }
}

async function reconcileEntry(
  store: ObjectStore,
  resource: ResourceDefinition,
  entry: BootstrapEntry,
  initial: { value: KubernetesObject | undefined },
): Promise<void> {
  const { name, namespace } = entry.metadata;
  const binding = resource.kind === "ClusterRoleBinding" || resource.kind === "RoleBinding";
  for (let attempt = 0; attempt < 5; attempt++) {
    try {
      const existing = attempt === 0 ? initial.value : await store.get(resource, namespace, name);
      if (existing === undefined) {
        await store.create(resource, newObject(resource.kind, entry));
        return;
      }
      if (existing.metadata.annotations?.[autoUpdate] === "false") return;
      if (binding && !sameRoleRef(existing.roleRef, entry.roleRef)) {
        // A binding's role reference is immutable. Recreate it with the expected subjects.
        if (existing.metadata.finalizers?.length) throw new Error("Cannot recreate RBAC binding with finalizers: " + name);
        await store.delete(resource, namespace, name, existing.metadata.resourceVersion);
        continue;
      }
      const updated = structuredClone(existing);
      updated.metadata.labels = { ...labels, ...entry.metadata.labels, ...updated.metadata.labels };
      updated.metadata.annotations = { ...annotations, ...entry.metadata.annotations, ...updated.metadata.annotations };
      if (binding) {
        const subjects = Array.isArray(updated.subjects) ? updated.subjects : [];
        const missing = (entry.subjects ?? []).filter((subject) => !subjects.some((current) => sameSubject(current, subject)));
        if (missing.length > 0) updated.subjects = [...subjects, ...structuredClone(missing)];
      } else {
        reconcileRole(updated, entry);
      }
      if (!isDeepStrictEqual(existing, updated)) await store.update(resource, updated, existing.metadata.resourceVersion);
      return;
    } catch (error) {
      if (!(error instanceof ApiError) || !["AlreadyExists", "Conflict", "NotFound"].includes(error.reason)) throw error;
    }
  }
  throw new Error("Unable to reconcile " + resource.kind + " " + (namespace === undefined ? "" : namespace + "/") + name);
}

async function removeLegacyNetworkBindings(store: ObjectStore, resource: ResourceDefinition): Promise<void> {
  for (const name of ["system:node-network-policy", "system:dns"]) {
    const binding = await store.get(resource, undefined, name);
    const subjects = Array.isArray(binding?.subjects) ? binding.subjects : [];
    const subject = subjects.length === 1 && isRecord(subjects[0]) ? subjects[0] : {};
    if (binding?.metadata.labels?.["kubernetes.io/bootstrapping"] !== "rbac-defaults" ||
        binding.metadata.annotations?.[autoUpdate] !== "true" || binding.metadata.finalizers?.length ||
        !sameRoleRef(binding.roleRef, { apiGroup: rbacGroup, kind: "ClusterRole", name }) ||
        subject.kind !== "Group" || subject.name !== "system:nodes") continue;
    try {
      await store.delete(resource, undefined, name, binding.metadata.resourceVersion);
    } catch (error) {
      if (!(error instanceof ApiError) || !["Conflict", "NotFound"].includes(error.reason)) throw error;
    }
  }
}

async function primeLegacyDefaults(store: ObjectStore, registry: ResourceRegistry, publicInfoBinding: BootstrapEntry | undefined): Promise<void> {
  const roles = registry.getByPlural("clusterroles", rbacGroup, "v1");
  if (roles !== undefined) {
    for (const name of ["admin", "edit", "view"]) {
      const target = "system:aggregate-to-" + name;
      if (await store.get(roles, undefined, target) !== undefined) continue;
      const source = await store.get(roles, undefined, name);
      if (source === undefined || source.aggregationRule !== undefined && source.aggregationRule !== null) continue;
      const entry: BootstrapEntry = {
        metadata: { name: target, labels: source.metadata.labels, annotations: source.metadata.annotations },
        ...(Array.isArray(source.rules) ? { rules: source.rules } : {}),
      };
      try {
        await store.create(roles, newObject(roles.kind, entry));
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
      }
    }
  }

  const bindings = registry.getByPlural("clusterrolebindings", rbacGroup, "v1");
  if (bindings === undefined || publicInfoBinding === undefined ||
      await store.get(bindings, undefined, publicInfoBinding.metadata.name) !== undefined) return;
  const discovery = await store.get(bindings, undefined, "system:discovery");
  if (discovery === undefined) return;
  const entry: BootstrapEntry = {
    ...publicInfoBinding,
    metadata: { ...publicInfoBinding.metadata, labels: discovery.metadata.labels, annotations: discovery.metadata.annotations },
    subjects: Array.isArray(discovery.subjects) ? discovery.subjects : [],
  };
  try {
    await store.create(bindings, newObject(bindings.kind, entry));
  } catch (error) {
    if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
  }
}

export interface SystemRbacOptions {
  emulationVersion: EmulationVersion;
  genericWorkload: boolean;
  compositePodGroup: boolean;
}

export async function bootstrapSystemRbac(store: ObjectStore, registry: ResourceRegistry, options: SystemRbacOptions = {
  emulationVersion: "1.37", genericWorkload: false, compositePodGroup: false,
}): Promise<void> {
  const entries = systemRbacEntries(options.emulationVersion, options.genericWorkload, options.compositePodGroup);
  const roleNames = new Set(entries.clusterRoles.map((entry) => entry.metadata.name));
  for (const role of additionalRoles) if (!roleNames.has(role.metadata.name)) entries.clusterRoles.push(structuredClone(role));
  for (const name of ["system:node-runtimeclass", "system:node-cluster-trust-bundle"]) {
    if (!entries.clusterRoleBindings.some((entry) => entry.metadata.name === name)) entries.clusterRoleBindings.push(nodeServiceBinding(name));
  }

  await primeLegacyDefaults(store, registry, entries.clusterRoleBindings.find((entry) => entry.metadata.name === "system:public-info-viewer"));
  const clusterBindings = registry.getByPlural("clusterrolebindings", rbacGroup, "v1");
  if (clusterBindings !== undefined) await removeLegacyNetworkBindings(store, clusterBindings);
  for (const kind of ["clusterRoles", "roles", "clusterRoleBindings", "roleBindings"] as const) {
    const resource = registry.getByPlural(resources[kind].plural, rbacGroup, "v1");
    if (resource === undefined) continue;
    const key = (namespace: string | undefined, name: string | undefined) => JSON.stringify([namespace ?? "", name]);
    // A single list supplies the initial versions. Conflicts still reload the individual object.
    const existing = new Map((await store.list(resource)).items.map((object) =>
      [key(object.metadata.namespace, object.metadata.name), object] as const));
    const pending = [...entries[kind]];
    const batchSize = store.preferredBootstrapBatchSize ?? 1;
    const created = new Set<BootstrapEntry>();
    if (batchSize > 1) {
      const missing = pending.filter((entry) => !existing.has(key(entry.metadata.namespace, entry.metadata.name)));
      for (let offset = 0; offset < missing.length; offset += batchSize) {
        const batch = missing.slice(offset, offset + batchSize);
        try {
          await store.transact(batch.map((entry) => ({ type: "create", resource, object: newObject(resource.kind, entry) })));
          for (const entry of batch) created.add(entry);
        } catch (error) {
          // Another server may have bootstrapped an object. Reconcile this batch individually.
          if (!(error instanceof ApiError) ||
            !["AlreadyExists", "Conflict", "RequestEntityTooLarge"].includes(error.reason) &&
            !(error.reason === "ServiceUnavailable" &&
              (error.message === "etcd cannot accept the request" ||
                error.message === "etcd is unavailable: etcd cannot accept the request"))) throw error;
        }
      }
    }
    const remaining = pending.filter((entry) => !created.has(entry));
    await parallelBatch(remaining.length, (index) => {
      const entry = remaining[index]!;
      return reconcileEntry(store, resource, entry, { value: existing.get(key(entry.metadata.namespace, entry.metadata.name)) });
    });
  }
}
