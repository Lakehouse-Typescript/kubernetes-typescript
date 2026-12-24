import { AdmissionReadBatch } from "./admission-read-batch.js";
import { readFileSync } from "node:fs";
import { isDeepStrictEqual } from "node:util";
import { ApiError, invalid } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import { isRecord, type KubernetesObject } from "../api/types.js";
import type { EmulationVersion } from "../config/effective-version.js";
import type { ObjectStore } from "../storage/object-store.js";
import {
  evaluatePodSecurity, exemptNamespaceWarning, podSecurityPolicy, significantPodUpdate,
  type PodSecurityConfiguration, type PodSecurityPolicy, type PodSecurityViolation,
} from "./pod-security-policy.js";
import { parseGoYamlConfiguration } from "../util/go-yaml.js";

interface AdmissionResult { warnings: string[]; annotations: Record<string, string> }
const emptyResult = (): AdmissionResult => ({ warnings: [], annotations: {} });
const controllerGroups: Record<string, string[]> = {
  "": ["ReplicationController", "PodTemplate"],
  apps: ["Deployment", "ReplicaSet", "StatefulSet", "DaemonSet"],
  batch: ["Job", "CronJob"],
};

function record(value: unknown): Record<string, unknown> { return isRecord(value) ? value : {}; }

export function readPodSecurityConfiguration(path: string): PodSecurityConfiguration {
  const config = parseGoYamlConfiguration(readFileSync(path, "utf8"));
  if (!isRecord(config) || config.apiVersion !== "pod-security.admission.config.k8s.io/v1" || config.kind !== "PodSecurityConfiguration") {
    throw new Error("pod security configuration must be a v1 PodSecurityConfiguration");
  }
  return validatePodSecurityConfiguration(config);
}

export function validatePodSecurityConfiguration(value: unknown): PodSecurityConfiguration {
  if (!isRecord(value)) throw new Error("pod security configuration must be an object");
  const defaults = value.defaults === undefined ? {} : value.defaults;
  const exemptions = value.exemptions === undefined ? {} : value.exemptions;
  if (!isRecord(defaults) || !isRecord(exemptions)) throw new Error("invalid pod security configuration");
  const keys = ["enforce", "enforce-version", "audit", "audit-version", "warn", "warn-version"];
  if (Object.entries(defaults).some(([key, item]) => !keys.includes(key) || typeof item !== "string")) {
    throw new Error("invalid pod security defaults");
  }
  for (const [key, items] of Object.entries(exemptions)) {
    if (!["usernames", "runtimeClasses", "namespaces"].includes(key) || !Array.isArray(items) ||
      items.some((item: unknown) => typeof item !== "string" || item.length === 0)) throw new Error("invalid pod security exemptions");
    const names = items as string[];
    const dnsLabel = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/;
    const validName = (name: string): boolean => key === "usernames" || (key === "namespaces"
      ? name.length <= 63 && dnsLabel.test(name)
      : name.length <= 253 && name.split(".").every((part) => dnsLabel.test(part)));
    if (new Set(names).size !== names.length || names.some((name) => !validName(name))) {
      throw new Error("invalid pod security exemptions: " + key);
    }
  }
  const normalizedDefaults = Object.fromEntries(Object.entries(defaults).filter(([, item]) => item !== ""));
  const config = { defaults: normalizedDefaults, exemptions } as PodSecurityConfiguration;
  const { errors } = podSecurityPolicy({}, config);
  if (errors.length > 0) throw new Error("invalid pod security defaults: " + errors.join(", "));
  return structuredClone(config);
}

function detail(violations: PodSecurityViolation[]): string {
  return violations.map((violation) => violation.reason + " (" + violation.detail + ")").join(", ");
}

function policyName(policy: PodSecurityPolicy["enforce"]): string { return policy.level + ":" + policy.version; }

function templateFor(resource: ResourceDefinition, object: KubernetesObject): KubernetesObject | undefined {
  if (!controllerGroups[resource.group]?.includes(resource.kind)) return undefined;
  const spec = record(object.spec);
  const template = resource.kind === "PodTemplate" ? record(object.template)
    : resource.kind === "CronJob" ? record(record(record(spec.jobTemplate).spec).template)
      : record(spec.template);
  if (!isRecord(template.spec)) return undefined;
  return { apiVersion: "v1", kind: "Pod", metadata: record(template.metadata), spec: template.spec };
}

export class PodSecurityAdmission {
  private readonly reads = new AdmissionReadBatch<KubernetesObject | undefined>();

  private readonly config: PodSecurityConfiguration;
  private readonly newestMinor: number;

  constructor(private readonly store: ObjectStore, private readonly registry: ResourceRegistry, config: PodSecurityConfiguration = {},
    emulationVersion: EmulationVersion = "1.37") {
    this.config = validatePodSecurityConfiguration(config);
    this.newestMinor = Number(emulationVersion.slice(2));
  }

  async admit(resource: ResourceDefinition, object: KubernetesObject, previous?: KubernetesObject, username?: string, subresource?: string,
    onAnnotation?: (key: string, value: string) => void): Promise<AdmissionResult> {
    const result = emptyResult();
    const annotate = (key: string, value: string): void => {
      result.annotations[key] = value;
      onAnnotation?.(key, value);
    };
    if (resource.group === "" && resource.kind === "Namespace") {
      if (subresource !== undefined) return result;
      const next = podSecurityPolicy(object.metadata.labels, this.config);
      const old = previous === undefined ? undefined : podSecurityPolicy(previous.metadata.labels, this.config);
      if (next.errors.length > 0 && (old === undefined || !isDeepStrictEqual(next.errors, old.errors))) {
        throw invalid("Namespace", object.metadata.name, next.errors.map((message) => ({
          reason: "FieldValueInvalid", message, field: 'metadata.labels[' + message.split(" ")[0] + ']',
        })));
      }
      const name = object.metadata.name ?? "";
      const exempt = this.config.exemptions?.namespaces?.includes(name) === true;
      const exemptWarning = exempt ? exemptNamespaceWarning(name, object.metadata.labels, this.config) : undefined;
      if (previous === undefined) {
        if (exemptWarning !== undefined) result.warnings.push(exemptWarning);
        return result;
      }
      if (name === "") return result;
      const before = old?.policy.enforce;
      const after = next.policy.enforce;
      const rank = { privileged: 0, baseline: 1, restricted: 2 };
      if (after.level === "privileged" || isDeepStrictEqual(before, after) ||
        (before?.version === after.version && rank[after.level] < rank[before.level])) return result;
      if (exempt) {
        if (exemptWarning !== undefined) result.warnings.push(exemptWarning);
        return result;
      }
      const pods = this.registry.getByPlural("pods");
      if (pods === undefined) return result;
      const list = await this.store.list(pods, name);
      if (list.items.length > 3000) result.warnings.push("new PodSecurity enforce level only checked against the first 3000 of " + list.items.length + " existing pods");
      const groups = new Map<string, string[]>();
      for (const pod of list.items.slice(0, 3000)) {
        const runtimeClass = pod.spec?.runtimeClassName;
        if (typeof runtimeClass === "string" && this.config.exemptions?.runtimeClasses?.includes(runtimeClass)) continue;
        const violations = evaluatePodSecurity(pod, after.level, after.version, this.newestMinor);
        if (violations.length === 0) continue;
        const key = detail(violations);
        const names = groups.get(key) ?? [];
        names.push(pod.metadata.name ?? "");
        groups.set(key, names);
      }
      if (groups.size > 0) {
        result.warnings.push('existing pods in namespace "' + name + '" violate the new PodSecurity enforce level "' + policyName(after) + '"');
        const warnings = [...groups].map(([reason, names]) => {
          names.sort();
          const count = names.length - 1;
          return names[0] + (count === 0 ? "" : " (and " + count + " other pod" + (count === 1 ? "" : "s") + ")") + ": " + reason;
        });
        result.warnings.push(...warnings.sort());
      }
      return result;
    }
    const isPod = resource.group === "" && resource.kind === "Pod";
    if (isPod && (["status", "binding", "eviction", "log", "exec", "attach", "portforward", "proxy"].includes(subresource ?? "") ||
      (previous !== undefined && !significantPodUpdate(object, previous)))) return result;
    if (!isPod && subresource !== undefined) return result;
    const pod = isPod ? object : templateFor(resource, object);
    if (pod === undefined) return result;
    const namespace = object.metadata.namespace;
    if (namespace === undefined || this.config.exemptions?.namespaces?.includes(namespace) ||
      (username !== undefined && this.config.exemptions?.usernames?.includes(username))) return result;
    const runtimeClass = pod.spec?.runtimeClassName;
    if (typeof runtimeClass === "string" && this.config.exemptions?.runtimeClasses?.includes(runtimeClass)) return result;
    const namespaces = this.registry.getByPlural("namespaces");
    const ns = namespaces === undefined ? undefined : await this.reads.read(namespace, () => this.store.get(namespaces, undefined, namespace));
    if (ns === undefined) {
      if (!isPod) {
        annotate("pod-security.kubernetes.io/error", 'failed to lookup namespace "' + namespace + '"');
        return result;
      }
      throw new ApiError("InternalError", 'failed to lookup namespace "' + namespace + '"');
    }
    const { policy, errors } = podSecurityPolicy(ns.metadata.labels, this.config);
    if (errors.length > 0) annotate("pod-security.kubernetes.io/error", "Failed to parse policy: " + errors.join(", "));
    let denied: PodSecurityViolation[] = [];
    if (isPod) {
      annotate("pod-security.kubernetes.io/enforce-policy", policyName(policy.enforce));
      denied = evaluatePodSecurity(pod, policy.enforce.level, policy.enforce.version, this.newestMinor);
    }
    for (const mode of ["audit", "warn"] as const) {
      const current = policy[mode];
      const violations = evaluatePodSecurity(pod, current.level, current.version, this.newestMinor);
      if (violations.length === 0) continue;
      const message = 'would violate PodSecurity "' + policyName(current) + '": ' + detail(violations);
      if (mode === "audit") annotate("pod-security.kubernetes.io/audit-violations", message);
      else if (denied.length === 0) result.warnings.push(message);
    }
    if (denied.length > 0) {
      throw new ApiError("Forbidden", 'pods "' + (pod.metadata.name ?? "") + '" is forbidden: violates PodSecurity "' +
        policyName(policy.enforce) + '": ' + detail(denied), { name: pod.metadata.name, kind: "pods" });
    }
    return result;
  }
}
