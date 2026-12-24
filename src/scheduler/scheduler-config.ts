import { readFileSync } from "node:fs";
import { record } from "../api/json.js";
import { parseSchedulerExtenders, type SchedulerExtenderConfig } from "./scheduler-extenders.js";
import {
  resolveSchedulerPlugins,
  scoreWeights,
  type ResolvedSchedulerPlugins,
  type SchedulerPluginFeatures,
} from "./scheduler-plugins.js";
import { parseGoYamlConfiguration } from "../util/go-yaml.js";

export interface ResourceScoring {
  type: "LeastAllocated" | "MostAllocated" | "RequestedToCapacityRatio";
  resources: Array<{ name: string; weight: number }>;
  shape?: Array<{ utilization: number; score: number }>;
}

export interface SchedulerProfile {
  schedulerName: string;
  percentageOfNodesToScore?: number;
  addedAffinity?: Record<string, unknown>;
  resourceScoring?: ResourceScoring;
  ignoredResources?: string[];
  ignoredResourceGroups?: string[];
  balancedResources?: Array<{ name: string; weight: number }>;
  defaultConstraints?: Array<Record<string, unknown>>;
  interPodAffinityHardWeight?: number;
  ignoreExistingPodAffinityPreferences?: boolean;
  nodeDeclaredFeatures?: boolean;
  storageCapacityScoring?: boolean;
  volumeBindingShape?: Array<{ utilization: number; score: number }>;
  volumeBindingTimeoutSeconds?: number;
  preemptionMinCandidateNodesPercentage?: number;
  preemptionMinCandidateNodesAbsolute?: number;
  scoreWeights: Record<string, number>;
  plugins?: ResolvedSchedulerPlugins;
}

export interface SchedulerLeaderElection {
  enabled?: boolean;
  namespace?: string;
  leaseName?: string;
  leaseDurationSeconds?: number;
  renewDeadlineMs?: number;
  retryPeriodMs?: number;
}

export interface SchedulerConfiguration {
  profiles: SchedulerProfile[];
  extenders?: SchedulerExtenderConfig[];
  leaderElection?: SchedulerLeaderElection;
  podInitialBackoffSeconds?: number;
  podMaxBackoffSeconds?: number;
}

export function defaultSchedulerProfile(features: SchedulerPluginFeatures = {}): SchedulerProfile {
  const plugins = resolveSchedulerPlugins(undefined, "plugins", features);
  return { schedulerName: "default-scheduler", plugins, scoreWeights: scoreWeights(plugins),
    nodeDeclaredFeatures: features.nodeDeclaredFeatures ?? true,
    storageCapacityScoring: features.storageCapacityScoring ?? true };
}

function objectAt(value: unknown, path: string): Record<string, unknown> {
  const result = record(value);
  if (result === undefined) throw new Error(path + " must be an object");
  return result;
}
function fields(value: Record<string, unknown>, allowed: string[], path: string): void {
  for (const key of Object.keys(value)) if (!allowed.includes(key)) throw new Error(path + "." + key + " is not supported");
}
function list(value: unknown, path: string): unknown[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error(path + " must be a list");
  return value;
}
function integer(value: unknown, min: number, max: number, path: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error(path + " must be an integer from " + min + " to " + max);
  }
  return value;
}
function nonempty(value: unknown, path: string): string {
  if (typeof value !== "string" || value.trim() === "") throw new Error(path + " must be a non-empty string");
  return value;
}
function qualifiedName(value: string): boolean {
  const parts = value.split("/");
  const name = parts.at(-1) ?? "";
  if (parts.length > 2 || name.length > 63 || !/^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(name)) return false;
  if (parts.length === 1) return true;
  const prefix = parts[0] ?? "";
  return prefix.length <= 253 && prefix.split(".").every((part) =>
    part.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part));
}
function resourceNames(value: unknown, path: string, groups: boolean): string[] | undefined {
  if (value === undefined) return undefined;
  return list(value, path).map((raw) => {
    const name = nonempty(raw, path);
    if (!qualifiedName(name) || (groups && name.includes("/"))) throw new Error(path + " contains an invalid resource name");
    return name;
  });
}
function validateTerm(value: unknown, path: string): void {
  const term = objectAt(value, path);
  fields(term, ["matchExpressions", "matchFields"], path);
  for (const field of ["matchExpressions", "matchFields"]) {
    for (const raw of list(term[field], path + "." + field)) {
      const expression = objectAt(raw, path);
      fields(expression, ["key", "operator", "values"], path);
      const key = nonempty(expression.key, path + ".key");
      const operator = nonempty(expression.operator, path + ".operator");
      const values = list(expression.values, path + ".values");
      if (values.some((item) => typeof item !== "string") ||
          !["In", "NotIn", "Exists", "DoesNotExist", "Gt", "Lt"].includes(operator) ||
          (["In", "NotIn"].includes(operator) && values.length === 0) ||
          (["Exists", "DoesNotExist"].includes(operator) && values.length !== 0) ||
          (["Gt", "Lt"].includes(operator) && (values.length !== 1 || !/^-?\d+$/.test(String(values[0])))) ||
          (field === "matchFields" && (key !== "metadata.name" || !["In", "NotIn"].includes(operator) || values.length !== 1))) {
        throw new Error(path + "." + field + " is invalid");
      }
    }
  }
}
function affinityArgs(value: unknown, path: string): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  const affinity = objectAt(value, path);
  fields(affinity, ["requiredDuringSchedulingIgnoredDuringExecution", "preferredDuringSchedulingIgnoredDuringExecution"], path);
  const required = affinity.requiredDuringSchedulingIgnoredDuringExecution;
  if (required !== undefined) {
    const selector = objectAt(required, path + ".requiredDuringSchedulingIgnoredDuringExecution");
    fields(selector, ["nodeSelectorTerms"], path);
    for (const term of list(selector.nodeSelectorTerms, path + ".nodeSelectorTerms")) validateTerm(term, path);
  }
  for (const raw of list(affinity.preferredDuringSchedulingIgnoredDuringExecution, path + ".preferredDuringSchedulingIgnoredDuringExecution")) {
    const term = objectAt(raw, path);
    fields(term, ["weight", "preference"], path);
    integer(term.weight, 1, 100, path + ".weight");
    validateTerm(term.preference, path + ".preference");
  }
  return affinity;
}
function resourceSpecs(value: unknown, path: string): Array<{ name: string; weight: number }> {
  const rawResources = list(value, path);
  const resources = (rawResources.length === 0 ? [{ name: "cpu" }, { name: "memory" }] : rawResources).map((raw) => {
    const resource = objectAt(raw, path);
    fields(resource, ["name", "weight"], path);
    const weight = resource.weight === undefined || resource.weight === 0 ? 1 : integer(resource.weight, 1, 100, path + ".weight");
    return { name: nonempty(resource.name, path + ".name"), weight };
  });
  if (new Set(resources.map((resource) => resource.name)).size !== resources.length) throw new Error(path + " contains duplicate names");
  return resources;
}

function resourceScoring(value: unknown, path: string): ResourceScoring | undefined {
  if (value === undefined) return undefined;
  const strategy = objectAt(value, path);
  fields(strategy, ["type", "resources", "requestedToCapacityRatio"], path);
  const type = strategy.type ?? "LeastAllocated";
  if (type !== "LeastAllocated" && type !== "MostAllocated" && type !== "RequestedToCapacityRatio") throw new Error(path + ".type is invalid");
  const resources = resourceSpecs(strategy.resources, path + ".resources");
  const ratio = strategy.requestedToCapacityRatio;
  if (type !== "RequestedToCapacityRatio") {
    if (ratio !== undefined) throw new Error(path + ".requestedToCapacityRatio requires RequestedToCapacityRatio");
    return { type, resources };
  }
  const ratioObject = objectAt(ratio, path + ".requestedToCapacityRatio");
  fields(ratioObject, ["shape"], path);
  const shape = list(ratioObject.shape, path + ".shape").map((raw) => {
    const point = objectAt(raw, path + ".shape");
    fields(point, ["utilization", "score"], path + ".shape");
    return { utilization: integer(point.utilization, 0, 100, path + ".utilization"), score: integer(point.score, 0, 10, path + ".score") };
  });
  if (shape.length === 0 || shape.some((point, index) => index > 0 && point.utilization <= (shape[index - 1]?.utilization ?? -1))) {
    throw new Error(path + ".shape must contain points in increasing utilization order");
  }
  return { type, resources, shape };
}

function utilizationShape(value: unknown, path: string): Array<{ utilization: number; score: number }> {
  const shape = list(value, path).map((raw) => {
    const point = objectAt(raw, path);
    fields(point, ["utilization", "score"], path);
    return { utilization: integer(point.utilization, 0, 100, path + ".utilization"), score: integer(point.score, 0, 10, path + ".score") };
  });
  if (shape.length === 0 || shape.some((point, index) => index > 0 && point.utilization <= (shape[index - 1]?.utilization ?? -1))) {
    throw new Error(path + " must contain points in increasing utilization order");
  }
  return shape;
}
function topologyArgs(args: Record<string, unknown>, path: string): Array<Record<string, unknown>> | undefined {
  fields(args, ["apiVersion", "kind", "defaultingType", "defaultConstraints"], path);
  const constraints = list(args.defaultConstraints, path + ".defaultConstraints");
  const type = args.defaultingType ?? "System";
  if ((type !== "System" && type !== "List") || (type === "System" && constraints.length > 0)) {
    throw new Error(path + ".defaultingType is incompatible with defaultConstraints");
  }
  if (type === "System") return undefined;
  const keys = new Set<string>();
  return constraints.map((raw) => {
    const constraint = objectAt(raw, path + ".defaultConstraints");
    fields(constraint, ["maxSkew", "topologyKey", "whenUnsatisfiable", "minDomains", "nodeAffinityPolicy", "nodeTaintsPolicy", "matchLabelKeys", "labelSelector"], path);
    if (constraint.labelSelector != null) throw new Error(path + ".defaultConstraints must omit labelSelector");
    integer(constraint.maxSkew, 1, 2147483647, path + ".maxSkew");
    const key = nonempty(constraint.topologyKey, path + ".topologyKey");
    if (constraint.whenUnsatisfiable !== "DoNotSchedule" && constraint.whenUnsatisfiable !== "ScheduleAnyway") throw new Error(path + ".whenUnsatisfiable is invalid");
    const identity = key + "/" + constraint.whenUnsatisfiable;
    if (keys.has(identity)) throw new Error(path + ".defaultConstraints contains a duplicate");
    keys.add(identity);
    if (constraint.minDomains !== undefined) {
      integer(constraint.minDomains, 1, 2147483647, path + ".minDomains");
      if (constraint.whenUnsatisfiable !== "DoNotSchedule") throw new Error(path + ".minDomains requires DoNotSchedule");
    }
    for (const field of ["nodeAffinityPolicy", "nodeTaintsPolicy"]) {
      if (constraint[field] !== undefined && constraint[field] !== "Honor" && constraint[field] !== "Ignore") throw new Error(path + "." + field + " is invalid");
    }
    if (list(constraint.matchLabelKeys, path + ".matchLabelKeys").some((key) => typeof key !== "string" || key === "")) throw new Error(path + ".matchLabelKeys is invalid");
    return { ...constraint };
  });
}

function durationMs(value: unknown, path: string): number {
  const duration = nonempty(value, path);
  const units: Record<string, number> = { h: 3_600_000, m: 60_000, s: 1_000, ms: 1, us: 0.001, "µs": 0.001, ns: 0.000001 };
  const parts = [...duration.matchAll(/(\d+(?:\.\d+)?)(ms|us|µs|ns|h|m|s)/g)];
  if (parts.length === 0 || parts.map((part) => part[0]).join("") !== duration) throw new Error(path + " must be a positive duration");
  const milliseconds = parts.reduce((sum, part) => sum + Number(part[1]) * (units[part[2] ?? ""] ?? 0), 0);
  if (!Number.isSafeInteger(milliseconds) || milliseconds < 1 || milliseconds > 2_147_483_647) {
    throw new Error(path + " must be a positive duration in whole milliseconds");
  }
  return milliseconds;
}

function leaderElectionArgs(value: unknown): SchedulerLeaderElection | undefined {
  if (value === undefined) return undefined;
  const path = "leaderElection";
  const args = objectAt(value, path);
  fields(args, ["leaderElect", "resourceLock", "resourceName", "resourceNamespace", "leaseDuration", "renewDeadline", "retryPeriod"], path);
  const result: SchedulerLeaderElection = {};
  if (args.leaderElect !== undefined) {
    if (typeof args.leaderElect !== "boolean") throw new Error(path + ".leaderElect must be a boolean");
    result.enabled = args.leaderElect;
  }
  if (args.resourceLock !== undefined && args.resourceLock !== "" && args.resourceLock !== "leases") {
    throw new Error(path + ".resourceLock must be leases");
  }
  for (const [field, target] of [["resourceName", "leaseName"], ["resourceNamespace", "namespace"]] as const) {
    if (args[field] === undefined || args[field] === "") continue;
    const name = nonempty(args[field], path + "." + field);
    const parts = name.split(".");
    if (name.length > 253 || (field === "resourceNamespace" && (parts.length !== 1 || name.length > 63)) ||
        parts.some((part) => part.length > 63 || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part))) {
      throw new Error(path + "." + field + " must be a valid Kubernetes name");
    }
    result[target] = name;
  }
  if (args.leaseDuration !== undefined) {
    const milliseconds = durationMs(args.leaseDuration, path + ".leaseDuration");
    if (milliseconds % 1_000 !== 0) throw new Error(path + ".leaseDuration must be a whole number of seconds");
    result.leaseDurationSeconds = milliseconds / 1_000;
  }
  if (args.renewDeadline !== undefined) result.renewDeadlineMs = durationMs(args.renewDeadline, path + ".renewDeadline");
  if (args.retryPeriod !== undefined) result.retryPeriodMs = durationMs(args.retryPeriod, path + ".retryPeriod");
  return result;
}

export function parseSchedulerComponentConfiguration(source: string, features: SchedulerPluginFeatures = {}): SchedulerConfiguration {
  let value: unknown;
  try { value = parseGoYamlConfiguration(source); } catch (error) {
    throw new Error("invalid scheduler configuration: " + (error instanceof Error ? error.message : String(error)), { cause: error });
  }
  const config = objectAt(value, "scheduler configuration");
  fields(config, ["apiVersion", "kind", "profiles", "leaderElection", "percentageOfNodesToScore",
    "podInitialBackoffSeconds", "podMaxBackoffSeconds", "extenders"], "scheduler configuration");
  if (config.apiVersion !== "kubescheduler.config.k8s.io/v1" || config.kind !== "KubeSchedulerConfiguration") {
    throw new Error("scheduler configuration must be a kubescheduler.config.k8s.io/v1 KubeSchedulerConfiguration");
  }
  const leaderElection = leaderElectionArgs(config.leaderElection);
  const extenders = parseSchedulerExtenders(config.extenders);
  const percentage = config.percentageOfNodesToScore === undefined ? undefined :
    integer(config.percentageOfNodesToScore, 0, 100, "percentageOfNodesToScore");
  const podInitialBackoffSeconds = config.podInitialBackoffSeconds === undefined ? undefined :
    integer(config.podInitialBackoffSeconds, 1, 2_147_483, "podInitialBackoffSeconds");
  const podMaxBackoffSeconds = config.podMaxBackoffSeconds === undefined ? undefined :
    integer(config.podMaxBackoffSeconds, 1, 2_147_483, "podMaxBackoffSeconds");
  if ((podMaxBackoffSeconds ?? 10) < (podInitialBackoffSeconds ?? 1)) {
    throw new Error("podMaxBackoffSeconds must be at least podInitialBackoffSeconds");
  }
  const configuredProfiles = list(config.profiles, "profiles");
  const rawProfiles = configuredProfiles.length === 0 ? [{}] : configuredProfiles;
  const names = new Set<string>();
  const profiles = rawProfiles.map((raw, index) => {
    const path = "profiles[" + index + "]";
    const input = objectAt(raw, path);
    fields(input, ["schedulerName", "plugins", "pluginConfig", "percentageOfNodesToScore"], path);
    const schedulerName = input.schedulerName === undefined && rawProfiles.length === 1
      ? "default-scheduler" : nonempty(input.schedulerName, path + ".schedulerName");
    if (schedulerName.length > 253 || schedulerName.split(".").some((part) =>
      part.length > 63 || !/^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part)) || names.has(schedulerName)) {
      throw new Error(path + ".schedulerName must be a unique DNS subdomain");
    }
    names.add(schedulerName);
    const plugins = resolveSchedulerPlugins(input.plugins, path + ".plugins", features);
    const profile: SchedulerProfile = {
      schedulerName, plugins, scoreWeights: scoreWeights(plugins),
      nodeDeclaredFeatures: features.nodeDeclaredFeatures ?? true,
      storageCapacityScoring: features.storageCapacityScoring ?? true,
      percentageOfNodesToScore: input.percentageOfNodesToScore === undefined ? percentage :
        integer(input.percentageOfNodesToScore, 0, 100, path + ".percentageOfNodesToScore"),
    };
    const configured = new Set<string>();
    for (const entry of list(input.pluginConfig, path + ".pluginConfig")) {
      const plugin = objectAt(entry, path + ".pluginConfig");
      fields(plugin, ["name", "args"], path);
      const name = nonempty(plugin.name, path + ".name");
      if (configured.has(name)) throw new Error(path + ": duplicate plugin configuration " + name);
      configured.add(name);
      const args = objectAt(plugin.args, path + "." + name);
      if (args.kind !== undefined && args.kind !== name + "Args") throw new Error(path + ": incorrect kind for " + name);
      if (args.apiVersion !== undefined && args.apiVersion !== "kubescheduler.config.k8s.io/v1") throw new Error(path + ": incorrect plugin apiVersion");
      if (name === "NodeAffinity") {
        fields(args, ["apiVersion", "kind", "addedAffinity"], path + "." + name);
        profile.addedAffinity = affinityArgs(args.addedAffinity, path + "." + name + ".addedAffinity");
      } else if (name === "NodeResourcesFit") {
        fields(args, ["apiVersion", "kind", "scoringStrategy", "ignoredResources", "ignoredResourceGroups"], path + "." + name);
        profile.resourceScoring = resourceScoring(args.scoringStrategy, path + "." + name + ".scoringStrategy");
        profile.ignoredResources = resourceNames(args.ignoredResources, path + "." + name + ".ignoredResources", false);
        profile.ignoredResourceGroups = resourceNames(args.ignoredResourceGroups, path + "." + name + ".ignoredResourceGroups", true);
      } else if (name === "NodeResourcesBalancedAllocation") {
        fields(args, ["apiVersion", "kind", "resources"], path + "." + name);
        profile.balancedResources = resourceSpecs(args.resources, path + "." + name + ".resources");
      } else if (name === "PodTopologySpread") {
        profile.defaultConstraints = topologyArgs(args, path + "." + name);
      } else if (name === "InterPodAffinity") {
        fields(args, ["apiVersion", "kind", "hardPodAffinityWeight", "ignorePreferredTermsOfExistingPods"], path + "." + name);
        profile.interPodAffinityHardWeight = args.hardPodAffinityWeight === undefined ? 1 :
          integer(args.hardPodAffinityWeight, 0, 100, path + "." + name + ".hardPodAffinityWeight");
        if (args.ignorePreferredTermsOfExistingPods !== undefined && typeof args.ignorePreferredTermsOfExistingPods !== "boolean") {
          throw new Error(path + "." + name + ".ignorePreferredTermsOfExistingPods must be a boolean");
        }
        profile.ignoreExistingPodAffinityPreferences = args.ignorePreferredTermsOfExistingPods === true;
      } else if (name === "DefaultPreemption") {
        fields(args, ["apiVersion", "kind", "minCandidateNodesPercentage", "minCandidateNodesAbsolute"], path + "." + name);
        profile.preemptionMinCandidateNodesPercentage = args.minCandidateNodesPercentage === undefined ? 10 :
          integer(args.minCandidateNodesPercentage, 0, 100, path + "." + name + ".minCandidateNodesPercentage");
        profile.preemptionMinCandidateNodesAbsolute = args.minCandidateNodesAbsolute === undefined ? 100 :
          integer(args.minCandidateNodesAbsolute, 0, 2_147_483_647, path + "." + name + ".minCandidateNodesAbsolute");
        if (profile.preemptionMinCandidateNodesPercentage === 0 && profile.preemptionMinCandidateNodesAbsolute === 0) {
          throw new Error(path + "." + name + ": candidate percentage and absolute count cannot both be zero");
        }
      } else if (name === "VolumeBinding") {
        fields(args, ["apiVersion", "kind", "bindTimeoutSeconds", "shape"], path + "." + name);
        if (args.bindTimeoutSeconds !== undefined) {
          profile.volumeBindingTimeoutSeconds = integer(args.bindTimeoutSeconds, 0, 9_223_372_036, path + "." + name + ".bindTimeoutSeconds");
        }
        if (args.shape !== undefined && args.shape !== null) {
          if (!profile.storageCapacityScoring) throw new Error(path + "." + name + ".shape requires StorageCapacityScoring");
          if (!Array.isArray(args.shape) || args.shape.length > 0) {
            profile.volumeBindingShape = utilizationShape(args.shape, path + "." + name + ".shape");
          }
        }
      } else throw new Error(path + ": unsupported plugin configuration " + name);
    }
    return profile;
  });
  return { profiles, extenders, leaderElection, podInitialBackoffSeconds, podMaxBackoffSeconds };
}

export function parseSchedulerConfiguration(source: string): SchedulerProfile[] {
  return parseSchedulerComponentConfiguration(source).profiles;
}

export function readSchedulerConfiguration(path: string | undefined, features: SchedulerPluginFeatures = {}): SchedulerConfiguration {
  return path === undefined || path.trim() === ""
    ? { profiles: [defaultSchedulerProfile(features)] }
    : parseSchedulerComponentConfiguration(readFileSync(path, "utf8"), features);
}
