import { record } from "../api/json.js";

const extensionPoints = [
  "preEnqueue", "queueSort", "preFilter", "filter", "postFilter", "preScore", "score",
  "reserve", "permit", "preBind", "bind", "postBind", "placementGenerate", "placementScore", "podGroupPostFilter",
] as const;

export type SchedulerExtensionPoint = typeof extensionPoints[number];
type PluginPoint = SchedulerExtensionPoint | "multiPoint";

interface Plugin {
  name: string;
  weight?: number;
}

export type ResolvedSchedulerPlugins = Record<SchedulerExtensionPoint, readonly Plugin[]>;

export interface SchedulerPluginFeatures {
  nodeDeclaredFeatures?: boolean;
  dynamicResources?: boolean;
  genericWorkload?: boolean;
  topologyAwareWorkloadScheduling?: boolean;
  storageCapacityScoring?: boolean;
  resizePreemption?: boolean;
}

const pluginPoints: Record<string, readonly SchedulerExtensionPoint[]> = {
  SchedulingGates: ["preEnqueue"],
  PrioritySort: ["queueSort"],
  NodeName: ["preFilter", "filter"],
  NodeUnschedulable: ["preFilter", "filter"],
  TaintToleration: ["preFilter", "filter", "preScore", "score"],
  NodeAffinity: ["preFilter", "filter", "preScore", "score"],
  NodePorts: ["preFilter", "filter"],
  NodeResourcesFit: ["preFilter", "filter", "preScore", "score", "placementScore"],
  VolumeRestrictions: ["preFilter", "filter"],
  NodeVolumeLimits: ["preFilter", "filter"],
  VolumeBinding: ["preFilter", "filter", "preScore", "score", "reserve", "preBind"],
  VolumeZone: ["preFilter", "filter"],
  PodTopologySpread: ["preFilter", "filter", "preScore", "score"],
  InterPodAffinity: ["preFilter", "filter", "preScore", "score"],
  DynamicResources: ["preEnqueue", "preFilter", "filter", "postFilter", "score", "reserve", "preBind", "podGroupPostFilter"],
  DefaultPreemption: ["preEnqueue", "postFilter", "podGroupPostFilter"],
  NodeResourcesBalancedAllocation: ["preScore", "score"],
  ImageLocality: ["score"],
  DefaultBinder: ["bind"],
  NodeDeclaredFeatures: ["preFilter", "filter"],
  DeferredPodScheduling: ["preFilter", "filter", "permit"],
  GangScheduling: ["preEnqueue", "permit"],
  TopologyPlacementGenerator: ["placementGenerate"],
  PodGroupPodsCount: ["placementScore"],
};

const basePlugins: Plugin[] = [
  { name: "SchedulingGates" }, { name: "PrioritySort" }, { name: "NodeName" },
  { name: "NodeUnschedulable" }, { name: "TaintToleration", weight: 3 }, { name: "NodeAffinity", weight: 2 },
  { name: "NodePorts" }, { name: "NodeResourcesFit", weight: 1 }, { name: "VolumeRestrictions" },
  { name: "NodeVolumeLimits" }, { name: "VolumeBinding" }, { name: "VolumeZone" },
  { name: "PodTopologySpread", weight: 2 }, { name: "InterPodAffinity", weight: 2 },
  { name: "DefaultPreemption" }, { name: "NodeResourcesBalancedAllocation", weight: 1 },
  { name: "ImageLocality", weight: 1 }, { name: "DefaultBinder" },
];

function defaultMultiPoint(features: SchedulerPluginFeatures): Plugin[] {
  const plugins = basePlugins.map((plugin) => ({ ...plugin }));
  if (features.nodeDeclaredFeatures !== false) plugins.push({ name: "NodeDeclaredFeatures" });
  const preemption = plugins.findIndex((plugin) => plugin.name === "DefaultPreemption");
  if (features.dynamicResources !== false) plugins.splice(preemption, 0, { name: "DynamicResources", weight: 2 });
  if (features.resizePreemption) {
    const fit = plugins.findIndex((plugin) => plugin.name === "NodeResourcesFit");
    plugins.splice(fit < 0 ? plugins.length : fit, 0, { name: "DeferredPodScheduling" });
  }
  if (features.genericWorkload) plugins.push({ name: "GangScheduling" });
  if (features.topologyAwareWorkloadScheduling) {
    plugins.push({ name: "TopologyPlacementGenerator" }, { name: "PodGroupPodsCount", weight: 1 });
  }
  return plugins;
}

function pluginList(value: unknown, path: string, enabled: boolean): Plugin[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw new Error(path + " must be a list");
  const names = new Set<string>();
  return value.map((raw: unknown) => {
    const plugin = record(raw);
    if (plugin === undefined || typeof plugin.name !== "string" || plugin.name.trim() === "" ||
      Object.keys(plugin).some((key) => key !== "name" && key !== "weight")) {
      throw new Error(path + " entries must have a name and optional weight");
    }
    if (enabled && names.has(plugin.name)) throw new Error(path + " contains duplicate plugin " + plugin.name);
    names.add(plugin.name);
    if (plugin.weight !== undefined && (typeof plugin.weight !== "number" || !Number.isInteger(plugin.weight) ||
      plugin.weight < 0 || plugin.weight > 2_147_483_647)) {
      throw new Error(path + ".weight must be a non-negative int32");
    }
    return { name: plugin.name, ...(typeof plugin.weight === "number" ? { weight: plugin.weight } : {}) };
  });
}

function readSet(value: unknown, path: string): { enabled: Plugin[]; disabled: Plugin[] } {
  if (value === undefined || value === null) return { enabled: [], disabled: [] };
  const set = record(value);
  if (set === undefined || Object.keys(set).some((key) => key !== "enabled" && key !== "disabled")) {
    throw new Error(path + " must contain enabled and disabled plugin lists");
  }
  return {
    enabled: pluginList(set.enabled, path + ".enabled", true),
    disabled: pluginList(set.disabled, path + ".disabled", false),
  };
}

function mergeMultiPoint(defaults: Plugin[], custom: ReturnType<typeof readSet>): Plugin[] {
  const disabled = new Set(custom.disabled.map((plugin) => plugin.name));
  const overrides = new Map(custom.enabled.map((plugin) => [plugin.name, plugin]));
  const result: Plugin[] = [];
  if (!disabled.has("*")) {
    for (const plugin of defaults) {
      if (disabled.has(plugin.name)) continue;
      result.push(overrides.get(plugin.name) ?? plugin);
      overrides.delete(plugin.name);
    }
  }
  for (const plugin of custom.enabled) if (overrides.has(plugin.name)) result.push(plugin);
  return result;
}

export function resolveSchedulerPlugins(
  value: unknown,
  path = "plugins",
  features: SchedulerPluginFeatures = {},
): ResolvedSchedulerPlugins {
  const input = value === undefined || value === null ? {} : record(value);
  if (input === undefined) throw new Error(path + " must be an object");
  const points: readonly PluginPoint[] = ["multiPoint", ...extensionPoints];
  for (const key of Object.keys(input)) {
    if (!points.includes(key as PluginPoint)) throw new Error(path + "." + key + " is not a scheduler extension point");
  }
  const sets = new Map<PluginPoint, ReturnType<typeof readSet>>();
  for (const point of points) {
    const set = readSet(input[point], path + "." + point);
    for (const plugin of set.enabled) {
      const supported = Object.hasOwn(pluginPoints, plugin.name) ? pluginPoints[plugin.name] : undefined;
      if (supported === undefined || point !== "multiPoint" && !supported.includes(point)) {
        throw new Error(path + "." + point + ": plugin " + plugin.name + " does not implement this extension point");
      }
    }
    sets.set(point, set);
  }
  const multi = mergeMultiPoint(defaultMultiPoint(features), sets.get("multiPoint")!);
  const resolved = {} as ResolvedSchedulerPlugins;
  for (const point of extensionPoints) {
    const custom = sets.get(point)!;
    const disabled = new Set(custom.disabled.map((plugin) => plugin.name));
    const specific = new Map(custom.enabled.map((plugin) => [plugin.name, plugin]));
    const overridden = new Set<string>();
    const inherited: Plugin[] = [];
    if (!disabled.has("*")) {
      for (const plugin of multi) {
        if (!pluginPoints[plugin.name]?.includes(point) || disabled.has(plugin.name)) continue;
        if (specific.has(plugin.name)) overridden.add(plugin.name);
        else inherited.push(plugin);
      }
    }
    resolved[point] = [
      ...custom.enabled.filter((plugin) => overridden.has(plugin.name)),
      ...inherited,
      ...custom.enabled.filter((plugin) => !overridden.has(plugin.name)),
    ];
  }
  if (resolved.queueSort.length !== 1) throw new Error(path + " must enable exactly one QueueSort plugin");
  if (resolved.bind.length === 0) throw new Error(path + " must enable at least one Bind plugin");
  if (resolved.placementGenerate.length > 1) throw new Error(path + " must enable at most one PlacementGenerate plugin");
  return resolved;
}

export function pluginEnabled(
  plugins: ResolvedSchedulerPlugins | undefined,
  point: SchedulerExtensionPoint,
  name: string,
): boolean {
  return plugins?.[point].some((plugin) => plugin.name === name) ?? true;
}

export function scoreWeights(plugins: ResolvedSchedulerPlugins): Record<string, number> {
  return Object.fromEntries([
    ...Object.entries(pluginPoints).filter(([, points]) => points.includes("score")).map(([name]) => [name, 0]),
    ...plugins.score.map((plugin) => [plugin.name, plugin.weight || 1]),
  ]);
}
