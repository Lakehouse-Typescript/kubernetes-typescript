import { record } from "../api/json.js";
import { ApiError } from "../api/errors.js";
import { isDeepStrictEqual } from "node:util";
import { milliQuantityString } from "../api/quantity-string.js";
import { matchesLabels, parseLabelSelector } from "../api/selectors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { DiscoveredApiResource, ScaleResourceClient } from "../api/scale-resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { parseQuantityRatio, type QuantityRatio } from "../scheduler/quantities.js";
import { waitForAbort } from "../storage/watch-loop.js";
import { AutoscalerSelectorIndex } from "./autoscaler-selector-index.js";
import { ControllerEventRecorder } from "./controller-event-recorder.js";
import { PodLabelIndex } from "./pod-label-index.js";
import { forEachConcurrently } from "./slow-start-batch.js";

// Matches --concurrent-horizontal-pod-autoscaler-syncs. A metrics API that does not answer then delays
// only the autoscalers that use it.
const concurrentSyncs = 5;

type RecordValue = Record<string, unknown>;
type MetricRecommendation = { desiredReplicas: number; time: number };
type ScaleEvent = { change: number; time: number };
type MetricTolerances = { up: QuantityRatio; down: QuantityRatio };
type NormalizedScale = { replicas: number; stabilized: number; limitReason: string };
type MetricResult = {
  desiredReplicas: number;
  currentMetric: RecordValue;
};
type PodSnapshot = {
  items: KubernetesObject[];
  selections: number;
  labels?: PodLabelIndex | null;
};
type ScaleTarget =
  | { kind: string; local: ResourceDefinition; remote?: undefined }
  | { kind: string; local?: undefined; remote: DiscoveredApiResource };

class MetricUnavailableError extends Error {
  constructor(
    message: string,
    readonly metricFailureReason: string,
    readonly currentReplicas: number,
    readonly currentMetrics: RecordValue[],
    readonly selectorEventReason?: "SelectorRequired" | "InvalidSelector" | "AmbiguousSelector",
  ) {
    super(message);
  }
}


class ScaleReadError extends Error {
  constructor(cause: unknown) {
    super(cause instanceof Error ? cause.message : String(cause), { cause });
  }
}

class ScaleUpdateError extends Error {
  constructor(
    cause: unknown,
    readonly currentReplicas: number,
    readonly currentMetrics: RecordValue[],
    readonly conditions: unknown,
  ) {
    super(cause instanceof Error ? cause.message : String(cause), { cause });
  }
}

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function integerValue(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) ? value : undefined;
}

function autoscalerHistoryKey(autoscaler: KubernetesObject): string {
  const metadata = autoscaler.metadata;
  return (stringValue(metadata.namespace) ?? "") + "/" + (stringValue(metadata.name) ?? "") + "/" + (stringValue(metadata.uid) ?? "");
}

function pathValue(value: unknown, path: string): unknown {
  let current: unknown = value;
  for (const segment of path.replace(/^\./, "").split(".")) {
    const object = record(current);
    if (object === undefined || !Object.hasOwn(object, segment)) return undefined;
    current = object[segment];
  }
  return current;
}

function setPathValue(value: KubernetesObject, path: string, nextValue: unknown): void {
  const segments = path.replace(/^\./, "").split(".");
  let current: RecordValue = value;
  for (const segment of segments.slice(0, -1)) {
    const child = Object.hasOwn(current, segment) ? current[segment] : undefined;
    if (child === undefined || child === null) {
      Object.defineProperty(current, segment, { value: {}, enumerable: true, configurable: true, writable: true });
    }
    else if (record(child) === undefined) throw new Error("scale target path " + path + " traverses a non-object field");
    current = current[segment] as RecordValue;
  }
  const leaf = segments.at(-1);
  if (leaf === undefined || leaf === "") throw new Error("scale target path is invalid");
  Object.defineProperty(current, leaf, { value: nextValue, enumerable: true, configurable: true, writable: true });
}

function labelsSelectorText(value: unknown): string {
  const selector = record(value);
  if (selector === undefined) return "";
  const labels = record(selector.matchLabels) ?? (Object.hasOwn(selector, "matchExpressions") ? {} : selector);
  const requirements = Object.entries(labels)
    .filter(([, item]) => typeof item === "string")
    .map(([key, item]) => key + "=" + String(item));
  for (const raw of Array.isArray(selector.matchExpressions) ? selector.matchExpressions : []) {
    const expression = record(raw);
    if (expression === undefined || typeof expression.key !== "string") continue;
    const values = Array.isArray(expression.values)
      ? expression.values.filter((item): item is string => typeof item === "string").sort()
      : [];
    if (expression.operator === "In") requirements.push(expression.key + " in (" + values.join(",") + ")");
    else if (expression.operator === "NotIn") requirements.push(expression.key + " notin (" + values.join(",") + ")");
    else if (expression.operator === "Exists") requirements.push(expression.key);
    else if (expression.operator === "DoesNotExist") requirements.push("!" + expression.key);
  }
  return requirements.sort().join(",");
}

function selectorFor(resource: ResourceDefinition, target: KubernetesObject): string {
  if (resource.customScale !== undefined) {
    if (resource.customScale.labelSelectorPath === undefined) return "";
    const selector = pathValue(target, resource.customScale.labelSelectorPath);
    return typeof selector === "string" ? selector : "";
  }
  return labelsSelectorText(record(target.spec)?.selector);
}

function scaleSelector(target: ScaleTarget, object: KubernetesObject): string {
  return target.local !== undefined ? selectorFor(target.local, object) : stringValue(record(object.status)?.selector) ?? "";
}

function scaleSpecPath(target: ScaleTarget): string {
  return target.local?.customScale?.specReplicasPath ?? ".spec.replicas";
}

function scaleStatusPath(target: ScaleTarget): string {
  return target.local?.customScale?.statusReplicasPath ?? ".status.replicas";
}

function targetResource(
  registry: ResourceRegistry,
  reference: RecordValue,
): ResourceDefinition | undefined {
  const kind = stringValue(reference.kind);
  if (kind === undefined || kind === "") return undefined;
  let apiVersion = stringValue(reference.apiVersion);
  if (apiVersion === undefined || apiVersion === "") {
    if (kind === "ReplicationController") apiVersion = "v1";
    else if (["Deployment", "ReplicaSet", "StatefulSet", "DaemonSet"].includes(kind)) apiVersion = "apps/v1";
    else return undefined;
  }
  const parts = apiVersion.split("/");
  if (parts.length > 2) return undefined;
  const version = parts.at(-1);
  const group = parts.length === 2 ? parts[0] ?? "" : "";
  if (version === undefined || version === "") return undefined;
  const exact = registry.getByKind(kind, group, version);
  return exact?.namespaced && exact.implementedSubresources?.includes("scale") ? exact
    : registry.list(group).find((resource) => resource.namespaced && resource.kind === kind && resource.implementedSubresources?.includes("scale"));
}

function objectMetricResource(
  registry: ResourceRegistry,
  reference: RecordValue,
): ResourceDefinition | undefined {
  const kind = stringValue(reference.kind);
  if (kind === undefined || kind === "") return undefined;
  const apiVersion = stringValue(reference.apiVersion);
  const group = apiVersion !== undefined && apiVersion.includes("/") ? apiVersion.slice(0, apiVersion.lastIndexOf("/")) : "";
  const candidates = registry.list(group).filter((resource) => resource.kind === kind);
  const identities = new Set(candidates.map((resource) => resource.group + "/" + resource.plural + "/" + resource.namespaced));
  return identities.size === 1 ? candidates[0] : undefined;
}

function podShouldCount(pod: KubernetesObject): boolean {
  if (pod.metadata.deletionTimestamp != null) return false;
  const phase = stringValue(record(pod.status)?.phase);
  return phase !== "Failed";
}

function hasIndexablePodLabels(pods: readonly KubernetesObject[]): boolean {
  for (const key of Object.getOwnPropertyNames(Object.prototype)) {
    const descriptor = Object.getOwnPropertyDescriptor(Object.prototype, key)!;
    if (typeof descriptor.value === "string" || (descriptor.get !== undefined && key !== "__proto__")) return false;
  }
  return pods.every((pod) => {
    const labels = pod.metadata.labels;
    if (labels == null) return true;
    if (typeof labels !== "object" || Array.isArray(labels)) return false;
    const prototype: unknown = Object.getPrototypeOf(labels);
    return prototype === null || prototype === Object.prototype;
  });
}

function podIsRunningAndReady(pod: KubernetesObject): boolean {
  const status = record(pod.status);
  if (status?.phase !== "Running") return false;
  const conditions = Array.isArray(status.conditions) ? status.conditions : [];
  return conditions.map(record).find((entry) => entry?.type === "Ready")?.status === "True";
}

function metricFailureReason(type: string | undefined): string {
  if (type === "Pods") return "FailedGetPodsMetric";
  if (type === "Object") return "FailedGetObjectMetric";
  if (type === "External") return "FailedGetExternalMetric";
  if (type === "ContainerResource") return "FailedGetContainerResourceMetric";
  return "FailedGetResourceMetric";
}

function metricDescription(metric: RecordValue | undefined): string {
  const type = stringValue(metric?.type);
  if (type === "Resource" || type === "ContainerResource") {
    const source = record(type === "Resource" ? metric?.resource : metric?.containerResource) ?? {};
    const name = stringValue(source.name) ?? "";
    if (record(source.target)?.averageValue != null) return name + " resource";
    return name + (type === "ContainerResource" ? " container" : "") + " resource utilization (percentage of request)";
  }
  const source = record(type === undefined ? undefined : metric?.[type.toLowerCase()]) ?? {};
  const identifier = record(source.metric) ?? {};
  const name = stringValue(identifier.name) ?? "";
  if (type === "Pods") return "pods metric " + name;
  if (type === "Object" && (record(source.target)?.value != null || record(source.target)?.averageValue != null)) {
    return (stringValue(record(source.describedObject)?.kind) ?? "") + " metric " + name;
  }
  const selector = record(identifier.selector);
  const labels = Object.entries(record(selector?.matchLabels) ?? {}).sort(([left], [right]) => left.localeCompare(right))
    .map(([key, value]) => key + ":" + String(value)).join(" ");
  const expressions = (Array.isArray(selector?.matchExpressions) ? selector.matchExpressions : []).map((entry) => {
    const expression = record(entry) ?? {};
    const values = Array.isArray(expression.values) ? expression.values.join(" ") : "";
    return "{Key:" + String(expression.key ?? "") + " Operator:" + String(expression.operator ?? "") + " Values:[" + values + "]}";
  }).join(" ");
  const selectorText = selector === undefined ? "<nil>" : "&{MatchLabels:map[" + labels + "] MatchExpressions:[" + expressions + "]}";
  return "external metric " + name + "(" + selectorText + ")";
}

function timestampMs(value: unknown): number | undefined {
  if (typeof value !== "string") return undefined;
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function durationMs(value: unknown): number | undefined {
  if (typeof value !== "string" || value === "") return undefined;
  if (value === "0") return 0;
  const units: Record<string, number> = {
    ns: 0.000001, us: 0.001, "µs": 0.001, "μs": 0.001,
    ms: 1, s: 1_000, m: 60_000, h: 3_600_000,
  };
  const part = /(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)/gy;
  let total = 0;
  let end = 0;
  while (end < value.length) {
    part.lastIndex = end;
    const match = part.exec(value);
    if (match === null) return undefined;
    total += Number(match[1]) * (units[match[2] as string] as number);
    end = part.lastIndex;
  }
  return Number.isFinite(total) ? total : undefined;
}

function cpuSampleIsReady(
  pod: KubernetesObject,
  metrics: KubernetesObject,
  now: number,
  initializationPeriodMs: number,
  initialReadinessDelayMs: number,
): boolean {
  const status = record(pod.status);
  const conditions = Array.isArray(status?.conditions) ? status.conditions : [];
  const ready = conditions.map(record).find((entry) => entry?.type === "Ready");
  const start = timestampMs(status?.startTime);
  if (ready === undefined || start === undefined) return false;
  const transition = timestampMs(ready.lastTransitionTime);
  if (now < start + initializationPeriodMs) {
    if (ready.status === "False" || transition === undefined) return false;
    const sampleTime = timestampMs(metrics.timestamp);
    const window = durationMs(metrics.window);
    return sampleTime !== undefined && window !== undefined && sampleTime >= transition + window;
  }
  return ready.status !== "False" || (transition !== undefined && start + initialReadinessDelayMs <= transition);
}

function containerRequest(container: RecordValue, resourceName: string): bigint | undefined {
  const resources = record(container.resources) ?? {};
  const requests = record(resources.requests) ?? {};
  return parseMetricQuantity(requests[resourceName]);
}

function supportedPodResource(name: string): boolean {
  return name === "cpu" || name === "memory" || name.startsWith("hugepages-");
}

function quantityNanounits(value: unknown): bigint | undefined {
  const ratio = parseQuantityRatio(value);
  return ratio === undefined ? undefined : ceilDiv(ratio.numerator * 1_000_000_000n, ratio.denominator);
}

function podLevelRequest(spec: RecordValue, resourceName: string, requests: RecordValue): bigint | undefined {
  const override = supportedPodResource(resourceName) ? quantityNanounits(requests[resourceName]) : undefined;
  let present = override !== undefined;
  let applicationTotal = 0n;
  for (const container of Array.isArray(spec.containers) ? spec.containers.filter(record) : []) {
    const value = quantityNanounits(record(record(container.resources)?.requests)?.[resourceName]);
    if (value !== undefined) present = true;
    applicationTotal += value ?? 0n;
  }
  let restartableTotal = 0n;
  let peakInitTotal = 0n;
  for (const container of Array.isArray(spec.initContainers) ? spec.initContainers.filter(record) : []) {
    const value = quantityNanounits(record(record(container.resources)?.requests)?.[resourceName]);
    if (value !== undefined) present = true;
    if (container.restartPolicy === "Always") restartableTotal += value ?? 0n;
    const initTotal = restartableTotal + (container.restartPolicy === "Always" ? 0n : value ?? 0n);
    if (initTotal > peakInitTotal) peakInitTotal = initTotal;
  }
  let total = applicationTotal + restartableTotal;
  if (peakInitTotal > total) total = peakInitTotal;
  if (override !== undefined) total = override;
  const overhead = quantityNanounits(record(spec.overhead)?.[resourceName]);
  if (overhead !== undefined) present = true;
  return present ? ceilDiv(total + (overhead ?? 0n), 1_000_000n) : undefined;
}

function podResourceRequest(
  pod: KubernetesObject,
  resourceName: string,
  containerName: string | undefined,
  podLevelResources: boolean,
): bigint | undefined {
  const spec = record(pod.spec) ?? {};
  const requests = record(record(spec.resources)?.requests) ?? {};
  if (podLevelResources && containerName === undefined && Object.keys(requests).some(supportedPodResource)) {
    return podLevelRequest(spec, resourceName, requests);
  }
  const containers = [
    ...(Array.isArray(spec.containers) ? spec.containers.filter(record) : []),
    ...(Array.isArray(spec.initContainers) ? spec.initContainers.filter(record).filter((entry) => entry.restartPolicy === "Always") : []),
  ];
  let total = 0n;
  let found = false;
  for (const container of containers) {
    if (containerName !== undefined && container.name !== containerName) continue;
    const request = containerRequest(container, resourceName);
    if (request === undefined) return undefined;
    total += request;
    found = true;
    if (containerName !== undefined) break;
  }
  return found || containerName === undefined ? total : undefined;
}

function metricUsage(
  metrics: KubernetesObject,
  resourceName: string,
  containerName?: string,
): bigint | undefined {
  const containers = Array.isArray(metrics.containers) ? metrics.containers.filter(record) : [];
  const selected = containerName === undefined
    ? containers
    : containers.filter((container) => container.name === containerName);
  if (selected.length === 0) return undefined;
  let total = 0n;
  for (const container of selected) {
    const usage = record(container.usage) ?? {};
    const quantity = parseMetricQuantity(usage[resourceName]);
    if (quantity === undefined) return undefined;
    total += quantity;
  }
  return total;
}

function ceilDiv(value: bigint, divisor: bigint): bigint {
  if (value <= 0n || divisor <= 0n) return 0n;
  return (value + divisor - 1n) / divisor;
}

function parseMetricQuantity(value: unknown): bigint | undefined {
  const ratio = parseQuantityRatio(value);
  if (ratio === undefined || ratio.denominator <= 0n) return undefined;
  return ceilDiv(ratio.numerator * 1_000n, ratio.denominator);
}

function replicaCount(value: bigint): number {
  return value > BigInt(Number.MAX_SAFE_INTEGER) ? Number.MAX_SAFE_INTEGER : Number(value);
}

function metricQuery(path: string, selectors: Array<[string, string]>): string {
  const query = new URLSearchParams();
  for (const [name, value] of selectors) if (value !== "") query.set(name, value);
  const encoded = query.toString();
  return encoded === "" ? path : path + "?" + encoded;
}

function metricIdentifier(source: RecordValue, name: string): RecordValue {
  const selector = record(source.selector);
  return { name, ...(selector === undefined ? {} : { selector: structuredClone(selector) }) };
}

function condition(
  previous: unknown,
  type: string,
  status: "True" | "False" | "Unknown",
  reason: string,
  message: string,
  generation: number,
  now: string,
): RecordValue {
  const existing = record(previous);
  return {
    type,
    status,
    observedGeneration: generation,
    lastTransitionTime: existing?.status === status && typeof existing.lastTransitionTime === "string"
      ? existing.lastTransitionTime
      : now,
    reason,
    message,
  };
}

function replaceCondition(conditions: unknown, next: RecordValue): RecordValue[] {
  const values = Array.isArray(conditions) ? conditions.map(record).filter((entry): entry is RecordValue => entry !== undefined) : [];
  const index = values.findIndex((entry) => entry.type === next.type);
  if (index < 0) values.push(next);
  else values[index] = next;
  return values;
}

export interface HorizontalPodAutoscalerControllerOptions {
  resyncIntervalMs?: number;
  tolerance?: number;
  downscaleStabilizationWindowMs?: number;
  cpuInitializationPeriodMs?: number;
  initialReadinessDelayMs?: number;
  podLevelResources?: boolean;
  scaleToZero?: boolean;
  configurableTolerance?: boolean;
  onPodMetrics?: (pods: KubernetesObject[]) => Promise<Map<string, KubernetesObject>>;
  onMetricApiRequest?: (group: string, path: string) => Promise<unknown>;
  scaleResourceClient?: ScaleResourceClient;
  onError?: (error: unknown) => void;
}

export class HorizontalPodAutoscalerController {
  private readonly eventRecorder: ControllerEventRecorder;
  private readonly resyncIntervalMs: number;
  private readonly tolerance: QuantityRatio;
  private readonly configurableTolerance: boolean;
  private readonly downscaleStabilizationWindowMs: number;
  private readonly cpuInitializationPeriodMs: number;
  private readonly initialReadinessDelayMs: number;
  private readonly podLevelResources: boolean;
  private readonly scaleToZero: boolean;
  private readonly onPodMetrics: (pods: KubernetesObject[]) => Promise<Map<string, KubernetesObject>>;
  private readonly onMetricApiRequest: (group: string, path: string) => Promise<unknown>;
  private readonly scaleResourceClient: ScaleResourceClient | undefined;
  private readonly onError: (error: unknown) => void;
  private readonly recommendations = new Map<string, MetricRecommendation[]>();
  private readonly scaleUpEvents = new Map<string, ScaleEvent[]>();
  private readonly scaleDownEvents = new Map<string, ScaleEvent[]>();
  private readonly selectors = new AutoscalerSelectorIndex();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: HorizontalPodAutoscalerControllerOptions = {},
  ) {
    this.eventRecorder = new ControllerEventRecorder(store, registry.getByPlural("events", "", "v1"), "horizontal-pod-autoscaler");
    this.resyncIntervalMs = options.resyncIntervalMs ?? 15_000;
    const tolerance = parseQuantityRatio(options.tolerance ?? 0.1);
    if (tolerance === undefined) throw new Error("autoscaler tolerance must be a nonnegative quantity");
    this.tolerance = tolerance;
    this.configurableTolerance = options.configurableTolerance ?? true;
    this.downscaleStabilizationWindowMs = options.downscaleStabilizationWindowMs ?? 300_000;
    this.cpuInitializationPeriodMs = options.cpuInitializationPeriodMs ?? 300_000;
    this.initialReadinessDelayMs = options.initialReadinessDelayMs ?? 30_000;
    this.podLevelResources = options.podLevelResources ?? true;
    this.scaleToZero = options.scaleToZero ?? true;
    this.onPodMetrics = options.onPodMetrics ?? (async () => new Map());
    this.onMetricApiRequest = options.onMetricApiRequest ?? (async (group) => {
      throw new Error("APIService " + group + " is not configured for this metric source");
    });
    this.scaleResourceClient = options.scaleResourceClient;
    this.onError = options.onError ?? ((error) => console.error("HorizontalPodAutoscaler reconciliation failed", error));
  }

  private async recordEvent(autoscaler: KubernetesObject, type: "Normal" | "Warning", reason: string, message: string): Promise<void> {
    try {
      await this.eventRecorder.record(autoscaler, type, reason, message);
    } catch (error) {
      this.onError(error);
    }
  }

  async run(signal: AbortSignal): Promise<void> {
    const autoscalers = this.registry.getByPlural("horizontalpodautoscalers", "autoscaling", "v2");
    if (autoscalers === undefined) return;
    while (!signal.aborted) {
      try {
        const list = await this.store.list(autoscalers);
        const activeKeys = new Set(list.items.map(autoscalerHistoryKey));
        for (const history of [this.recommendations, this.scaleUpEvents, this.scaleDownEvents]) {
          for (const key of history.keys()) if (!activeKeys.has(key)) history.delete(key);
        }
        for (const key of this.selectors.keys()) if (!activeKeys.has(key)) this.selectors.delete(key);
        await this.refreshSelectors(list.items);
        const podSnapshots = new Map<string, Promise<PodSnapshot>>();
        const remaining = new Map<string, number>();
        for (const autoscaler of list.items) {
          const namespace = stringValue(autoscaler.metadata.namespace);
          if (namespace !== undefined) remaining.set(namespace, (remaining.get(namespace) ?? 0) + 1);
        }
        await forEachConcurrently(list.items, concurrentSyncs, async (autoscaler) => {
          if (signal.aborted) return;
          try {
            await this.reconcileOne(autoscalers, autoscaler, podSnapshots);
          } catch (error) {
            this.onError(error);
            await this.recordFailure(autoscalers, autoscaler, error);
          } finally {
            const namespace = stringValue(autoscaler.metadata.namespace);
            if (namespace !== undefined) {
              const count = (remaining.get(namespace) ?? 1) - 1;
              if (count === 0) {
                remaining.delete(namespace);
                podSnapshots.delete(namespace);
              } else {
                remaining.set(namespace, count);
              }
            }
          }
        });
      } catch (error) {
        this.onError(error);
      }
      await waitForAbort(signal, this.resyncIntervalMs);
    }
  }

  private async scaleTarget(reference: RecordValue): Promise<ScaleTarget | undefined> {
    const local = targetResource(this.registry, reference);
    if (local !== undefined) return { kind: local.kind, local };
    const remote = await this.scaleResourceClient?.resolveScaleResource(reference);
    return remote === undefined ? undefined : { kind: remote.kind, remote };
  }

  private async readScaleTarget(target: ScaleTarget, namespace: string, name: string): Promise<KubernetesObject | undefined> {
    if (target.local !== undefined) return this.store.get(target.local, namespace, name);
    if (this.scaleResourceClient === undefined) throw new Error("Aggregated scale client is unavailable");
    return this.scaleResourceClient.getScale(target.remote, namespace, name);
  }

  private async refreshSelectors(autoscalers: KubernetesObject[]): Promise<void> {
    // Register selectors before processing the batch so overlapping HPAs cannot scale
    // the same Pods while the controller is starting.
    await forEachConcurrently(autoscalers, concurrentSyncs, async (autoscaler) => {
      const namespace = stringValue(autoscaler.metadata.namespace);
      const name = stringValue(autoscaler.metadata.name);
      const spec = record(autoscaler.spec) ?? {};
      const reference = record(spec.scaleTargetRef) ?? {};
      const targetName = stringValue(reference.name);
      if (namespace === undefined || name === undefined || targetName === undefined) return;
      try {
        const target = await this.scaleTarget(reference);
        if (target === undefined) return;
        const object = await this.readScaleTarget(target, namespace, targetName);
        if (object === undefined) return;
        const desired = integerValue(pathValue(object, scaleSpecPath(target))) ?? 1;
        const min = spec.minReplicas === undefined ? 1 : integerValue(spec.minReplicas);
        const max = integerValue(spec.maxReplicas);
        if (min === undefined || max === undefined || min < 0 || max < 1 || min > max) return;
        const metrics = Array.isArray(spec.metrics) ? spec.metrics.map(record) : [];
        const hasZeroMetric = metrics.some((metric) => metric?.type === "Object" || metric?.type === "External");
        if (min === 0 && !hasZeroMetric) return;
        const conditions = record(autoscaler.status)?.conditions;
        const scaledToZero = this.scaleToZero && Array.isArray(conditions) &&
          conditions.some((entry) => record(entry)?.type === "ScaledToZero" && record(entry)?.status === "True");
        if ((desired === 0 && !scaledToZero) || desired > max || (desired > 0 && desired < min)) return;
        const selectorText = scaleSelector(target, object);
        if (selectorText === "") return;
        this.selectors.set(autoscalerHistoryKey(autoscaler), {
          namespace, name, selector: parseLabelSelector(selectorText),
        });
      } catch {
        // Reconciliation reports the error for this HPA; retain its last known selector.
      }
    });
  }

  private async podSnapshot(
    resource: ResourceDefinition, namespace: string, snapshots: Map<string, Promise<PodSnapshot>> | undefined,
  ): Promise<PodSnapshot> {
    for (let shared = snapshots?.get(namespace); shared !== undefined; shared = snapshots?.get(namespace)) {
      try {
        return await shared;
      } catch {
        // The autoscaler that started this list reports its failure.
        if (snapshots?.get(namespace) === shared) snapshots.delete(namespace);
      }
    }
    const loading = this.store.list(resource, namespace).then(({ items }) => ({ items, selections: 0 }));
    snapshots?.set(namespace, loading);
    return await loading;
  }

  private async reconcileOne(
    autoscalers: ResourceDefinition,
    autoscaler: KubernetesObject,
    podSnapshots?: Map<string, Promise<PodSnapshot>>,
  ): Promise<void> {
    const namespace = stringValue(autoscaler.metadata.namespace);
    const name = stringValue(autoscaler.metadata.name);
    const spec = record(autoscaler.spec) ?? {};
    const reference = record(spec.scaleTargetRef) ?? {};
    const targetName = stringValue(reference.name);
    if (namespace === undefined || name === undefined || targetName === undefined || targetName === "") {
      throw new Error("HorizontalPodAutoscaler requires metadata.namespace, metadata.name, and spec.scaleTargetRef.name");
    }
    let target: ScaleTarget | undefined;
    let targetObject: KubernetesObject | undefined;
    try {
      target = await this.scaleTarget(reference);
      if (target === undefined) throw new Error("HorizontalPodAutoscaler scaleTargetRef does not identify a registered scale resource");
      targetObject = await this.readScaleTarget(target, namespace, targetName);
    } catch (error) {
      throw new ScaleReadError(error);
    }
    if (targetObject === undefined) {
      throw new ScaleReadError("HorizontalPodAutoscaler scale target " + target.kind + "/" + targetName + " was not found");
    }
    const scalePath = scaleSpecPath(target);
    const statusPath = scaleStatusPath(target);
    const currentDesired = integerValue(pathValue(targetObject, scalePath)) ?? 1;
    const statusReplicas = integerValue(pathValue(targetObject, statusPath)) ?? 0;
    const historyKey = autoscalerHistoryKey(autoscaler);
    if (!this.recommendations.has(historyKey)) {
      this.recommendations.set(historyKey, [{ desiredReplicas: currentDesired, time: Date.now() }]);
    }
    const maxReplicas = integerValue(spec.maxReplicas);
    const minReplicas = spec.minReplicas === undefined ? 1 : integerValue(spec.minReplicas);
    if (maxReplicas === undefined || minReplicas === undefined || maxReplicas < 1 || minReplicas < 0 || minReplicas > maxReplicas) {
      throw new Error("HorizontalPodAutoscaler requires 0 <= minReplicas <= maxReplicas and maxReplicas >= 1");
    }
    const metricSources = Array.isArray(spec.metrics) ? spec.metrics.filter(record) : [];
    const metrics = metricSources.length === 0
      ? [{ type: "Resource", resource: { name: "cpu", target: { type: "Utilization", averageUtilization: 80 } } }]
      : metricSources;
    const hasZeroScaleMetric = metrics.some((metric) => metric.type === "Object" || metric.type === "External");
    if (minReplicas === 0 && !hasZeroScaleMetric) {
      throw new Error("minReplicas: 0 requires an Object or External metric source");
    }
    if (currentDesired === 0) {
      const conditions = record(autoscaler.status)?.conditions;
      const scaledToZero = this.scaleToZero && Array.isArray(conditions) &&
        conditions.some((entry) => record(entry)?.type === "ScaledToZero" && record(entry)?.status === "True");
      if (!scaledToZero || (minReplicas === 0 && !hasZeroScaleMetric)) {
        await this.reconcileZeroReplicas(autoscalers, autoscaler, currentDesired);
        return;
      }
    }
    const bound = currentDesired > maxReplicas ? maxReplicas
      : currentDesired > 0 && currentDesired < minReplicas ? minReplicas : undefined;
    if (bound !== undefined) {
      const reason = currentDesired > maxReplicas
        ? "Current number of replicas above Spec.MaxReplicas"
        : "Current number of replicas below Spec.MinReplicas";
      const oldStatus = record(autoscaler.status) ?? {};
      try {
        await this.updateScaleTarget(target, targetObject, scalePath, bound);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        await this.recordEvent(autoscaler, "Warning", "FailedRescale", "New size: " + bound + "; reason: " + reason + "; error: " + message);
        throw new ScaleUpdateError(error, currentDesired, [], oldStatus.conditions);
      }
      await this.recordEvent(autoscaler, "Normal", "SuccessfulRescale", "New size: " + bound + "; reason: " + reason);
      if (spec.behavior != null) this.recordScaleEvent(historyKey, currentDesired, bound);
      const oldConditions = Array.isArray(oldStatus.conditions) ? oldStatus.conditions : [];
      const generation = integerValue(autoscaler.metadata.generation) ?? 1;
      const now = new Date().toISOString();
      let conditions = replaceCondition(oldConditions, condition(
        oldConditions.find((entry) => record(entry)?.type === "AbleToScale"),
        "AbleToScale", "True", "SucceededRescale", "the autoscaler updated the target scale", generation, now,
      ));
      if (this.scaleToZero) {
        conditions = replaceCondition(conditions, condition(
          oldConditions.find((entry) => record(entry)?.type === "ScaledToZero"),
          "ScaledToZero", "False", "NotScaledToZero", "the autoscaler did not scale the workload to zero", generation, now,
        ));
      } else {
        conditions = conditions.filter((entry) => entry.type !== "ScaledToZero");
      }
      const nextStatus = {
        ...oldStatus, observedGeneration: generation, currentReplicas: currentDesired, desiredReplicas: bound,
        currentMetrics: [], conditions, lastScaleTime: now,
      };
      await this.updateStatus(autoscalers, autoscaler, nextStatus);
      return;
    }
    const selectorText = scaleSelector(target, targetObject);
    if (selectorText === "") {
      throw new MetricUnavailableError("the HPA target's scale is missing a selector", "InvalidSelector", currentDesired, [], "SelectorRequired");
    }
    let selector: ReturnType<typeof parseLabelSelector>;
    try {
      selector = parseLabelSelector(selectorText);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      throw new MetricUnavailableError(
        "couldn't convert selector into a corresponding internal selector object: " + message,
        "InvalidSelector", currentDesired, [], "InvalidSelector",
      );
    }
    this.selectors.set(historyKey, { namespace, name, selector });
    const podsResource = this.registry.getByPlural("pods");
    if (podsResource === undefined) throw new Error("Pod API is not registered");
    const snapshot = await this.podSnapshot(podsResource, namespace, podSnapshots);
    snapshot.selections++;
    const positiveLabels = selector.filter((item) =>
      (item.operator === "equals" || item.operator === "in") && item.values.length === 1);
    let candidates = snapshot.items;
    if (podSnapshots !== undefined && snapshot.selections >= 4 && snapshot.items.length >= 32 && positiveLabels.length > 0) {
      const items = snapshot.items;
      if (snapshot.labels === undefined) {
        snapshot.labels = hasIndexablePodLabels(items) ? new PodLabelIndex(() => items, () => items.length) : null;
        snapshot.labels?.prime(namespace, this.selectors.anchorKeys(namespace));
      }
      if (snapshot.labels !== null) {
        const labels = Object.fromEntries(positiveLabels.map((item) => [item.key, item.values[0]!]));
        candidates = snapshot.labels.matching(namespace, labels);
      }
    }
    const selectedPods = candidates.filter((pod) => matchesLabels(pod, selector));
    const selecting = this.selectors.selecting(namespace, selectedPods);
    if (selecting.length > 1) {
      throw new MetricUnavailableError(
        "pods by selector " + selectorText + " are controlled by more than one HPA (e.g. " + selecting.slice(0, 2).join(", ") + ")",
        "AmbiguousSelector", currentDesired, [], "AmbiguousSelector",
      );
    }
    const usesResourceMetrics = metrics.some((metric) => metric.type === "Resource" || metric.type === "ContainerResource");
    // Callbacks receive independent Pods even when the namespace snapshot is shared.
    const pods = podSnapshots === undefined || !usesResourceMetrics ? selectedPods : selectedPods.map((pod) => structuredClone(pod));
    const resourceMetrics = usesResourceMetrics
      ? await Promise.resolve().then(() => this.onPodMetrics(pods.filter(podShouldCount))).then(
        (values) => ({ values }), (error: unknown) => ({ error }),
      )
      : { values: new Map<string, KubernetesObject>() };
    const tolerances = this.tolerancesForBehavior(spec.behavior);
    const results: MetricResult[] = [];
    const errors: Array<{ type: string; message: string }> = [];
    let winningMetric: RecordValue | undefined;
    let winningRecommendation = -1;
    const calculations = await Promise.all(metrics.map(async (metric) => {
      try {
        if ((metric.type === "Resource" || metric.type === "ContainerResource") && "error" in resourceMetrics) {
          throw resourceMetrics.error;
        }
        return { result: await this.calculateMetric(
          metric, pods, "values" in resourceMetrics ? resourceMetrics.values : new Map(),
          currentDesired, statusReplicas, namespace, selectorText, tolerances,
        ) };
      } catch (error) {
        return { error };
      }
    }));
    for (const [index, calculation] of calculations.entries()) {
      if ("error" in calculation) {
        const type = stringValue(metrics[index]?.type) ?? "Resource";
        const message = calculation.error instanceof Error ? calculation.error.message : String(calculation.error);
        errors.push({
          type, message,
        });
        await this.recordEvent(autoscaler, "Warning", metricFailureReason(type), message);
      } else if (calculation.result !== undefined) {
        results.push(calculation.result);
        if (calculation.result.desiredReplicas > winningRecommendation) {
          winningRecommendation = calculation.result.desiredReplicas;
          winningMetric = metrics[index];
        }
      } else {
        const type = stringValue(metrics[index]?.type) ?? "Resource";
        const message = "the configured metrics provider does not support this metric source";
        errors.push({
          type, message,
        });
        await this.recordEvent(autoscaler, "Warning", "InvalidMetricSourceType", message);
      }
    }
    // Clients pair statuses with spec.metrics by index, so a failed metric keeps an empty slot.
    const currentMetrics = calculations.map((calculation) =>
      "error" in calculation || calculation.result === undefined ? { type: "" } : calculation.result.currentMetric);
    const metricRecommendation = results.length === 0 ? -1 : Math.max(...results.map((result) => result.desiredReplicas));
    if (results.length === 0 || (errors.length > 0 && metricRecommendation < currentDesired)) {
      const firstError = errors[0];
      const message = firstError === undefined ? "no usable metrics are available for this autoscaler"
        : "invalid metrics (" + errors.length + " invalid out of " + metrics.length + "), first error is: " + firstError.message;
      throw new MetricUnavailableError(
        message, metricFailureReason(firstError?.type), currentDesired, currentMetrics,
      );
    }
    const recommendation = metricRecommendation;
    const normalized = this.applyDefaultBehavior(
      autoscaler,
      currentDesired,
      recommendation,
      spec.behavior,
      minReplicas,
      maxReplicas,
    );
    const desiredReplicas = currentDesired === 0 && this.scaleToZero && minReplicas > normalized.replicas
      ? minReplicas : normalized.replicas;
    const now = new Date().toISOString();
    const generation = integerValue(autoscaler.metadata.generation) ?? 1;
    const oldStatus = record(autoscaler.status) ?? {};
    const stabilizationReason = recommendation === normalized.stabilized ? "ReadyForNewScale"
      : recommendation >= currentDesired ? "ScaleUpStabilized" : "ScaleDownStabilized";
    const ableReason = desiredReplicas !== currentDesired ? "SucceededRescale" : stabilizationReason;
    const ableMessage = ableReason === "SucceededRescale" ? "the autoscaler updated the target scale"
      : ableReason === "ScaleUpStabilized" ? "recent recommendations are holding the scale increase"
        : ableReason === "ScaleDownStabilized" ? "recent recommendations are holding the scale decrease"
          : "the recommendation is ready for scaling";
    let conditions = replaceCondition(oldStatus.conditions, condition(
      Array.isArray(oldStatus.conditions) ? oldStatus.conditions.find((entry) => record(entry)?.type === "AbleToScale") : undefined,
      "AbleToScale", "True", ableReason, ableMessage, generation, now,
    ));
    conditions = replaceCondition(conditions, condition(
      Array.isArray(oldStatus.conditions) ? oldStatus.conditions.find((entry) => record(entry)?.type === "ScalingActive") : undefined,
      "ScalingActive", "True", "ValidMetricFound",
      errors.length === 0
        ? "the autoscaler computed a replica count from the configured metrics"
        : "the autoscaler used available metrics; " + errors.map((error) => error.message).join("; "),
      generation, now,
    ));
    const limited = normalized.replicas !== normalized.stabilized;
    const limitedReason = normalized.limitReason;
    const limitedMessage = limitedReason === "TooFewReplicas"
      ? "the replica recommendation is below minReplicas"
      : limitedReason === "TooManyReplicas"
        ? "the replica recommendation is above maxReplicas"
        : limitedReason === "ScaleUpLimit"
            ? "the configured scale-up policy is limiting the replica increase"
            : limitedReason === "ScaleDownLimit"
              ? "the configured scale-down policy is limiting the replica decrease"
            : "the replica recommendation is within the configured bounds";
    conditions = replaceCondition(conditions, condition(
      Array.isArray(oldStatus.conditions) ? oldStatus.conditions.find((entry) => record(entry)?.type === "ScalingLimited") : undefined,
      "ScalingLimited", limited ? "True" : "False", limitedReason, limitedMessage,
      generation, now,
    ));
    if (desiredReplicas !== currentDesired) {
      const reason = recommendation > currentDesired ? metricDescription(winningMetric) + " above target"
        : recommendation < currentDesired ? "All metrics below target"
          : "Current number of replicas below Spec.MinReplicas";
      try {
        await this.updateScaleTarget(target, targetObject, scalePath, desiredReplicas);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        await this.recordEvent(autoscaler, "Warning", "FailedRescale", "New size: " + desiredReplicas + "; reason: " + reason + "; error: " + message);
        throw new ScaleUpdateError(error, currentDesired, currentMetrics, conditions);
      }
      await this.recordEvent(autoscaler, "Normal", "SuccessfulRescale", "New size: " + desiredReplicas + "; reason: " + reason);
      if (spec.behavior != null) this.recordScaleEvent(historyKey, currentDesired, desiredReplicas);
      if (this.scaleToZero) {
        const scaledToZero = currentDesired > 0 && desiredReplicas === 0 && minReplicas === 0 && hasZeroScaleMetric;
        conditions = replaceCondition(conditions, condition(
          Array.isArray(oldStatus.conditions) ? oldStatus.conditions.find((entry) => record(entry)?.type === "ScaledToZero") : undefined,
          "ScaledToZero", scaledToZero ? "True" : "False", scaledToZero ? "ScaledToZero" : "NotScaledToZero",
          scaledToZero ? "the autoscaler scaled the workload to zero" : "the autoscaler did not scale the workload to zero", generation, now,
        ));
      } else {
        conditions = conditions.filter((entry) => record(entry)?.type !== "ScaledToZero");
      }
    }
    const nextStatus: RecordValue = {
      ...oldStatus,
      observedGeneration: generation,
      currentReplicas: currentDesired,
      desiredReplicas,
      currentMetrics,
      conditions,
      ...(currentDesired === desiredReplicas ? {} : { lastScaleTime: now }),
    };
    if (currentDesired === desiredReplicas && typeof oldStatus.lastScaleTime === "string") {
      nextStatus.lastScaleTime = oldStatus.lastScaleTime;
    }
    await this.updateStatus(autoscalers, autoscaler, nextStatus);
  }

  private async updateStatus(
    resource: ResourceDefinition,
    autoscaler: KubernetesObject,
    status: RecordValue,
  ): Promise<void> {
    if (isDeepStrictEqual(autoscaler.status, status)) return;
    const updated = structuredClone(autoscaler);
    updated.status = status;
    try {
      await this.store.update(resource, updated, autoscaler.metadata.resourceVersion, { subresource: "status" });
    } catch (error) {
      this.onError(error);
      await this.recordEvent(autoscaler, "Warning", "FailedUpdateStatus", error instanceof Error ? error.message : String(error));
    }
  }

  private async updateScaleTarget(
    target: ScaleTarget,
    object: KubernetesObject,
    scalePath: string,
    replicas: number,
  ): Promise<void> {
    const name = stringValue(object.metadata.name);
    const namespace = stringValue(object.metadata.namespace);
    let latest = object;
    for (let attempt = 0; ; attempt += 1) {
      const updated = structuredClone(latest);
      setPathValue(updated, scalePath, replicas);
      if (target.local !== undefined && pathValue(latest, scalePath) !== replicas) {
        updated.metadata.generation = (integerValue(latest.metadata.generation) ?? 1) + 1;
      }
      try {
        if (target.local !== undefined) {
          await this.store.update(target.local, updated, latest.metadata.resourceVersion, { subresource: "scale" });
        } else {
          if (this.scaleResourceClient === undefined || name === undefined || namespace === undefined) {
            throw new Error("Aggregated scale target requires a name and namespace");
          }
          await this.scaleResourceClient.updateScale(target.remote, namespace, name, updated);
        }
        return;
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict" || attempt >= 4 || name === undefined || namespace === undefined) throw error;
        try {
          latest = await this.readScaleTarget(target, namespace, name) ?? latest;
        } catch (readError) {
          this.onError(readError);
        }
        await new Promise<void>((resolve) => setTimeout(resolve, 10 + Math.random()));
      }
    }
  }

  private async calculateMetric(
    metric: RecordValue,
    pods: KubernetesObject[],
    podMetrics: Map<string, KubernetesObject>,
    currentReplicas: number,
    statusReplicas: number,
    namespace: string,
    selectorText: string,
    tolerances: MetricTolerances,
  ): Promise<MetricResult | undefined> {
    const type = stringValue(metric.type);
    if (type === "Pods") return this.calculatePodsMetric(metric, pods, currentReplicas, namespace, selectorText, tolerances);
    if (type === "Object") return this.calculateObjectMetric(metric, pods, currentReplicas, statusReplicas, namespace, tolerances);
    if (type === "External") return this.calculateExternalMetric(metric, pods, currentReplicas, statusReplicas, namespace, tolerances);
    const containerResource = type === "ContainerResource" ? record(metric.containerResource) : undefined;
    const resource = type === "Resource" ? record(metric.resource) : containerResource;
    if (resource === undefined) return undefined;
    const resourceName = stringValue(resource.name);
    const target = record(resource.target);
    const targetType = target?.averageValue != null ? "AverageValue" : target?.averageUtilization != null ? "Utilization" : undefined;
    if (resourceName === undefined || target === undefined || targetType === undefined) {
      throw new Error("resource metric source requires name and target");
    }
    const containerName = containerResource === undefined ? undefined : stringValue(containerResource.container);
    if (containerResource !== undefined && (containerName === undefined || containerName === "")) {
      throw new Error("container resource metric requires a container name");
    }
    if (pods.length === 0) throw new Error("no Pods match the scale target selector");

    const measured: Array<{ pod: KubernetesObject; usage: bigint }> = [];
    const missing: KubernetesObject[] = [];
    const unready: KubernetesObject[] = [];
    const now = Date.now();
    for (const pod of pods) {
      if (!podShouldCount(pod)) continue;
      if (record(pod.status)?.phase === "Pending") {
        unready.push(pod);
        continue;
      }
      const podNamespace = stringValue(pod.metadata.namespace) ?? "";
      const name = stringValue(pod.metadata.name) ?? "";
      const metrics = podMetrics.get(podNamespace + "/" + name);
      const usage = metrics === undefined ? undefined : metricUsage(metrics, resourceName, containerName);
      if (metrics === undefined || usage === undefined) {
        missing.push(pod);
        continue;
      }
      if (resourceName === "cpu" && !cpuSampleIsReady(
        pod, metrics, now, this.cpuInitializationPeriodMs, this.initialReadinessDelayMs,
      )) {
        unready.push(pod);
        continue;
      }
      measured.push({ pod, usage });
    }
    if (measured.length === 0) throw new Error("resource metrics are unavailable for matching Pods");

    const requests = new Map<KubernetesObject, bigint>();
    let targetValue: bigint;
    if (targetType === "Utilization") {
      const targetUtilization = integerValue(target.averageUtilization);
      if (targetUtilization === undefined || targetUtilization <= 0) {
        throw new Error("resource utilization target requires a positive averageUtilization");
      }
      targetValue = BigInt(targetUtilization);
      for (const pod of pods.filter(podShouldCount)) {
        const request = podResourceRequest(pod, resourceName, containerName, this.podLevelResources);
        if (request === undefined) {
          throw new Error("missing " + resourceName + " request in Pod " + (stringValue(pod.metadata.name) ?? ""));
        }
        requests.set(pod, request);
      }
    } else if (targetType === "AverageValue") {
      const value = parseMetricQuantity(target.averageValue);
      if (value === undefined || value <= 0n) throw new Error("resource averageValue target must be a positive quantity");
      targetValue = value;
    } else {
      throw new Error("resource metrics support Utilization and AverageValue targets");
    }

    const totalUsage = measured.reduce((total, entry) => total + entry.usage, 0n);
    const averageUsage = totalUsage / BigInt(measured.length);
    let totalRequests = measured.reduce((total, entry) => total + (requests.get(entry.pod) ?? 0n), 0n);
    if (targetType === "Utilization" && totalRequests === 0n) {
      throw new Error("resource utilization requires matching " + resourceName + " requests");
    }
    const averageUtilization = targetType === "Utilization" ? totalUsage * 100n / totalRequests : undefined;
    const initial = averageUtilization ?? averageUsage;
    const scaleUpWithUnready = unready.length > 0 && initial > targetValue;
    let effectiveUsage = totalUsage;
    let metricPodCount = measured.length;
    if (initial !== targetValue) {
      for (const pod of missing) {
        const request = requests.get(pod) ?? 0n;
        if (initial < targetValue) {
          effectiveUsage += targetType === "Utilization"
            ? request * (targetValue > 100n ? targetValue : 100n) / 100n
            : targetValue;
        }
        totalRequests += request;
        metricPodCount += 1;
      }
    }
    if (scaleUpWithUnready) {
      for (const pod of unready) totalRequests += requests.get(pod) ?? 0n;
      metricPodCount += unready.length;
    }
    const adjusted = targetType === "Utilization"
      ? effectiveUsage * 100n / totalRequests
      : effectiveUsage / BigInt(metricPodCount);
    const calculated = ceilDiv(BigInt(metricPodCount) * adjusted, targetValue);
    const directionChanged = (initial < targetValue && adjusted > targetValue) ||
      (initial > targetValue && adjusted < targetValue);
    const adjustedDirectionChanged = (scaleUpWithUnready || missing.length > 0) &&
      ((adjusted < targetValue && calculated > BigInt(currentReplicas)) ||
        (adjusted > targetValue && calculated < BigInt(currentReplicas)));
    const desiredReplicas = this.ratioWithinTolerance(adjusted, targetValue, tolerances) || directionChanged || adjustedDirectionChanged
      ? currentReplicas
      : replicaCount(calculated);
    const current: RecordValue = {
      averageValue: milliQuantityString(averageUsage, resourceName === "memory" ? "BinarySI" : "DecimalSI"),
      ...(averageUtilization === undefined ? {} : { averageUtilization: Number(averageUtilization) }),
    };
    const statusSource: RecordValue = type === "ContainerResource"
      ? { name: resourceName, container: containerName, current }
      : { name: resourceName, current };
    return {
      desiredReplicas,
      currentMetric: type === "ContainerResource"
        ? { type, containerResource: statusSource }
        : { type, resource: statusSource },
    };
  }

  private tolerancesForBehavior(value: unknown): MetricTolerances {
    const behavior = record(value) ?? {};
    const forDirection = (direction: "scaleUp" | "scaleDown"): QuantityRatio => {
      const configured = record(behavior[direction])?.tolerance;
      if (!this.configurableTolerance || configured == null) return this.tolerance;
      const tolerance = parseQuantityRatio(configured);
      if (tolerance === undefined) throw new Error("HorizontalPodAutoscaler " + direction + " tolerance must be nonnegative");
      return tolerance;
    };
    return { up: forDirection("scaleUp"), down: forDirection("scaleDown") };
  }

  private ratioWithinTolerance(numerator: bigint, denominator: bigint, tolerances: MetricTolerances): boolean {
    if (denominator <= 0n) return false;
    const tolerance = numerator >= denominator ? tolerances.up : tolerances.down;
    const difference = numerator >= denominator ? numerator - denominator : denominator - numerator;
    return difference * tolerance.denominator <= denominator * tolerance.numerator;
  }

  private valueMetricRecommendation(currentReplicas: number, usage: bigint, target: bigint, pods: KubernetesObject[], tolerances: MetricTolerances): number {
    if (currentReplicas === 0) return replicaCount(ceilDiv(usage, target));
    if (this.ratioWithinTolerance(usage, target, tolerances)) return currentReplicas;
    if (pods.length === 0) throw new Error("no Pods match the scale target selector");
    const ready = pods.filter(podIsRunningAndReady).length;
    return replicaCount(ceilDiv(usage * BigInt(ready), target));
  }

  private averageMetricRecommendation(statusReplicas: number, usage: bigint, target: bigint, tolerances: MetricTolerances): number {
    if (statusReplicas === 0) return replicaCount(ceilDiv(usage, target));
    return this.ratioWithinTolerance(usage, target * BigInt(statusReplicas), tolerances)
      ? statusReplicas : replicaCount(ceilDiv(usage, target));
  }

  private customMetricPath(
    namespace: string,
    resourcePath: string,
    metric: RecordValue,
    podSelector?: string,
  ): string {
    const metricSelector = labelsSelectorText(record(metric.selector));
    return metricQuery(
      "/namespaces/" + encodeURIComponent(namespace) + "/" + resourcePath,
      [
        ["labelSelector", podSelector ?? ""],
        ["metricLabelSelector", metricSelector],
      ],
    );
  }

  private async calculatePodsMetric(
    source: RecordValue,
    pods: KubernetesObject[],
    currentReplicas: number,
    namespace: string,
    selectorText: string,
    tolerances: MetricTolerances,
  ): Promise<MetricResult> {
    const podsSource = record(source.pods) ?? {};
    const metric = record(podsSource.metric) ?? {};
    const name = stringValue(metric.name);
    const target = record(podsSource.target) ?? {};
    if (name === undefined || name === "" || target.averageValue == null) {
      throw new Error("Pods metric source requires a metric name and AverageValue target");
    }
    if (pods.length === 0) throw new Error("no Pods match the scale target selector");
    const path = this.customMetricPath(
      namespace,
      "pods/*/" + encodeURIComponent(name),
      metric,
      selectorText,
    );
    const response = record(await this.onMetricApiRequest("custom.metrics.k8s.io", path));
    const items = Array.isArray(response?.items) ? response.items.map(record).filter((item): item is RecordValue => item !== undefined) : [];
    const valuesByPod = new Map<string, bigint>();
    for (const item of items) {
      const describedObject = record(item.describedObject);
      const podName = stringValue(describedObject?.name);
      const value = parseMetricQuantity(item.value);
      if (podName === undefined || value === undefined) throw new Error("custom metrics API returned a Pod metric without a valid name or quantity");
      valuesByPod.set(podName, value);
    }

    const values: bigint[] = [];
    let missingMetrics = 0;
    let pendingPods = 0;
    for (const pod of pods) {
      if (!podShouldCount(pod)) continue;
      if (record(pod.status)?.phase === "Pending") {
        pendingPods += 1;
        continue;
      }
      const podName = stringValue(pod.metadata.name) ?? "";
      const value = valuesByPod.get(podName);
      if (value !== undefined) values.push(value);
      else missingMetrics += 1;
    }
    if (values.length === 0) throw new Error("custom metrics API returned no values for matching Pods");
    const targetValue = parseMetricQuantity(target.averageValue);
    if (targetValue === undefined || targetValue <= 0n) throw new Error("Pods averageValue target must be a positive quantity");
    const total = values.reduce((sum, value) => sum + value, 0n);
    let effectiveTotal = total;
    let effectivePods = values.length;
    const initial = total / BigInt(values.length);
    const scaleUpWithUnready = pendingPods > 0 && initial > targetValue;
    if (initial < targetValue) {
      effectiveTotal += targetValue * BigInt(missingMetrics);
      effectivePods += missingMetrics;
    } else if (initial > targetValue) {
      effectivePods += missingMetrics;
    }
    if (scaleUpWithUnready) effectivePods += pendingPods;
    const adjusted = effectiveTotal / BigInt(effectivePods);
    const calculated = ceilDiv(adjusted * BigInt(effectivePods), targetValue);
    const directionChanged = (initial > targetValue && adjusted < targetValue) ||
      (initial < targetValue && adjusted > targetValue);
    const replicaDirectionChanged = (scaleUpWithUnready || missingMetrics > 0) &&
      ((adjusted < targetValue && calculated > BigInt(currentReplicas)) ||
        (adjusted > targetValue && calculated < BigInt(currentReplicas)));
    const desired = this.ratioWithinTolerance(adjusted, targetValue, tolerances) || directionChanged || replicaDirectionChanged
      ? currentReplicas
      : replicaCount(calculated);
    return {
      desiredReplicas: desired,
      currentMetric: {
        type: "Pods",
        pods: {
          metric: metricIdentifier(metric, name),
          current: { averageValue: milliQuantityString(initial) },
        },
      },
    };
  }

  private async calculateObjectMetric(
    source: RecordValue,
    pods: KubernetesObject[],
    currentReplicas: number,
    statusReplicas: number,
    namespace: string,
    tolerances: MetricTolerances,
  ): Promise<MetricResult> {
    const objectSource = record(source.object) ?? {};
    const metric = record(objectSource.metric) ?? {};
    const name = stringValue(metric.name);
    const target = record(objectSource.target) ?? {};
    const targetType = stringValue(target.type);
    const describedObject = record(objectSource.describedObject) ?? {};
    const objectName = stringValue(describedObject.name);
    const kind = stringValue(describedObject.kind);
    if (name === undefined || name === "" || objectName === undefined || kind === undefined) {
      throw new Error("Object metric source requires a metric name and described object");
    }
    if (targetType !== "Value" && targetType !== "AverageValue") {
      throw new Error("Object metrics support Value and AverageValue targets");
    }
    let resourcePath: string;
    const apiVersion = stringValue(describedObject.apiVersion) ?? "";
    if (kind === "Namespace" && !apiVersion.includes("/")) {
      resourcePath = "metrics/" + encodeURIComponent(name);
    } else {
      const resource = objectMetricResource(this.registry, describedObject) ??
        await this.scaleResourceClient?.resolveMetricResource(describedObject);
      if (resource === undefined) throw new Error("Object metric describedObject does not identify a registered API resource");
      const groupResource = resource.plural + (resource.group === "" ? "" : "." + resource.group);
      resourcePath = groupResource + "/" + encodeURIComponent(objectName) + "/" + encodeURIComponent(name);
    }
    const path = this.customMetricPath(namespace, resourcePath, metric);
    const response = record(await this.onMetricApiRequest("custom.metrics.k8s.io", path));
    const items = Array.isArray(response?.items) ? response.items : response?.value !== undefined ? [response] : [];
    if (items.length !== 1) throw new Error("custom metrics API must return exactly one Object metric");
    const usage = parseMetricQuantity(record(items[0])?.value);
    if (usage === undefined) throw new Error("custom metrics API returned an Object metric without a valid quantity");
    const targetValue = parseMetricQuantity(targetType === "Value" ? target.value : target.averageValue);
    if (targetValue === undefined || targetValue <= 0n) throw new Error("Object metric target must be a positive quantity");

    const desiredReplicas = targetType === "Value"
      ? this.valueMetricRecommendation(currentReplicas, usage, targetValue, pods, tolerances)
      : this.averageMetricRecommendation(statusReplicas, usage, targetValue, tolerances);
    const current = targetType === "Value"
      ? { value: milliQuantityString(usage) }
      : { averageValue: milliQuantityString(ceilDiv(usage, BigInt(Math.max(1, statusReplicas)))) };
    return {
      desiredReplicas,
      currentMetric: {
        type: "Object",
        object: {
          metric: metricIdentifier(metric, name),
          describedObject: structuredClone(describedObject),
          current,
        },
      },
    };
  }

  private async calculateExternalMetric(
    source: RecordValue,
    pods: KubernetesObject[],
    currentReplicas: number,
    statusReplicas: number,
    namespace: string,
    tolerances: MetricTolerances,
  ): Promise<MetricResult> {
    const externalSource = record(source.external) ?? {};
    const metric = record(externalSource.metric) ?? {};
    const name = stringValue(metric.name);
    const target = record(externalSource.target) ?? {};
    const targetType = target.averageValue != null ? "AverageValue" : target.value != null ? "Value" : undefined;
    if (name === undefined || name === "" || (targetType !== "Value" && targetType !== "AverageValue")) {
      throw new Error("External metric source requires a metric name and Value or AverageValue target");
    }
    const metricSelector = labelsSelectorText(record(metric.selector));
    const path = metricQuery(
      "/namespaces/" + encodeURIComponent(namespace) + "/" + encodeURIComponent(name),
      [["labelSelector", metricSelector]],
    );
    const response = record(await this.onMetricApiRequest("external.metrics.k8s.io", path));
    const items = Array.isArray(response?.items) ? response.items.map(record).filter((item): item is RecordValue => item !== undefined) : [];
    if (items.length === 0) throw new Error("external metrics API returned no values for " + name);
    const values = items.map((item) => parseMetricQuantity(item.value));
    if (values.some((value) => value === undefined)) throw new Error("external metrics API returned an invalid quantity for " + name);
    const total = (values as bigint[]).reduce((sum, value) => sum + value, 0n);
    const targetValue = parseMetricQuantity(targetType === "Value" ? target.value : target.averageValue);
    if (targetValue === undefined || targetValue <= 0n) throw new Error("External metric target must be a positive quantity");

    const desiredReplicas = targetType === "Value"
      ? this.valueMetricRecommendation(currentReplicas, total, targetValue, pods, tolerances)
      : this.averageMetricRecommendation(statusReplicas, total, targetValue, tolerances);
    const current = targetType === "Value"
      ? { value: milliQuantityString(total) }
      : { averageValue: milliQuantityString(ceilDiv(total, BigInt(Math.max(1, statusReplicas)))) };
    return {
      desiredReplicas,
      currentMetric: {
        type: "External",
        external: { metric: metricIdentifier(metric, name), current },
      },
    };
  }

  private async reconcileZeroReplicas(
    autoscalers: ResourceDefinition,
    autoscaler: KubernetesObject,
    currentReplicas: number,
  ): Promise<void> {
    const oldStatus = record(autoscaler.status) ?? {};
    const oldConditions = Array.isArray(oldStatus.conditions) ? oldStatus.conditions : [];
    const generation = integerValue(autoscaler.metadata.generation) ?? 1;
    const now = new Date().toISOString();
    let conditions = replaceCondition(oldConditions, condition(
      oldConditions.find((entry) => record(entry)?.type === "AbleToScale"),
      "AbleToScale", "True", "SucceededGetScale", "the scale target was read successfully", generation, now,
    ));
    conditions = replaceCondition(conditions, condition(
      oldConditions.find((entry) => record(entry)?.type === "ScalingActive"),
      "ScalingActive", "False", "ScalingDisabled", "scaling is paused while the target desired replica count is zero", generation, now,
    ));
    if (!this.scaleToZero) conditions = conditions.filter((entry) => record(entry)?.type !== "ScaledToZero");
    const nextStatus: RecordValue = {
      ...oldStatus,
      observedGeneration: generation,
      currentReplicas,
      desiredReplicas: 0,
      currentMetrics: [],
      conditions,
    };
    await this.updateStatus(autoscalers, autoscaler, nextStatus);
  }

  private applyDefaultBehavior(
    autoscaler: KubernetesObject,
    currentReplicas: number,
    recommendation: number,
    behaviorValue: unknown,
    minReplicas: number,
    maxReplicas: number,
  ): NormalizedScale {
    const key = autoscalerHistoryKey(autoscaler);
    const configured = behaviorValue !== undefined && behaviorValue !== null;
    const behavior = record(behaviorValue) ?? {};
    const scaleUp = record(behavior.scaleUp) ?? {};
    const scaleDown = record(behavior.scaleDown) ?? {};
    const upWindow = (integerValue(scaleUp.stabilizationWindowSeconds) ?? 0) * 1_000;
    const downWindow = configured && integerValue(scaleDown.stabilizationWindowSeconds) !== undefined
      ? (integerValue(scaleDown.stabilizationWindowSeconds) as number) * 1_000
      : this.downscaleStabilizationWindowMs;
    const now = Date.now();
    const history = this.recommendations.get(key) ?? [];
    let expiredIndex = -1;
    let stabilizedRecommendation = recommendation;
    let upRecommendation = recommendation;
    let downRecommendation = recommendation;
    for (const [index, entry] of history.entries()) {
      const age = now - entry.time;
      if (age >= Math.max(configured ? upWindow : 0, downWindow)) expiredIndex = index;
      if (!configured) {
        if (age < downWindow) stabilizedRecommendation = Math.max(stabilizedRecommendation, entry.desiredReplicas);
      } else {
        if (age < upWindow) upRecommendation = Math.min(upRecommendation, entry.desiredReplicas);
        if (age < downWindow) downRecommendation = Math.max(downRecommendation, entry.desiredReplicas);
      }
    }
    if (configured) stabilizedRecommendation = Math.min(downRecommendation, Math.max(currentReplicas, upRecommendation));
    const sample = { desiredReplicas: recommendation, time: now };
    if (expiredIndex < 0) history.push(sample);
    else history[expiredIndex] = sample;
    this.recommendations.set(key, history);

    const result = (replicas: number, limitReason = "DesiredWithinRange"): NormalizedScale =>
      ({ replicas, stabilized: stabilizedRecommendation, limitReason });
    if (!configured) {
      const scaleUpLimit = Math.max(currentReplicas * 2, 4);
      if (stabilizedRecommendation < minReplicas) return result(minReplicas, "TooFewReplicas");
      if (stabilizedRecommendation > Math.min(maxReplicas, scaleUpLimit)) {
        return result(Math.min(maxReplicas, scaleUpLimit), maxReplicas > scaleUpLimit ? "ScaleUpLimit" : "TooManyReplicas");
      }
      return result(stabilizedRecommendation);
    }
    if (stabilizedRecommendation > currentReplicas) {
      const rules = scaleUp;
      const policies = rules.selectPolicy === "Disabled" ? [] : this.scalingPolicies(rules, "up");
      const events = this.scaleUpEvents.get(key) ?? [];
      const downEvents = this.scaleDownEvents.get(key) ?? [];
      const allowedCounts = policies.map((policy) => {
        const periodMs = policy.periodSeconds * 1_000;
        const added = this.sumEvents(events, now - periodMs);
        const removed = this.sumEvents(downEvents, now - periodMs);
        const periodStartReplicas = currentReplicas - added + removed;
        return policy.type === "Pods"
          ? periodStartReplicas + policy.value
          : Math.ceil(periodStartReplicas * (1 + policy.value / 100));
      });
      const policyLimit = rules.selectPolicy === "Disabled" ? currentReplicas
        : rules.selectPolicy === "Min" ? Math.min(...allowedCounts) : Math.max(...allowedCounts);
      const scaleUpLimit = Math.max(currentReplicas, policyLimit);
      const limit = Math.min(maxReplicas, scaleUpLimit);
      return stabilizedRecommendation > limit
        ? result(limit, maxReplicas > scaleUpLimit ? "ScaleUpLimit" : "TooManyReplicas")
        : result(stabilizedRecommendation);
    }
    if (stabilizedRecommendation < currentReplicas) {
      const rules = scaleDown;
      const policies = rules.selectPolicy === "Disabled" ? [] : this.scalingPolicies(rules, "down");
      const events = this.scaleDownEvents.get(key) ?? [];
      const upEvents = this.scaleUpEvents.get(key) ?? [];
      const allowedCounts = policies.map((policy) => {
        const periodMs = policy.periodSeconds * 1_000;
        const added = this.sumEvents(upEvents, now - periodMs);
        const removed = this.sumEvents(events, now - periodMs);
        const periodStartReplicas = currentReplicas - added + removed;
        return policy.type === "Pods"
          ? periodStartReplicas - policy.value
          : Math.trunc(periodStartReplicas * (1 - policy.value / 100));
      });
      const policyLimit = rules.selectPolicy === "Disabled" ? currentReplicas
        : rules.selectPolicy === "Min" ? Math.max(...allowedCounts) : Math.min(...allowedCounts);
      const scaleDownLimit = Math.min(currentReplicas, policyLimit);
      const limit = Math.max(minReplicas, scaleDownLimit);
      return stabilizedRecommendation < limit
        ? result(limit, minReplicas < scaleDownLimit ? "ScaleDownLimit" : "TooFewReplicas")
        : result(stabilizedRecommendation);
    }
    return result(stabilizedRecommendation);
  }

  private scalingPolicies(
    rules: RecordValue,
    direction: "up" | "down",
  ): Array<{ type: "Pods" | "Percent"; value: number; periodSeconds: number }> {
    const configured = Array.isArray(rules.policies) ? rules.policies.map(record).filter((entry): entry is RecordValue => entry !== undefined) : [];
    const policies: RecordValue[] = configured.length > 0
      ? configured
      : direction === "up"
        ? [
            { type: "Percent", value: 100, periodSeconds: 15 },
            { type: "Pods", value: 4, periodSeconds: 15 },
          ]
        : [{ type: "Percent", value: 100, periodSeconds: 15 }];
    const parsed = policies.map((policy) => {
      const type = stringValue(policy.type);
      const value = integerValue(policy.value);
      const periodSeconds = integerValue(policy.periodSeconds);
      if ((type !== "Pods" && type !== "Percent") || value === undefined || value < 0 || periodSeconds === undefined || periodSeconds < 1) {
        throw new Error("HorizontalPodAutoscaler behavior policies require a Pods or Percent type, non-negative value, and positive periodSeconds");
      }
      return { type: type as "Pods" | "Percent", value, periodSeconds };
    });
    if (rules.selectPolicy !== undefined && !["Max", "Min", "Disabled"].includes(String(rules.selectPolicy))) {
      throw new Error("HorizontalPodAutoscaler behavior selectPolicy must be Max, Min, or Disabled");
    }
    return parsed;
  }

  private sumEvents(events: ScaleEvent[], cutoff: number): number {
    return events.reduce((total, event) => event.time >= cutoff ? total + event.change : total, 0);
  }

  private recordScaleEvent(key: string, previous: number, next: number): void {
    const now = Date.now();
    const cutoff = now - 1_800_000;
    const target = next > previous ? this.scaleUpEvents : this.scaleDownEvents;
    const events = (target.get(key) ?? []).filter((event) => event.time >= cutoff);
    events.push({ change: Math.abs(next - previous), time: now });
    target.set(key, events);
  }

  private async recordFailure(autoscalers: ResourceDefinition, autoscaler: KubernetesObject, error: unknown): Promise<void> {
    const namespace = stringValue(autoscaler.metadata.namespace);
    const name = stringValue(autoscaler.metadata.name);
    if (namespace === undefined || name === undefined) return;
    const existing = record(autoscaler.status) ?? {};
    const now = new Date().toISOString();
    const generation = integerValue(autoscaler.metadata.generation) ?? 1;
    const message = error instanceof Error ? error.message : String(error);
    const metricsUnavailable = error instanceof MetricUnavailableError;
    const scaleUpdateFailed = error instanceof ScaleUpdateError;
    if (metricsUnavailable && error.selectorEventReason !== undefined) {
      await this.recordEvent(
        autoscaler, "Warning", error.selectorEventReason,
        error.selectorEventReason === "SelectorRequired" ? "selector is required" : message,
      );
    }
    if (error instanceof ScaleReadError) await this.recordEvent(autoscaler, "Warning", "FailedGetScale", message);
    let conditions = replaceCondition(scaleUpdateFailed ? error.conditions : existing.conditions, condition(
      Array.isArray(existing.conditions) ? existing.conditions.find((entry) => record(entry)?.type === "AbleToScale") : undefined,
      "AbleToScale", metricsUnavailable ? "True" : "False",
      metricsUnavailable ? "SucceededGetScale" : scaleUpdateFailed ? "FailedUpdateScale" : "FailedGetScale",
      metricsUnavailable ? "the scale target was read successfully" : message,
      generation, now,
    ));
    if (metricsUnavailable) {
      conditions = replaceCondition(conditions, condition(
        Array.isArray(existing.conditions) ? existing.conditions.find((entry) => record(entry)?.type === "ScalingActive") : undefined,
        "ScalingActive", "False", error.metricFailureReason, message, generation, now,
      ));
    }
    const nextStatus: RecordValue = metricsUnavailable || scaleUpdateFailed ? {
      ...existing,
      observedGeneration: generation,
      currentReplicas: error.currentReplicas,
      desiredReplicas: integerValue(existing.desiredReplicas) ?? 0,
      currentMetrics: error.currentMetrics,
      conditions,
    } : { ...existing, conditions };
    await this.updateStatus(autoscalers, autoscaler, nextStatus);
    if (metricsUnavailable) await this.recordEvent(autoscaler, "Warning", "FailedComputeMetricsReplicas", message);
  }
}
