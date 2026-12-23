import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { StoreChange, ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { PodLabelIndex } from "./pod-label-index.js";
import { ObjectReconciler } from "./reconcile-each.js";

type RecordValue = Record<string, unknown>;
type ControllerScale = { key: string; replicas: number };
type ControllerScaleCache = Map<string, Promise<ControllerScale | undefined>>;

const disruptionDeletionTimeoutMs = 2 * 60 * 1_000;
const workloadGroups = new Set(["apps", "extensions"]);

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function objectGeneration(object: KubernetesObject): number {
  const generation = object.metadata.generation;
  return typeof generation === "number" && Number.isSafeInteger(generation) ? generation : 1;
}

function conditionIsTrue(pod: KubernetesObject, type: string): boolean {
  const conditions = record(pod.status)?.conditions;
  return Array.isArray(conditions) && conditions.some((rawCondition) => {
    const condition = record(rawCondition);
    return condition?.type === type && condition.status === "True";
  });
}

function podIsTerminal(pod: KubernetesObject): boolean {
  const phase = stringValue(record(pod.status)?.phase);
  return phase === "Succeeded" || phase === "Failed";
}

function hasStaleDisruptionTarget(pod: KubernetesObject, now: number): boolean {
  const conditions = record(pod.status)?.conditions;
  if (!Array.isArray(conditions) || pod.metadata.deletionTimestamp !== undefined || podIsTerminal(pod)) return false;
  const current = record(conditions.find((entry) => record(entry)?.type === "DisruptionTarget"));
  if (current?.status !== "True" || current.reason === "TerminationByKubelet") return false;
  const transitionTime = typeof current.lastTransitionTime === "string" ? Date.parse(current.lastTransitionTime) : Number.NaN;
  return !Number.isFinite(transitionTime) || transitionTime + disruptionDeletionTimeoutMs <= now;
}

function labelsMatch(selector: unknown, pod: KubernetesObject): boolean {
  if (selector === undefined || selector === null) return false;
  const labelSelector = record(selector);
  if (labelSelector === undefined) return false;
  const labels = record(pod.metadata.labels) ?? {};
  const matchLabels = record(labelSelector.matchLabels) ?? {};
  for (const [key, value] of Object.entries(matchLabels)) {
    if (typeof value !== "string" || labels[key] !== value) return false;
  }
  const expressions = Array.isArray(labelSelector.matchExpressions) ? labelSelector.matchExpressions : [];
  return expressions.every((rawExpression) => {
    const expression = record(rawExpression);
    if (expression === undefined || typeof expression.key !== "string") return false;
    const key = expression.key;
    const actual = typeof labels[key] === "string" ? labels[key] : undefined;
    const values = Array.isArray(expression.values)
      ? expression.values.filter((value): value is string => typeof value === "string")
      : [];
    switch (expression.operator) {
      case "In": return actual !== undefined && values.includes(actual);
      case "NotIn": return actual === undefined || !values.includes(actual);
      case "Exists": return actual !== undefined;
      case "DoesNotExist": return actual === undefined;
      default: return false;
    }
  });
}

function controllerReference(object: KubernetesObject): RecordValue | undefined {
  const references = object.metadata.ownerReferences;
  if (!Array.isArray(references)) return undefined;
  return record(references.find((reference) => record(reference)?.controller === true));
}

function controllerScaleKey(reference: RecordValue, namespace: string): string | undefined {
  const name = stringValue(reference.name), kind = stringValue(reference.kind);
  if (name === undefined || kind === undefined) return undefined;
  return JSON.stringify([namespace, stringValue(reference.apiVersion) ?? "v1", kind, name, stringValue(reference.uid)]);
}

function apiGroup(apiVersion: unknown): string {
  return stringValue(apiVersion)?.split("/").at(-2) ?? "";
}

function scaleNotImplemented(resource: ResourceDefinition): Error {
  const name = resource.group === "" ? resource.plural : resource.plural + "." + resource.group;
  return new Error(name + " does not implement the scale subresource");
}

function intOrPercent(value: unknown, expected: number): number | undefined {
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value !== "string" || !/^\d+%$/.test(value)) return undefined;
  const percentage = Number(value.slice(0, -1));
  if (!Number.isSafeInteger(percentage) || percentage < 0 || percentage > 100) return undefined;
  return Math.ceil(expected * percentage / 100);
}

function condition(
  previous: unknown,
  allowed: number,
  generation: number,
  now: string,
): RecordValue {
  const existing = record(previous);
  const status = allowed > 0 ? "True" : "False";
  const reason = allowed > 0 ? "SufficientPods" : "InsufficientPods";
  const message = allowed > 0
    ? "there are enough healthy pods to allow a disruption"
    : "the number of healthy pods is at or below the desired number";
  return {
    type: "DisruptionAllowed",
    status,
    observedGeneration: generation,
    lastTransitionTime: existing?.status === status && typeof existing.lastTransitionTime === "string"
      ? existing.lastTransitionTime
      : now,
    reason,
    message,
  };
}

function statusConditionIsCurrent(status: RecordValue, generation: number, allowed: number): boolean {
  if (status.observedGeneration !== generation) return false;
  const conditions = Array.isArray(status.conditions) ? status.conditions : [];
  const current = conditions.map(record).find((entry) => entry?.type === "DisruptionAllowed");
  return current?.status === (allowed > 0 ? "True" : "False") &&
    current.reason === (allowed > 0 ? "SufficientPods" : "InsufficientPods");
}

function replaceDisruptionCondition(
  conditionsValue: unknown,
  allowed: number,
  generation: number,
  now: string,
): RecordValue[] {
  const conditions = Array.isArray(conditionsValue)
    ? conditionsValue.map((value) => record(value)).filter((value): value is RecordValue => value !== undefined)
    : [];
  const next = condition(conditions.find((entry) => entry.type === "DisruptionAllowed"), allowed, generation, now);
  const index = conditions.findIndex((entry) => entry.type === "DisruptionAllowed");
  if (index < 0) conditions.push(next);
  else conditions[index] = next;
  return conditions;
}

export interface DisruptionBudgetControllerOptions {
  resyncIntervalMs?: number;
  onError?: (error: unknown) => void;
}

export class DisruptionBudgetController {
  private readonly resyncIntervalMs: number;
  private readonly onError: (error: unknown) => void;
  private readonly budgets: ObjectReconciler;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: DisruptionBudgetControllerOptions = {},
  ) {
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
    this.onError = options.onError ?? ((error) => console.error("PodDisruptionBudget reconciliation failed", error));
    this.budgets = new ObjectReconciler((error) => this.reportError(error));
  }

  async run(signal: AbortSignal): Promise<void> {
    const budgets = this.registry.getByPlural("poddisruptionbudgets", "policy", "v1");
    const pods = this.registry.getByPlural("pods");
    if (budgets === undefined || pods === undefined) return;
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcile(budgets, namespace), (error) => this.reportError(error));
    this.budgets.queue = queue;
    const resync = setInterval(() => {
      void queue.request();
    }, this.resyncIntervalMs);
    try {
      await Promise.all([budgets, pods].map((resource) =>
        this.watchResource(resource, budgets, queue, signal)));
    } finally {
      clearInterval(resync);
    }
  }

  private async watchResource(
    resource: ResourceDefinition,
    budgetsResource: ResourceDefinition,
    queue: NamespacedReconcileQueue,
    signal: AbortSignal,
  ): Promise<void> {
    const watchingBudgets = resource.group === budgetsResource.group && resource.plural === budgetsResource.plural;
    const knownSpecs = new Map<string, unknown>();
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onInitial: (changes) => {
        if (watchingBudgets) {
          knownSpecs.clear();
          for (const change of changes) {
            const key = `${change.object.metadata.namespace ?? ""}/${change.object.metadata.name ?? ""}`;
            knownSpecs.set(key, structuredClone(change.object.spec));
          }
        }
        queue.requestInitial(changes);
      },
      onChange: (change) => {
        if (watchingBudgets && !this.budgetSpecChanged(change, knownSpecs)) return;
        queue.requestChange(change);
      },
      onReconnect: () => queue.request(),
      onError: (error) => this.reportError(error),
    });
  }

  private budgetSpecChanged(change: StoreChange, knownSpecs: Map<string, unknown>): boolean {
    const name = typeof change.object.metadata.name === "string"
      ? `${change.object.metadata.namespace ?? ""}/${change.object.metadata.name}` : undefined;
    if (typeof name !== "string") return true;
    const hasPrevious = change.previous !== undefined || knownSpecs.has(name);
    const previousSpec = change.previous === undefined ? knownSpecs.get(name) : change.previous.spec;
    const statusOnlyUpdate = change.type === "MODIFIED" && hasPrevious &&
      isDeepStrictEqual(previousSpec, change.object.spec);
    if (change.type === "DELETED") knownSpecs.delete(name);
    else knownSpecs.set(name, structuredClone(change.object.spec));
    return !statusOnlyUpdate;
  }

  private reportError(error: unknown): void {
    try {
      this.onError(error);
    } catch (reportingError) {
      console.error("PodDisruptionBudget error handler failed", reportingError);
    }
  }

  private async reconcile(budgetsResource: ResourceDefinition, namespace?: string): Promise<void> {
    const [budgetList, podsResource] = await Promise.all([
      this.store.list(budgetsResource, namespace),
      Promise.resolve(this.registry.getByPlural("pods")),
    ]);
    if (podsResource === undefined) return;
    const podsByNamespace = new Map<string, KubernetesObject[]>();
    const podList = await this.store.list(podsResource, namespace);
    for (const pod of podList.items) {
      const namespace = pod.metadata.namespace;
      if (typeof namespace !== "string") continue;
      const namespacePods = podsByNamespace.get(namespace);
      if (namespacePods === undefined) podsByNamespace.set(namespace, [pod]);
      else namespacePods.push(pod);
      if (hasStaleDisruptionTarget(pod, Date.now())) await this.clearStaleDisruptionTarget(podsResource, pod);
    }
    const labels = new PodLabelIndex((key) => podsByNamespace.get(key) ?? [], (key) => podsByNamespace.get(key)?.length ?? 0);
    const scales: ControllerScaleCache = new Map();
    await this.budgets.each(budgetList.items, (budget) => budget, async (budget) => {
      const namespace = budget.metadata.namespace;
      const name = budget.metadata.name;
      if (typeof namespace !== "string" || typeof name !== "string" || budget.metadata.deletionTimestamp !== undefined) return;
      try {
        const candidates = labels.matching(namespace, record(record(record(budget.spec)?.selector)?.matchLabels) ?? {});
        await this.reconcileBudget(budgetsResource, budget, candidates, scales);
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict") await this.failClosed(budgetsResource, budget, error);
        throw error;
      }
    });
  }

  private async clearStaleDisruptionTarget(resource: ResourceDefinition, pod: KubernetesObject): Promise<void> {
    const status = record(pod.status);
    const conditions = Array.isArray(status?.conditions)
      ? status.conditions.map(record).filter((value): value is RecordValue => value !== undefined)
      : [];
    const index = conditions.findIndex((entry) => entry.type === "DisruptionTarget");
    conditions[index] = {
      ...conditions[index],
      status: "False",
      reason: "",
      message: "",
      lastTransitionTime: new Date().toISOString(),
      ...(typeof pod.metadata.generation === "number" ? { observedGeneration: pod.metadata.generation } : {}),
    };
    const updated = structuredClone(pod);
    updated.status = { ...status!, conditions };
    try {
      await this.store.update(resource, updated, pod.metadata.resourceVersion);
    } catch (error) {
      // The change that caused a conflict brings the Pod back.
      if (!(error instanceof ApiError) || !["Conflict", "NotFound"].includes(error.reason)) this.reportError(error);
    }
  }

  private async reconcileBudget(
    resource: ResourceDefinition,
    budget: KubernetesObject,
    namespacePods: KubernetesObject[],
    scales: ControllerScaleCache = new Map(),
  ): Promise<void> {
    const spec = record(budget.spec) ?? {};
    const selector = spec.selector;
    const pods = namespacePods.filter((pod) => labelsMatch(selector, pod));
    const { expectedPods, desiredHealthy } = await this.calculateDesiredHealthy(budget, spec, pods, scales);
    const generation = objectGeneration(budget);
    const now = new Date().toISOString();
    const disruptedPods = this.activeDisruptions(record(budget.status)?.disruptedPods, pods, Date.now());
    const disruptedNames = new Set(Object.keys(disruptedPods));
    const currentHealthy = pods.filter((pod) =>
      pod.metadata.deletionTimestamp === undefined &&
      !podIsTerminal(pod) &&
      !disruptedNames.has(pod.metadata.name ?? "") &&
      conditionIsTrue(pod, "Ready"),
    ).length;
    const disruptionsAllowed = expectedPods <= 0
      ? 0
      : Math.max(0, currentHealthy - desiredHealthy);
    const previousStatus = record(budget.status) ?? {};
    const nextStatus: RecordValue = {
      ...previousStatus,
      currentHealthy,
      desiredHealthy,
      expectedPods,
      disruptionsAllowed,
      disruptedPods,
      observedGeneration: generation,
      conditions: replaceDisruptionCondition(previousStatus.conditions, disruptionsAllowed, generation, now),
    };
    if (isDeepStrictEqual(budget.status, nextStatus) || statusConditionIsCurrent(previousStatus, generation, disruptionsAllowed) &&
      previousStatus.currentHealthy === currentHealthy &&
      previousStatus.desiredHealthy === desiredHealthy &&
      previousStatus.expectedPods === expectedPods &&
      previousStatus.disruptionsAllowed === disruptionsAllowed &&
      isDeepStrictEqual(previousStatus.disruptedPods, disruptedPods)) return;
    const name = budget.metadata.name;
    if (typeof name !== "string") return;
    const updated = structuredClone(budget);
    updated.status = nextStatus;
    await this.store.update(resource, updated, budget.metadata.resourceVersion);
  }

  private async calculateDesiredHealthy(
    budget: KubernetesObject,
    spec: RecordValue,
    pods: KubernetesObject[],
    scales: ControllerScaleCache = new Map(),
  ): Promise<{ expectedPods: number; desiredHealthy: number }> {
    if (spec.minAvailable !== undefined && spec.maxUnavailable !== undefined) {
      throw new Error("minAvailable and maxUnavailable cannot both be set");
    }
    if (typeof spec.minAvailable === "number" && Number.isSafeInteger(spec.minAvailable) && spec.minAvailable >= 0) {
      return { expectedPods: pods.length, desiredHealthy: spec.minAvailable };
    }
    if (spec.minAvailable !== undefined || spec.maxUnavailable !== undefined) {
      const expectedPods = await this.expectedPodCount(pods, scales);
      if (spec.maxUnavailable !== undefined) {
        const maxUnavailable = intOrPercent(spec.maxUnavailable, expectedPods);
        if (maxUnavailable === undefined) throw new Error("maxUnavailable is not a valid integer or percentage");
        return { expectedPods, desiredHealthy: Math.max(0, expectedPods - maxUnavailable) };
      }
      const desiredHealthy = intOrPercent(spec.minAvailable, expectedPods);
      if (desiredHealthy === undefined) throw new Error("minAvailable is not a valid integer or percentage");
      return { expectedPods, desiredHealthy };
    }
    return { expectedPods: 0, desiredHealthy: 0 };
  }

  private async expectedPodCount(pods: KubernetesObject[], scales: ControllerScaleCache): Promise<number> {
    const seen = new Set<string>();
    const counts = new Map<string, number>();
    for (const pod of pods) {
      const reference = controllerReference(pod);
      if (reference === undefined) continue;
      const namespace = pod.metadata.namespace ?? "";
      const key = controllerScaleKey(reference, namespace);
      if (key !== undefined && seen.has(key)) continue;
      const resolved = await this.resolveControllerScale(reference, namespace, scales);
      if (resolved === undefined) throw new Error(`could not determine the scale of ${String(reference.kind)} ${String(reference.name)}`);
      if (key !== undefined) seen.add(key);
      counts.set(resolved.key, resolved.replicas);
    }
    let total = 0;
    for (const replicas of counts.values()) total += replicas;
    return total;
  }

  private resolveControllerScale(reference: RecordValue, namespace: string, scales: ControllerScaleCache): Promise<ControllerScale | undefined> {
    const key = controllerScaleKey(reference, namespace);
    if (key === undefined) return Promise.resolve(undefined);
    let pending = scales.get(key);
    if (pending === undefined) {
      pending = this.readControllerScale(reference, namespace, scales);
      scales.set(key, pending);
    }
    return pending;
  }

  private async readControllerScale(reference: RecordValue, namespace: string, scales: ControllerScaleCache): Promise<ControllerScale | undefined> {
    const apiVersion = stringValue(reference.apiVersion) ?? "v1";
    const group = apiGroup(apiVersion);
    const version = apiVersion.slice(apiVersion.indexOf("/") + 1);
    const name = stringValue(reference.name)!;
    const kind = stringValue(reference.kind)!;
    const uid = stringValue(reference.uid);
    const resource = this.registry.getByKind(kind, group, version);
    if (resource === undefined) return undefined;
    const object = await this.store.get(resource, resource.namespaced ? namespace : undefined, name);
    if (object === undefined || (uid !== undefined && object.metadata.uid !== uid)) return undefined;

    if (kind === "ReplicaSet" && workloadGroups.has(group)) {
      const parent = controllerReference(object);
      if (parent?.kind === "Deployment" && workloadGroups.has(apiGroup(parent.apiVersion))) {
        const parentScale = await this.resolveControllerScale(parent, namespace, scales);
        if (parentScale !== undefined) return parentScale;
      }
    }
    const scale = this.scaleReplicas(object, resource);
    if (scale === undefined) return undefined;
    const controllerUID = stringValue(object.metadata.uid) ?? `${group}/${kind}/${name}`;
    return { key: `${group}/${kind}/${controllerUID}`, replicas: scale };
  }

  private scaleReplicas(object: KubernetesObject, resource: ResourceDefinition): number | undefined {
    let value: unknown;
    if (resource.customResourceDefinition === undefined) {
      if (!resource.implementedSubresources?.includes("scale")) throw scaleNotImplemented(resource);
      value = record(object.spec)?.replicas ?? 1;
    } else {
      // The object keeps its stored version, whose replicas path can differ from the owner reference's version.
      const version = object.apiVersion.slice(object.apiVersion.indexOf("/") + 1);
      const scale = this.registry.getByKind(resource.kind, resource.group, version)?.customScale ?? resource.customScale;
      if (scale === undefined) throw scaleNotImplemented(resource);
      value = object;
      for (const segment of scale.specReplicasPath.slice(1).split(".")) value = record(value)?.[segment];
      if (value === undefined) throw new Error(`the spec replicas field "${scale.specReplicasPath}" does not exist`);
    }
    return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
  }

  private activeDisruptions(value: unknown, pods: KubernetesObject[], now: number): Record<string, unknown> {
    const source = record(value) ?? {};
    const selected = new Map(pods.flatMap((pod) => {
      const name = pod.metadata.name;
      return typeof name === "string" && pod.metadata.deletionTimestamp === undefined ? [[name, pod] as const] : [];
    }));
    const result: Record<string, unknown> = {};
    for (const [name, timestamp] of Object.entries(source)) {
      if (!selected.has(name) || typeof timestamp !== "string") continue;
      const time = Date.parse(timestamp);
      if (!Number.isFinite(time) || time + disruptionDeletionTimeoutMs < now) continue;
      result[name] = timestamp;
    }
    return result;
  }

  private async failClosed(resource: ResourceDefinition, budget: KubernetesObject, error: unknown): Promise<void> {
    const name = budget.metadata.name;
    if (typeof name !== "string") return;
    const status = record(budget.status) ?? {};
    const message = error instanceof Error ? error.message : String(error);
    const conditions = Array.isArray(status.conditions)
      ? status.conditions.map(record).filter((value): value is RecordValue => value !== undefined)
      : [];
    const current = conditions.find((entry) => entry.type === "DisruptionAllowed");
    const next: RecordValue = {
      type: "DisruptionAllowed",
      status: "False",
      observedGeneration: status.observedGeneration ?? 0,
      lastTransitionTime: current?.status === "False" && typeof current.lastTransitionTime === "string"
        ? current.lastTransitionTime
        : new Date().toISOString(),
      reason: "SyncFailed",
      message,
    };
    const index = conditions.findIndex((entry) => entry.type === "DisruptionAllowed");
    if (index < 0) conditions.push(next);
    else conditions[index] = next;
    const updated = structuredClone(budget);
    updated.status = { ...status, disruptionsAllowed: 0, conditions };
    if (isDeepStrictEqual(budget.status, updated.status)) return;
    try {
      await this.store.update(resource, updated, budget.metadata.resourceVersion);
    } catch (updateError) {
      this.reportError(updateError);
    }
  }
}
