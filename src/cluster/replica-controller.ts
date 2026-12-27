import { getLabel } from "../api/label-selector-validation.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";
import { record } from "../api/json.js";
import { parsePodDeletionCost, podDeletionCostAnnotation } from "../api/pod-deletion-cost.js";
import { randomInt, randomUUID } from "node:crypto";
import { setImmediate as yieldToEventLoop } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { ApiError, isNamespaceTerminating } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { requestPodDeletion, type PodDeletionHandler } from "./pod-deletion.js";
import { controllerReference, ControllerObjectIndex, isOwnerKind } from "./controller-object-index.js";
import { PodLabelIndex } from "./pod-label-index.js";
import { parallelBatch, slowStartBatch } from "./slow-start-batch.js";

type RecordValue = Record<string, unknown>;

interface ControllerTarget {
  resource: ResourceDefinition;
  kind: "ReplicaSet" | "ReplicationController";
  apiVersion: string;
}

interface ControllerContext {
  target: ControllerTarget;
  object: KubernetesObject;
  name: string;
  namespace: string;
  uid: string;
  desiredReplicas: number;
  minReadySeconds: number;
  template: RecordValue;
  templateLabels: Record<string, string>;
  selectorMatches: (labels: Record<string, string>) => boolean;
}

interface ListedController {
  target: ControllerTarget;
  object: KubernetesObject;
}

class ReplicaPodIndex extends ControllerObjectIndex {
  private namespaces?: Map<string, Set<KubernetesObject>>;
  private labels?: PodLabelIndex;
  private readonly validatedNamespaces = new Set<string>();

  matching(namespace: string, selector: Record<string, string>): KubernetesObject[] {
    if (this.labels === undefined) {
      const groups = new Map<string, Set<KubernetesObject>>();
      for (const pod of this.objects) {
        const key = objectNamespace(pod);
        if (key === undefined) continue;
        let group = groups.get(key);
        if (group === undefined) { group = new Set(); groups.set(key, group); }
        group.add(pod);
      }
      this.namespaces = groups;
      this.labels = new PodLabelIndex((key) => groups.get(key) ?? [], (key) => groups.get(key)?.size ?? 0);
    }
    if (!this.validatedNamespaces.has(namespace)) {
      for (const pod of this.namespaces?.get(namespace) ?? []) stringMap(pod.metadata.labels, "Pod metadata.labels");
      this.validatedNamespaces.add(namespace);
    }
    return this.labels.matching(namespace, selector);
  }

  override add(pod: KubernetesObject): void {
    super.add(pod);
    this.track(undefined, pod);
  }

  override replaceAt(index: number, next?: KubernetesObject): void {
    const previous = this.objects[index];
    super.replaceAt(index, next);
    if (previous !== undefined) this.track(previous, next);
  }

  private track(previous: KubernetesObject | undefined, current: KubernetesObject | undefined): void {
    if (this.namespaces === undefined) return;
    const before = previous === undefined ? undefined : objectNamespace(previous);
    if (before !== undefined && previous !== undefined) {
      const group = this.namespaces.get(before);
      group?.delete(previous);
      if (group?.size === 0) this.namespaces.delete(before);
    }
    const after = current === undefined ? undefined : objectNamespace(current);
    if (after !== undefined && current !== undefined) {
      const rawLabels = current.metadata.labels, labels = record(rawLabels);
      if (rawLabels != null && (labels === undefined || Object.values(labels).some((value) => typeof value !== "string"))) {
        this.validatedNamespaces.delete(after);
      }
      let group = this.namespaces.get(after);
      if (group === undefined) { group = new Set(); this.namespaces.set(after, group); }
      group.add(current);
    }
    this.labels?.update(previous, current);
  }
}


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringMap(value: unknown, field: string): Record<string, string> {
  const source = record(value);
  if (source === undefined) {
    if (value === undefined || value === null) return {};
    throw new Error(`${field} must be an object`);
  }
  const result: Record<string, string> = {};
  for (const [key, entry] of Object.entries(source)) {
    if (typeof entry !== "string") throw new Error(`${field}.${key} must be a string`);
    result[key] = entry;
  }
  return result;
}

function objectName(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.name);
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.namespace);
}

function ownedBy(object: KubernetesObject, context: ControllerContext): boolean {
  const reference = controllerReference(object);
  return isOwnerKind(reference, context.target.kind === "ReplicaSet" ? "apps" : "", context.target.kind) &&
    reference.name === context.name &&
    reference.uid === context.uid;
}

function ownerReference(context: ControllerContext): OwnerReference {
  return {
    apiVersion: context.target.apiVersion,
    kind: context.target.kind,
    name: context.name,
    uid: context.uid,
    controller: true,
    blockOwnerDeletion: true,
  };
}

function withControllerReference(object: KubernetesObject, context: ControllerContext): KubernetesObject {
  const updated = structuredClone(object);
  const references = Array.isArray(updated.metadata.ownerReferences)
    ? updated.metadata.ownerReferences.filter((reference) => record(reference)?.controller !== true)
    : [];
  updated.metadata.ownerReferences = [...references, ownerReference(context)];
  return updated;
}

function withoutControllerReference(object: KubernetesObject, context: ControllerContext): KubernetesObject {
  const updated = structuredClone(object);
  const references = Array.isArray(updated.metadata.ownerReferences)
    ? updated.metadata.ownerReferences.filter((reference) => {
      const candidate = record(reference);
      return candidate?.controller !== true || candidate.kind !== context.target.kind ||
        candidate.name !== context.name || candidate.uid !== context.uid;
    })
    : [];
  if (references.length === 0) delete updated.metadata.ownerReferences;
  else updated.metadata.ownerReferences = references as OwnerReference[];
  return updated;
}

function selectorExpressionMatches(
  labels: Record<string, string>,
  expression: unknown,
): boolean {
  const item = record(expression);
  const key = stringValue(item?.key);
  const operator = stringValue(item?.operator);
  if (key === undefined || key === "" || operator === undefined) throw new Error("selector expressions need a key and operator");
  const rawValues = item?.values;
  if (rawValues !== undefined && (!Array.isArray(rawValues) || rawValues.some((value) => typeof value !== "string"))) {
    throw new Error("selector expression values must be strings");
  }
  const values = (rawValues ?? []) as string[];
  const actual = getLabel(labels, key);
  switch (operator) {
    case "In":
      return actual !== undefined && values.includes(actual);
    case "NotIn":
      return actual === undefined || !values.includes(actual);
    case "Exists":
      return actual !== undefined;
    case "DoesNotExist":
      return actual === undefined;
    default:
      throw new Error(`unsupported selector expression operator ${operator}`);
  }
}

function validateSelectorExpression(expression: unknown): void {
  const item = record(expression);
  const key = stringValue(item?.key);
  const operator = stringValue(item?.operator);
  if (key === undefined || key === "" || operator === undefined) throw new Error("selector expressions need a key and operator");
  const rawValues = item?.values;
  if (rawValues !== undefined && (!Array.isArray(rawValues) || rawValues.some((value) => typeof value !== "string"))) {
    throw new Error("selector expression values must be strings");
  }
  const values = (rawValues ?? []) as string[];
  if ((operator === "In" || operator === "NotIn") && values.length === 0) {
    throw new Error(`selector expression ${operator} requires values`);
  }
  if ((operator === "Exists" || operator === "DoesNotExist") && values.length !== 0) {
    throw new Error(`selector expression ${operator} does not accept values`);
  }
  if (operator !== "In" && operator !== "NotIn" && operator !== "Exists" && operator !== "DoesNotExist") {
    throw new Error(`unsupported selector expression operator ${operator}`);
  }
}

function labelSelectorMatches(
  selector: unknown,
  labels: Record<string, string>,
): boolean {
  const configured = record(selector);
  if (configured === undefined) throw new Error("ReplicaSet selector must be an object");
  const matchLabels = stringMap(configured.matchLabels, "selector.matchLabels");
  const expressions = configured.matchExpressions;
  if (expressions !== undefined && !Array.isArray(expressions)) {
    throw new Error("selector.matchExpressions must be an array");
  }
  return Object.entries(matchLabels).every(([key, value]) => labels[key] === value) &&
    (Array.isArray(expressions) ? expressions : []).every((expression) =>
      selectorExpressionMatches(labels, expression));
}

function selectorFor(
  target: ControllerTarget,
  spec: RecordValue,
  templateLabels: Record<string, string>,
): (labels: Record<string, string>) => boolean {
  if (target.kind === "ReplicationController") {
    const configured = spec.selector === undefined || spec.selector === null
      ? templateLabels
      : stringMap(spec.selector, "spec.selector");
    if (Object.keys(configured).length === 0) throw new Error("ReplicationController selector must contain at least one label");
    return (labels) => Object.entries(configured).every(([key, value]) => labels[key] === value);
  }
  const selector = record(spec.selector);
  if (selector === undefined) throw new Error("spec.selector is required");
  const matchLabels = stringMap(selector.matchLabels, "spec.selector.matchLabels");
  const matchExpressions = selector.matchExpressions;
  if (matchExpressions !== undefined && !Array.isArray(matchExpressions)) {
    throw new Error("spec.selector.matchExpressions must be an array");
  }
  if (Array.isArray(matchExpressions)) matchExpressions.forEach(validateSelectorExpression);
  if (Object.keys(matchLabels).length === 0 && (!Array.isArray(matchExpressions) || matchExpressions.length === 0)) {
    throw new Error("ReplicaSet selector must contain a label or expression");
  }
  return (labels) => labelSelectorMatches(selector, labels);
}

function activePod(pod: KubernetesObject): boolean {
  const phase = stringValue(record(pod.status)?.phase);
  return pod.metadata.deletionTimestamp === undefined && phase !== "Succeeded" && phase !== "Failed";
}

function terminalPod(pod: KubernetesObject): boolean {
  const phase = stringValue(record(pod.status)?.phase);
  return phase === "Succeeded" || phase === "Failed";
}

function readyCondition(pod: KubernetesObject): RecordValue | undefined {
  const conditions = record(pod.status)?.conditions;
  if (!Array.isArray(conditions)) return undefined;
  return conditions.find((condition) => {
    const item = record(condition);
    return item?.type === "Ready" && item.status === "True";
  }) as RecordValue | undefined;
}

function podReady(pod: KubernetesObject): boolean {
  return readyCondition(pod) !== undefined;
}

function podAvailable(pod: KubernetesObject, minReadySeconds: number, now: number): boolean {
  const condition = readyCondition(pod);
  if (condition === undefined) return false;
  if (minReadySeconds <= 0) return true;
  const transitionTime = stringValue(condition.lastTransitionTime);
  if (transitionTime === undefined) return false;
  const transition = Date.parse(transitionTime);
  return Number.isFinite(transition) && now - transition >= minReadySeconds * 1_000;
}

function deletionCost(pod: KubernetesObject): number {
  return parsePodDeletionCost(pod.metadata.annotations?.[podDeletionCostAnnotation]) ?? 0;
}

function maxRestarts(pod: KubernetesObject): [number, number] {
  const status = record(pod.status) ?? {};
  const init = record(pod.spec)?.initContainers;
  const sidecars = new Set((Array.isArray(init) ? init : []).map(record)
    .filter((item) => item?.restartPolicy === "Always").map((item) => item?.name));
  const maximum = (items: unknown, sidecarOnly: boolean): number => (Array.isArray(items) ? items : [])
    .reduce<number>((max, item) => {
      const entry = record(item);
      const count = entry?.restartCount;
      return sidecarOnly && !sidecars.has(entry?.name) ? max :
        Math.max(max, typeof count === "number" ? count : 0);
    }, 0);
  return [maximum(status.containerStatuses, false), maximum(status.initContainerStatuses, true)];
}

function nodeOf(pod: KubernetesObject): string {
  const node = record(pod.spec)?.nodeName;
  return typeof node === "string" ? node : "";
}

function timestamp(value: unknown): number | undefined {
  if (typeof value !== "string") return undefined;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) && parsed > -62_135_596_800_000 ? parsed : undefined;
}

function comparePodTimes(left: number | undefined, right: number | undefined, a: KubernetesObject,
  b: KubernetesObject, now: number): number {
  if (left === right) return 0;
  if (left === undefined || right === undefined) return left === undefined ? -1 : 1;
  const rank = (time: number): number => now > time ? Math.floor(Math.log2((now - time) * 1_000_000)) : -1;
  const difference = rank(left) - rank(right);
  if (difference !== 0) return difference;
  const first = String(a.metadata.uid ?? ""), second = String(b.metadata.uid ?? "");
  return first < second ? -1 : first > second ? 1 : 0;
}

export function sortPodsForDeletion(pods: KubernetesObject[], related: KubernetesObject[], now = Date.now(),
  useDeletionCost = true): KubernetesObject[] {
  const onNode = new Map<string, number>();
  for (const pod of related) {
    if (activePod(pod)) onNode.set(nodeOf(pod), (onNode.get(nodeOf(pod)) ?? 0) + 1);
  }
  const phaseRank = (pod: KubernetesObject): number => {
    switch (record(pod.status)?.phase) {
      case "Unknown": return 1;
      case "Running": return 2;
      default: return 0;
    }
  };
  return [...pods].sort((left, right) => {
    const assignedDifference = Number(nodeOf(left) !== "") - Number(nodeOf(right) !== "");
    if (assignedDifference !== 0) return assignedDifference;
    const phaseDifference = phaseRank(left) - phaseRank(right);
    if (phaseDifference !== 0) return phaseDifference;
    const readyDifference = Number(podReady(left)) - Number(podReady(right));
    if (readyDifference !== 0) return readyDifference;
    if (useDeletionCost) {
      const costDifference = deletionCost(left) - deletionCost(right);
      if (costDifference !== 0) return costDifference;
    }
    const rankDifference = (onNode.get(nodeOf(right)) ?? 0) - (onNode.get(nodeOf(left)) ?? 0);
    if (rankDifference !== 0) return rankDifference;
    if (podReady(left) && podReady(right)) {
      const readyTime = comparePodTimes(timestamp(readyCondition(left)?.lastTransitionTime),
        timestamp(readyCondition(right)?.lastTransitionTime), left, right, now);
      if (readyTime !== 0) return readyTime;
    }
    const [leftRegular, leftSidecar] = maxRestarts(left), [rightRegular, rightSidecar] = maxRestarts(right);
    return rightRegular - leftRegular || rightSidecar - leftSidecar ||
      comparePodTimes(timestamp(left.metadata.creationTimestamp), timestamp(right.metadata.creationTimestamp), left, right, now);
  });
}

function contextFor(target: ControllerTarget, object: KubernetesObject): ControllerContext {
  const name = objectName(object);
  const namespace = objectNamespace(object);
  const uid = stringValue(object.metadata.uid);
  if (name === undefined || namespace === undefined || uid === undefined) {
    throw new Error(`${target.kind} requires metadata.name, metadata.namespace, and metadata.uid`);
  }
  const spec = record(object.spec);
  const template = record(spec?.template);
  if (spec === undefined || template === undefined) throw new Error(`${target.kind} spec.template is required`);
  if (record(template.spec) === undefined) throw new Error(`${target.kind} spec.template.spec is required`);
  const metadata = record(template.metadata) ?? {};
  const templateLabels = stringMap(metadata.labels, "spec.template.metadata.labels");
  const rawReplicas = spec.replicas;
  const desiredReplicas = rawReplicas === undefined
    ? 1
    : typeof rawReplicas === "number" && Number.isSafeInteger(rawReplicas) && rawReplicas >= 0
      ? rawReplicas
      : Number.NaN;
  if (!Number.isSafeInteger(desiredReplicas) || desiredReplicas < 0) {
    throw new Error(`${target.kind} spec.replicas must be a non-negative integer`);
  }
  const rawMinReadySeconds = spec.minReadySeconds;
  const minReadySeconds = rawMinReadySeconds === undefined
    ? 0
    : typeof rawMinReadySeconds === "number" && Number.isSafeInteger(rawMinReadySeconds) && rawMinReadySeconds >= 0
      ? rawMinReadySeconds
      : Number.NaN;
  if (!Number.isSafeInteger(minReadySeconds) || minReadySeconds < 0) {
    throw new Error(`${target.kind} spec.minReadySeconds must be a non-negative integer`);
  }
  const selectorMatches = selectorFor(target, spec, templateLabels);
  if (!selectorMatches(templateLabels)) throw new Error(`${target.kind} selector does not match spec.template.metadata.labels`);
  return { target, object, name, namespace, uid, desiredReplicas, minReadySeconds, template, templateLabels, selectorMatches };
}

function relatedControllerKey(kind: ControllerTarget["kind"], namespace: string, uid: string): string {
  return [kind, namespace, uid].join("\0");
}

function groupRelatedControllers(controllers: ListedController[]): Map<string, ListedController[]> {
  const groups = new Map<string, ListedController[]>();
  for (const entry of controllers) {
    const namespace = objectNamespace(entry.object), uid = controllerReference(entry.object)?.uid;
    if (namespace === undefined || typeof uid !== "string") continue;
    const key = relatedControllerKey(entry.target.kind, namespace, uid);
    let group = groups.get(key);
    if (group === undefined) { group = []; groups.set(key, group); }
    group.push(entry);
  }
  return groups;
}

function relatedPodsFor(context: ControllerContext, controllers: () => ReadonlyMap<string, ListedController[]>,
  pods: ReplicaPodIndex): KubernetesObject[] {
  const owner = controllerReference(context.object);
  if (owner?.uid === undefined) return [];
  const selected = new Set<KubernetesObject>();
  const siblings = controllers().get(relatedControllerKey(context.target.kind, context.namespace, owner.uid)) ?? [];
  for (const { target, object } of siblings) {
    let sibling: ControllerContext;
    try {
      sibling = contextFor(target, object);
    } catch {
      // Invalid selectors do not match Pods.
      continue;
    }
    const spec = record(object.spec) ?? {};
    const labels = target.kind === "ReplicationController"
      ? spec.selector === undefined || spec.selector === null ? sibling.templateLabels : stringMap(spec.selector, "spec.selector")
      : stringMap(record(spec.selector)?.matchLabels, "spec.selector.matchLabels");
    for (const pod of pods.matching(context.namespace, labels)) {
      if (sibling.selectorMatches(stringMap(pod.metadata.labels, "Pod metadata.labels"))) selected.add(pod);
    }
  }
  return [...selected];
}

function controllerTargets(registry: ResourceRegistry): ControllerTarget[] {
  const targets: ControllerTarget[] = [];
  const replicaSets = registry.getByPlural("replicasets", "apps", "v1");
  if (replicaSets !== undefined) {
    targets.push({ resource: replicaSets, kind: "ReplicaSet", apiVersion: "apps/v1" });
  }
  const replicationControllers = registry.getByPlural("replicationcontrollers", "", "v1");
  if (replicationControllers !== undefined) {
    targets.push({ resource: replicationControllers, kind: "ReplicationController", apiVersion: "v1" });
  }
  return targets;
}

function controllerKey(target: ControllerTarget, object: KubernetesObject): string {
  return [target.kind, objectNamespace(object) ?? "", objectName(object) ?? "", stringValue(object.metadata.uid) ?? ""].join("/");
}

const generatedNameCharacters = "bcdfghjklmnpqrstvwxz2456789";

function podTemplate(context: ControllerContext): KubernetesObject {
  const sourceMetadata = record(context.template.metadata) ?? {};
  const metadata = structuredClone(sourceMetadata);
  for (const key of [
    "name",
    "generateName",
    "namespace",
    "uid",
    "resourceVersion",
    "generation",
    "creationTimestamp",
    "deletionTimestamp",
    "deletionGracePeriodSeconds",
    "managedFields",
  ]) delete metadata[key];
  const templateOwnerReferences = Array.isArray(metadata.ownerReferences)
    ? metadata.ownerReferences.filter((reference) => record(reference)?.controller !== true)
    : [];
  const podSpec = structuredClone(record(context.template.spec) ?? {});
  const serviceAccountName = stringValue(podSpec.serviceAccountName) ??
    stringValue(podSpec.serviceAccount) ??
    "default";
  podSpec.serviceAccountName = serviceAccountName;
  podSpec.serviceAccount = serviceAccountName;
  if (podSpec.restartPolicy === undefined) podSpec.restartPolicy = "Always";
  // Like upstream GetPodFromTemplate and the API server's name generator: generateName is the owner name and
  // a dash, the name keeps at most 58 characters of it and adds five random characters.
  const generateName = `${context.name}-`;
  const suffix = Array.from({ length: 5 }, () => generatedNameCharacters.charAt(randomInt(generatedNameCharacters.length))).join("");
  const now = new Date().toISOString();
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: {
      ...metadata,
      name: generateName.slice(0, 58) + suffix,
      generateName,
      namespace: context.namespace,
      uid: randomUUID(),
      creationTimestamp: now,
      ownerReferences: [...templateOwnerReferences, ownerReference(context)],
    },
    spec: podSpec,
  };
}

export interface ReplicaControllerOptions {
  onError?: (error: unknown) => void;
  resyncIntervalMs?: number;
  burstReplicas?: number;
  deletePod?: PodDeletionHandler;
  podDeletionCost?: boolean;
}

export class ReplicaController {
  private readonly onError: (error: unknown) => void;
  private readonly objects: ObjectReconciler;
  private readonly resyncIntervalMs: number;
  private readonly burstReplicas: number;
  private readonly deletePodRequest: PodDeletionHandler | undefined;
  private readonly podDeletionCost: boolean;
  private queue: NamespacedReconcileQueue | undefined;
  private readonly availabilityTimers = new Map<string, ReturnType<typeof setTimeout>>();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: ReplicaControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("replica controller reconciliation failed", error));
    this.objects = new ObjectReconciler((error) => this.onError(error));
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
    this.burstReplicas = options.burstReplicas ?? 500;
    this.deletePodRequest = options.deletePod;
    this.podDeletionCost = options.podDeletionCost ?? true;
  }

  async run(signal: AbortSignal): Promise<void> {
    const pods = this.registry.getByPlural("pods", "", "v1");
    const targets = controllerTargets(this.registry);
    if (pods === undefined || targets.length === 0) return;
    const resources = [...targets.map((target) => target.resource), pods];
    const queue = new NamespacedReconcileQueue(signal, (namespace, changed) => this.reconcile(namespace, changed), this.onError);
    this.queue = queue;
    this.objects.queue = queue;
    const resync = setInterval(() => {
      void queue.request();
    }, this.resyncIntervalMs);
    try {
      const watchers = resources.map((resource) => this.watchResource(resource, queue, signal));
      await queue.request();
      await Promise.all(watchers);
    } finally {
      clearInterval(resync);
      for (const timer of this.availabilityTimers.values()) clearTimeout(timer);
      this.availabilityTimers.clear();
      this.queue = undefined;
    }
  }

  private async watchResource(resource: ResourceDefinition, queue: NamespacedReconcileQueue, signal: AbortSignal): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onInitial: (changes) => queue.requestInitial(changes),
      onChange: (change) => this.objects.requestChange(change, resource.kind === "Pod"),
      onReconnect: () => { void queue.request(); },
      onError: this.onError,
    });
  }

  private async reconcile(namespace?: string, changed?: ReadonlySet<string>): Promise<void> {
    const podsResource = this.registry.getByPlural("pods", "", "v1");
    if (podsResource === undefined) return;
    const targets = controllerTargets(this.registry);
    const [podList, ...controllerLists] = await Promise.all([
      this.store.list(podsResource, namespace),
      ...targets.map((target) => this.store.list(target.resource, namespace)),
    ]);
    const pods = podList.items;
    const claims = new ReplicaPodIndex(pods);
    const controllers = targets.flatMap((target, index) =>
      (controllerLists[index]?.items ?? []).map((object) => ({ target, object })));
    const liveControllerKeys = new Set(controllers.map(({ target, object }) => controllerKey(target, object)));
    for (const [key, timer] of this.availabilityTimers) {
      if (namespace !== undefined && key.split("/")[1] !== namespace) continue;
      if (liveControllerKeys.has(key)) continue;
      clearTimeout(timer);
      this.availabilityTimers.delete(key);
    }
    controllers.sort((left, right) => {
      const createdDifference = (Date.parse(stringValue(left.object.metadata.creationTimestamp) ?? "") || 0) -
        (Date.parse(stringValue(right.object.metadata.creationTimestamp) ?? "") || 0);
      return createdDifference ||
        (objectNamespace(left.object) ?? "").localeCompare(objectNamespace(right.object) ?? "") ||
        (objectName(left.object) ?? "").localeCompare(objectName(right.object) ?? "");
    });
    let relatedControllers: Map<string, ListedController[]> | undefined;
    const getRelatedControllers = (): ReadonlyMap<string, ListedController[]> => relatedControllers ??= groupRelatedControllers(controllers);
    const affected = changed ? controllers.filter(({ object }) => changed.has(object.metadata.uid ?? "")) : controllers;
    // Siblings use the result of earlier deletions to rank their own victims.
    const parents = new Set<string>();
    const siblings = affected.some(({ object }) => {
      const uid = controllerReference(object)?.uid;
      if (!uid) return false;
      if (parents.has(uid)) return true;
      parents.add(uid);
      return false;
    });
    await this.objects.each(affected, (entry) => entry.object,
      (entry) => this.reconcileController(entry.target, entry.object, claims, podsResource, getRelatedControllers),
      !changed || siblings || pods.some((pod) => !controllerReference(pod)) ? 1 : 5);
  }

  private async reconcileController(
    target: ControllerTarget,
    listed: KubernetesObject,
    claims: ReplicaPodIndex,
    podsResource: ResourceDefinition,
    controllers: () => ReadonlyMap<string, ListedController[]>,
  ): Promise<void> {
    const name = objectName(listed);
    const namespace = objectNamespace(listed);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(target.resource, namespace, name);
    if (current === undefined || current.metadata.uid !== listed.metadata.uid) {
      this.cancelAvailabilityReconcile(target, listed);
      return;
    }
    if (current.metadata.deletionTimestamp !== undefined) {
      this.cancelAvailabilityReconcile(target, current);
      return;
    }
    const context = contextFor(target, current);
    const owned = await this.claimPods(context, claims, podsResource);
    const active = owned.filter(activePod);
    let manageError: unknown;
    try {
      if (!(await this.manageReplicas(context, active, claims, controllers))) return;
    } catch (error) {
      manageError = error;
    }
    const currentOwned = claims.owned(context.namespace, context.uid).filter((pod) => ownedBy(pod, context));
    await this.updateStatus(context, currentOwned, manageError);
    if (manageError !== undefined) throw manageError;
  }

  private async claimPods(
    context: ControllerContext,
    claims: ControllerObjectIndex,
    podsResource: ResourceDefinition,
  ): Promise<KubernetesObject[]> {
    const owned: KubernetesObject[] = [];
    for (const pod of claims.candidates(context.namespace, context.uid)) {
      const labels = stringMap(pod.metadata.labels, "Pod metadata.labels");
      const selected = context.selectorMatches(labels);
      if (ownedBy(pod, context)) {
        if (
          selected || context.object.metadata.deletionTimestamp !== undefined ||
          pod.metadata.deletionTimestamp !== undefined
        ) owned.push(pod);
        else {
          const released = withoutControllerReference(pod, context);
          const saved = await this.store.update(podsResource, released, pod.metadata.resourceVersion);
          claims.replace(pod, saved);
        }
        continue;
      }
      if (
        controllerReference(pod) !== undefined || pod.metadata.deletionTimestamp !== undefined ||
        terminalPod(pod) || !selected || context.object.metadata.deletionTimestamp !== undefined
      ) continue;
      const current = await this.store.get(context.target.resource, context.namespace, context.name);
      if (
        current === undefined || current.metadata.uid !== context.uid ||
        current.metadata.deletionTimestamp !== undefined
      ) continue;
      const adopted = withControllerReference(pod, context);
      const saved = await this.store.update(podsResource, adopted, pod.metadata.resourceVersion);
      claims.replace(pod, saved);
      owned.push(saved);
    }
    return owned;
  }

  private async manageReplicas(
    context: ControllerContext,
    active: KubernetesObject[],
    claims: ReplicaPodIndex,
    controllers: () => ReadonlyMap<string, ListedController[]>,
  ): Promise<boolean> {
    if (active.length < context.desiredReplicas) {
      const count = Math.min(context.desiredReplicas - active.length, this.burstReplicas);
      const podResource = this.registry.getByPlural("pods", "", "v1");
      if (podResource === undefined) throw new Error("core Pod API is not registered");
      try {
        return await slowStartBatch(count, async () => {
          claims.add(await this.store.create(podResource, podTemplate(context)));
        }, () => this.continueReplicaWork(context));
      } catch (error) {
        if (isNamespaceTerminating(error)) return true;
        throw error;
      }
    }
    if (active.length <= context.desiredReplicas) return true;
    const podResource = this.registry.getByPlural("pods", "", "v1");
    if (podResource === undefined) throw new Error("core Pod API is not registered");
    const count = Math.min(active.length - context.desiredReplicas, this.burstReplicas);
    const victims = count === active.length ? active :
      sortPodsForDeletion(active, relatedPodsFor(context, controllers, claims), Date.now(), this.podDeletionCost).slice(0, count);
    return parallelBatch(victims.length, (index) => this.deletePod(victims[index]!, claims, podResource),
      () => this.continueReplicaWork(context));
  }

  private async continueReplicaWork(context: ControllerContext): Promise<boolean> {
    // In-memory storage can resolve every write in the same event-loop turn.
    await yieldToEventLoop();
    const current = await this.store.get(context.target.resource, context.namespace, context.name);
    if (current?.metadata.uid === context.uid && current.metadata.deletionTimestamp === undefined &&
      current.metadata.resourceVersion === context.object.metadata.resourceVersion) return true;
    void this.queue?.request(context.namespace);
    return false;
  }

  private async deletePod(
    pod: KubernetesObject,
    claims: ControllerObjectIndex,
    podResource: ResourceDefinition,
  ): Promise<void> {
    const pods = claims.objects;
    const name = objectName(pod);
    const namespace = objectNamespace(pod);
    if (name === undefined) return;
    const deletion = await requestPodDeletion(this.store, this.deletePodRequest, podResource, pod);
    if (deletion.handled) {
      const index = pods.findIndex((item) => item.metadata.uid === pod.metadata.uid);
      if (index >= 0) {
        if (deletion.deleted) claims.replaceAt(index);
        else if (deletion.current !== undefined) claims.replaceAt(index, deletion.current);
      }
      return;
    }
    if ((pod.metadata.finalizers?.length ?? 0) > 0) {
      if (pod.metadata.deletionTimestamp !== undefined) return;
      const deleting = structuredClone(pod);
      deleting.metadata.deletionTimestamp = new Date().toISOString();
      const saved = await this.store.update(podResource, deleting, pod.metadata.resourceVersion);
      const index = pods.findIndex((item) => item.metadata.uid === pod.metadata.uid);
      if (index >= 0) claims.replaceAt(index, saved);
      return;
    }
    try {
      await this.store.delete(podResource, namespace, name, pod.metadata.resourceVersion);
      const index = pods.findIndex((item) => item.metadata.uid === pod.metadata.uid);
      if (index >= 0) claims.replaceAt(index);
    } catch (error) {
      if (!(error instanceof ApiError) || error.reason !== "NotFound") throw error;
    }
  }

  private async updateStatus(
    context: ControllerContext,
    pods: KubernetesObject[],
    manageError: unknown,
  ): Promise<void> {
    const status = record(context.object.status) ?? {};
    const active = pods.filter(activePod);
    const now = Date.now();
    this.scheduleAvailabilityReconcile(context, active, now);
    const readyReplicas = active.filter(podReady).length;
    const availableReplicas = active.filter((pod) => podAvailable(pod, context.minReadySeconds, now)).length;
    const templateLabels = context.templateLabels;
    const fullyLabeledReplicas = active.filter((pod) => {
      const labels = stringMap(pod.metadata.labels, "Pod metadata.labels");
      return Object.entries(templateLabels).every(([key, value]) => labels[key] === value);
    }).length;
    const previousConditions = Array.isArray(status.conditions) ? status.conditions : [];
    const previousFailure = previousConditions.find((condition) => record(condition)?.type === "ReplicaFailure");
    const conditions = previousConditions.filter((condition) => record(condition)?.type !== "ReplicaFailure");
    if (manageError !== undefined) {
      const message = manageError instanceof Error ? manageError.message : String(manageError);
      const reason = active.length < context.desiredReplicas ? "FailedCreate" : "FailedDelete";
      const existing = record(previousFailure);
      conditions.push(existing?.status === "True" && existing.reason === reason && existing.message === message
        ? existing
        : {
          type: "ReplicaFailure",
          status: "True",
          reason,
          message,
          lastTransitionTime: new Date().toISOString(),
        });
    }
    const generation = typeof context.object.metadata.generation === "number"
      ? context.object.metadata.generation
      : 0;
    const nextStatus: RecordValue = {
      ...status,
      replicas: active.length,
      fullyLabeledReplicas,
      readyReplicas,
      availableReplicas,
      observedGeneration: generation,
      conditions,
    };
    if (context.target.kind === "ReplicaSet") {
      nextStatus.terminatingReplicas = pods.filter((pod) =>
        pod.metadata.deletionTimestamp !== undefined &&
        stringValue(record(pod.status)?.phase) !== "Succeeded" &&
        stringValue(record(pod.status)?.phase) !== "Failed").length;
    }
    if (isDeepStrictEqual(status, nextStatus)) return;
    const updated = { ...structuredClone(context.object), status: nextStatus };
    await this.store.update(context.target.resource, updated, context.object.metadata.resourceVersion);
  }

  private scheduleAvailabilityReconcile(
    context: ControllerContext,
    pods: KubernetesObject[],
    now: number,
  ): void {
    const key = controllerKey(context.target, context.object);
    const minReadyMs = context.minReadySeconds * 1_000;
    let nextDelayMs = Number.POSITIVE_INFINITY;
    if (minReadyMs > 0) {
      for (const pod of pods) {
        const transitionTime = stringValue(readyCondition(pod)?.lastTransitionTime);
        if (transitionTime === undefined) continue;
        const transition = Date.parse(transitionTime);
        if (!Number.isFinite(transition)) continue;
        const remaining = transition + minReadyMs - now;
        if (remaining > 0) nextDelayMs = Math.min(nextDelayMs, remaining);
      }
    }
    this.cancelAvailabilityReconcile(context.target, context.object);
    if (!Number.isFinite(nextDelayMs) || this.queue === undefined) return;
    const delay = Math.min(Math.max(1, Math.ceil(nextDelayMs)), 2_147_483_647);
    const timer = setTimeout(() => {
      this.availabilityTimers.delete(key);
      if (this.queue !== undefined) void this.queue.request(context.namespace);
    }, delay);
    this.availabilityTimers.set(key, timer);
  }

  private cancelAvailabilityReconcile(target: ControllerTarget, object: KubernetesObject): void {
    const key = controllerKey(target, object);
    const timer = this.availabilityTimers.get(key);
    if (timer === undefined) return;
    clearTimeout(timer);
    this.availabilityTimers.delete(key);
  }
}
