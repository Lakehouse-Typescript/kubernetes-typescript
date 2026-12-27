import { getLabel } from "../api/label-selector-validation.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";
import { ControllerObjectIndex, isOwnerKind } from "./controller-object-index.js";
import { record } from "../api/json.js";
import { ApiError, isNamespaceTerminating } from "../api/errors.js";
import { toleratesTaint } from "../api/taint-toleration.js";
import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { requestPodDeletion, type PodDeletionHandler } from "./pod-deletion.js";
import { RetryBackoff } from "./retry-backoff.js";
import { parallelBatch, slowStartBatch } from "./slow-start-batch.js";
import { controllerPodTemplateHash, workloadRevisionData } from "./workload-hash.js";

type RecordValue = Record<string, unknown>;

const daemonSetHashLabel = "controller-revision-hash";
const controllerRevisionHashLabel = "controller.kubernetes.io/hash";
const failedPodInitialBackoffMs = 1_000;
const failedPodMaximumBackoffMs = 15 * 60_000;
const daemonSetControllerTolerations = [
  { key: "node.kubernetes.io/not-ready", effect: "NoExecute" },
  { key: "node.kubernetes.io/unreachable", effect: "NoExecute" },
  { key: "node.kubernetes.io/disk-pressure", effect: "NoSchedule" },
  { key: "node.kubernetes.io/memory-pressure", effect: "NoSchedule" },
  { key: "node.kubernetes.io/pid-pressure", effect: "NoSchedule" },
  { key: "node.kubernetes.io/unschedulable", effect: "NoSchedule" },
];

interface DaemonSetResources {
  daemonSets: ResourceDefinition;
  pods: ResourceDefinition;
  nodes: ResourceDefinition;
  revisions: ResourceDefinition;
}

interface DaemonSetContext {
  object: KubernetesObject;
  name: string;
  namespace: string;
  uid: string;
  generation: number;
  minReadySeconds: number;
  revisionHistoryLimit: number;
  selector: RecordValue;
  selectorMatches: (labels: Record<string, string>) => boolean;
  template: RecordValue;
  podSpec: RecordValue;
}

interface NodePlacement {
  shouldRun: boolean;
  shouldContinue: boolean;
}

interface RolloutBounds {
  maxUnavailable: number;
  maxSurge: number;
  strategy: "RollingUpdate" | "OnDelete";
}

interface CurrentRevisionResult {
  revision: KubernetesObject;
  collisionCount: number | undefined;
}


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function objectName(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.name);
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.namespace);
}

function replaceClaimedObject(objects: KubernetesObject[], index: ControllerObjectIndex | undefined, previous: KubernetesObject, next: KubernetesObject): void {
  if (index !== undefined) index.replace(previous, next);
  else {
    const position = objects.indexOf(previous);
    if (position >= 0) objects[position] = next;
  }
}

function stringMap(value: unknown): Record<string, string> {
  const result: Record<string, string> = {};
  const source = record(value);
  if (source === undefined) return result;
  for (const [key, entry] of Object.entries(source)) {
    if (typeof entry === "string") result[key] = entry;
  }
  return result;
}

function selectorExpressionMatches(labels: Record<string, string>, expression: unknown): boolean {
  const item = record(expression);
  const key = stringValue(item?.key);
  const operator = stringValue(item?.operator);
  if (key === undefined || operator === undefined) return false;
  const values = Array.isArray(item?.values)
    ? item.values.filter((value): value is string => typeof value === "string")
    : [];
  const actual = getLabel(labels, key);
  switch (operator) {
    case "In": return actual !== undefined && values.includes(actual);
    case "NotIn": return actual === undefined || !values.includes(actual);
    case "Exists": return actual !== undefined;
    case "DoesNotExist": return actual === undefined;
    default: return false;
  }
}

function labelSelectorMatches(selector: RecordValue, labels: Record<string, string>): boolean {
  const matchLabels = stringMap(selector.matchLabels);
  const expressions = Array.isArray(selector.matchExpressions) ? selector.matchExpressions : [];
  return Object.entries(matchLabels).every(([key, value]) => labels[key] === value) &&
    expressions.every((expression) => selectorExpressionMatches(labels, expression));
}

function contextFor(object: KubernetesObject): DaemonSetContext {
  const name = objectName(object);
  const namespace = objectNamespace(object);
  const uid = stringValue(object.metadata.uid);
  const spec = record(object.spec);
  const selector = record(spec?.selector);
  const template = record(spec?.template);
  const templateSpec = record(template?.spec);
  if (name === undefined || namespace === undefined || uid === undefined) {
    throw new Error("DaemonSet must have a name, namespace, and UID");
  }
  if (spec === undefined || selector === undefined || template === undefined || templateSpec === undefined) {
    throw new Error("DaemonSet " + namespace + "/" + name + " has an incomplete spec");
  }
  const labels = stringMap(record(template.metadata)?.labels);
  const matches = (candidate: Record<string, string>): boolean => labelSelectorMatches(selector, candidate);
  if (!matches(labels)) throw new Error("DaemonSet " + namespace + "/" + name + " selector does not match its pod template");
  const matchLabels = record(selector.matchLabels);
  const expressions = selector.matchExpressions;
  if ((!matchLabels || Object.keys(matchLabels).length === 0) && (!Array.isArray(expressions) || expressions.length === 0)) {
    throw new Error("DaemonSet " + namespace + "/" + name + " selector must not be empty");
  }
  const integer = (value: unknown, fallback: number): number =>
    typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : fallback;
  return {
    object,
    name,
    namespace,
    uid,
    generation: typeof object.metadata.generation === "number" ? object.metadata.generation : 1,
    minReadySeconds: integer(spec.minReadySeconds, 0),
    revisionHistoryLimit: integer(spec.revisionHistoryLimit, 10),
    selector,
    selectorMatches: matches,
    template,
    podSpec: withDefaultDaemonTolerations(templateSpec),
  };
}

function controllerReference(object: KubernetesObject | undefined): OwnerReference | undefined {
  if (object === undefined || !Array.isArray(object.metadata.ownerReferences)) return undefined;
  return object.metadata.ownerReferences.find((reference) => record(reference)?.controller === true) as OwnerReference | undefined;
}

function ownedByDaemonSet(object: KubernetesObject, context: DaemonSetContext): boolean {
  const reference = controllerReference(object);
  return isOwnerKind(reference, "apps", "DaemonSet") && reference.name === context.name && reference.uid === context.uid;
}

function daemonSetReference(context: DaemonSetContext): OwnerReference {
  return {
    apiVersion: "apps/v1",
    kind: "DaemonSet",
    name: context.name,
    uid: context.uid,
    controller: true,
    blockOwnerDeletion: true,
  };
}

function withDaemonSetReference(object: KubernetesObject, context: DaemonSetContext): KubernetesObject {
  const updated = structuredClone(object);
  const references = Array.isArray(updated.metadata.ownerReferences)
    ? updated.metadata.ownerReferences.filter((reference) => record(reference)?.controller !== true)
    : [];
  updated.metadata.ownerReferences = [...references, daemonSetReference(context)];
  return updated;
}

function withoutDaemonSetReference(object: KubernetesObject, context: DaemonSetContext): KubernetesObject {
  const updated = structuredClone(object);
  const references = updated.metadata.ownerReferences!.filter((reference) => {
    const candidate = record(reference);
    return candidate?.controller !== true || candidate.kind !== "DaemonSet" ||
      candidate.name !== context.name || candidate.uid !== context.uid;
  });
  if (references.length === 0) delete updated.metadata.ownerReferences;
  else updated.metadata.ownerReferences = references as OwnerReference[];
  return updated;
}

function stringLabels(object: KubernetesObject): Record<string, string> {
  return stringMap(object.metadata.labels);
}

function podIsTerminal(pod: KubernetesObject): boolean {
  const phase = record(pod.status)?.phase;
  return phase === "Succeeded" || phase === "Failed";
}

function podIsReady(pod: KubernetesObject): boolean {
  const conditions = record(pod.status)?.conditions;
  return Array.isArray(conditions) && conditions.some((condition) => {
    const item = record(condition);
    return item?.type === "Ready" && item.status === "True";
  });
}

function podIsAvailable(pod: KubernetesObject, minReadySeconds: number, now: number): boolean {
  if (!podIsReady(pod)) return false;
  if (minReadySeconds <= 0) return true;
  const conditions = record(pod.status)!.conditions as unknown[];
  const condition = conditions.find((entry) => record(entry)?.type === "Ready");
  const transitionTime = stringValue(record(condition)?.lastTransitionTime);
  if (transitionTime === undefined) return false;
  const timestamp = Date.parse(transitionTime);
  return Number.isFinite(timestamp) && now - timestamp >= minReadySeconds * 1_000;
}

function podNodeName(pod: KubernetesObject): string | undefined {
  return stringValue(record(pod.spec)?.nodeName);
}

function podRevision(pod: KubernetesObject): string | undefined {
  return stringValue(record(pod.metadata.labels)?.[daemonSetHashLabel]);
}

function activePods(pods: KubernetesObject[]): KubernetesObject[] {
  return pods.filter((pod) => pod.metadata.deletionTimestamp === undefined && !podIsTerminal(pod));
}

function nodeSelectorMatches(podSpec: RecordValue, node: KubernetesObject): boolean {
  const selector = record(podSpec.nodeSelector) ?? {};
  const labels = stringMap(node.metadata.labels);
  return Object.entries(selector).every(([key, value]) =>
    typeof value === "string" && labels[key] === value);
}

function nodeRequirementMatches(labels: Record<string, string>, expression: unknown): boolean {
  const item = record(expression);
  const key = stringValue(item?.key);
  const operator = stringValue(item?.operator);
  if (key === undefined || operator === undefined) return false;
  const values = Array.isArray(item?.values)
    ? item.values.filter((value): value is string => typeof value === "string")
    : [];
  const actual = getLabel(labels, key);
  switch (operator) {
    case "In": return actual !== undefined && values.includes(actual);
    case "NotIn": return actual === undefined || !values.includes(actual);
    case "Exists": return actual !== undefined;
    case "DoesNotExist": return actual === undefined;
    case "Gt": return actual !== undefined && values.length === 1 && Number(actual) > Number(values[0]);
    case "Lt": return actual !== undefined && values.length === 1 && Number(actual) < Number(values[0]);
    default: return false;
  }
}

function requiredNodeAffinityMatches(podSpec: RecordValue, node: KubernetesObject): boolean {
  const affinity = record(podSpec.affinity);
  const nodeAffinity = record(affinity?.nodeAffinity);
  const required = record(nodeAffinity?.requiredDuringSchedulingIgnoredDuringExecution);
  if (required === undefined) return true;
  const terms = Array.isArray(required.nodeSelectorTerms) ? required.nodeSelectorTerms : [];
  if (terms.length === 0) return false;
  const labels = stringMap(node.metadata.labels);
  const name = objectName(node)!;
  return terms.some((rawTerm) => {
    const term = record(rawTerm);
    if (term === undefined) return false;
    const expressions = Array.isArray(term.matchExpressions) ? term.matchExpressions : [];
    const fields = Array.isArray(term.matchFields) ? term.matchFields : [];
    if (expressions.length === 0 && fields.length === 0) return false;
    return expressions.every((expression) => nodeRequirementMatches(labels, expression)) &&
      fields.every((rawField) => {
        const field = record(rawField);
        return field?.key === "metadata.name" &&
          nodeRequirementMatches({ "metadata.name": name }, field);
      });
  });
}

function withDefaultDaemonTolerations(spec: RecordValue): RecordValue {
  const updated = structuredClone(spec);
  const tolerations = Array.isArray(updated.tolerations)
    ? updated.tolerations.filter((value) => record(value) !== undefined).map((value) => structuredClone(record(value) as RecordValue))
    : [];
  const addOrUpdate = (key: string, effect: string): void => {
    const index = tolerations.findIndex((value) => value.key === key && value.effect === effect);
    const toleration = { key, operator: "Exists", effect };
    if (index < 0) tolerations.push(toleration);
    else tolerations[index] = toleration;
  };
  for (const item of daemonSetControllerTolerations) addOrUpdate(item.key, item.effect);
  if (updated.hostNetwork === true) addOrUpdate("node.kubernetes.io/network-unavailable", "NoSchedule");
  updated.tolerations = tolerations;
  return updated;
}

function tolerates(taint: RecordValue, podSpec: RecordValue, comparisonOperators: boolean): boolean {
  const tolerations = podSpec.tolerations as unknown[];
  return tolerations.some((raw) => toleratesTaint(record(raw)!, taint, comparisonOperators));
}

function nodePlacement(context: DaemonSetContext, node: KubernetesObject, comparisonOperators: boolean): NodePlacement {
  const podSpec = context.podSpec;
  const requestedNode = stringValue(podSpec.nodeName);
  const name = objectName(node);
  if (requestedNode !== undefined && requestedNode !== "" && requestedNode !== name) {
    return { shouldRun: false, shouldContinue: false };
  }
  if (!nodeSelectorMatches(podSpec, node) || !requiredNodeAffinityMatches(podSpec, node)) {
    return { shouldRun: false, shouldContinue: false };
  }
  const taints = Array.isArray(record(node.spec)?.taints) ? record(node.spec)?.taints as unknown[] : [];
  const unmatchedNoExecute = taints.some((raw) => {
    const taint = record(raw);
    return taint !== undefined && taint.effect === "NoExecute" && !tolerates(taint, podSpec, comparisonOperators);
  });
  if (unmatchedNoExecute) return { shouldRun: false, shouldContinue: false };
  const unmatchedSchedule = taints.some((raw) => {
    const taint = record(raw);
    return taint !== undefined &&
      (taint.effect === "NoSchedule" || taint.effect === "NoExecute") &&
      !tolerates(taint, podSpec, comparisonOperators);
  });
  if (unmatchedSchedule) return { shouldRun: false, shouldContinue: true };
  return { shouldRun: true, shouldContinue: true };
}

function revisionName(prefix: string, hash: string): string {
  const suffix = "-" + hash;
  return prefix.slice(0, 253 - suffix.length) + suffix;
}

function parseIntOrPercent(value: unknown, base: number, fallback: number): number {
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value !== "string") return fallback;
  const match = /^(\d+)%$/.exec(value);
  if (match === null) return fallback;
  const percentage = Number(match[1]);
  return Math.ceil(base * percentage / 100);
}

function rolloutBounds(context: DaemonSetContext, desiredNodeCount: number): RolloutBounds {
  const spec = record(context.object.spec)!;
  const strategy = record(spec.updateStrategy) ?? {};
  const strategyType = strategy.type === "OnDelete" ? "OnDelete" : "RollingUpdate";
  const rolling = record(strategy.rollingUpdate) ?? {};
  const maxUnavailable = parseIntOrPercent(rolling.maxUnavailable, desiredNodeCount, 1);
  const maxSurge = parseIntOrPercent(rolling.maxSurge, desiredNodeCount, 0);
  return {
    strategy: strategyType,
    maxUnavailable: Math.min(desiredNodeCount, maxUnavailable),
    maxSurge,
  };
}

function revisionValue(revision: KubernetesObject): number {
  const value = revision.revision;
  return typeof value === "number" && Number.isSafeInteger(value) ? value : 0;
}

function revisionData(template: RecordValue): RecordValue {
  return workloadRevisionData(template);
}

function sameRevisionData(revision: KubernetesObject, data: RecordValue): boolean {
  return isDeepStrictEqual(revision.data, data);
}

function revisionHash(revision: KubernetesObject): string {
  const labels = record(revision.metadata.labels);
  const hash = stringValue(labels?.[daemonSetHashLabel]) ??
    stringValue(labels?.[controllerRevisionHashLabel]);
  if (hash !== undefined) return hash;
  const name = objectName(revision)!;
  return name.slice(name.lastIndexOf("-") + 1);
}

function controllerRevisionOwner(context: DaemonSetContext): OwnerReference {
  return daemonSetReference(context);
}

function podReadyCondition(pod: KubernetesObject): RecordValue | undefined {
  const conditions = record(pod.status)!.conditions as unknown[];
  return conditions.find((condition) => {
    const item = record(condition);
    return item?.type === "Ready" && item.status === "True";
  }) as RecordValue | undefined;
}

function compareCreationTime(left: KubernetesObject, right: KubernetesObject): number {
  return (Date.parse(stringValue(left.metadata.creationTimestamp) ?? "") || 0) -
    (Date.parse(stringValue(right.metadata.creationTimestamp) ?? "") || 0);
}

export interface DaemonSetControllerOptions {
  onError?: (error: unknown) => void;
  resyncIntervalMs?: number;
  deletePod?: PodDeletionHandler;
}

export class DaemonSetController {
  private readonly onError: (error: unknown) => void;
  private readonly objects: ObjectReconciler;
  private readonly resyncIntervalMs: number;
  private readonly deletePodRequest: PodDeletionHandler | undefined;
  private queue: NamespacedReconcileQueue | undefined;
  private readonly availabilityTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly failedPodBackoff = new RetryBackoff(failedPodInitialBackoffMs, failedPodMaximumBackoffMs);

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: DaemonSetControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("daemon set controller reconciliation failed", error));
    this.objects = new ObjectReconciler((error) => this.onError(error));
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
    this.deletePodRequest = options.deletePod;
  }

  async run(signal: AbortSignal): Promise<void> {
    const daemonSets = this.registry.getByPlural("daemonsets", "apps", "v1");
    const pods = this.registry.getByPlural("pods", "", "v1");
    const nodes = this.registry.getByPlural("nodes", "", "v1");
    const revisions = this.registry.getByPlural("controllerrevisions", "apps", "v1");
    if (daemonSets === undefined || pods === undefined || nodes === undefined || revisions === undefined) return;
    const resources: DaemonSetResources = { daemonSets, pods, nodes, revisions };
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcile(resources, namespace), this.onError);
    this.queue = queue;
    this.objects.queue = queue;
    const resync = setInterval(() => {
      void queue.request();
    }, this.resyncIntervalMs);
    try {
      const watchers = [daemonSets, pods, nodes, revisions].map((resource) => this.watchResource(resource, queue, signal));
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
      onChange: (change) => queue.requestChange(change),
      onReconnect: () => queue.request(),
      onError: this.onError,
    });
  }

  private async reconcile(resources: DaemonSetResources, namespace?: string): Promise<void> {
    const [daemonSetList, podList, nodeList, revisionList] = await Promise.all([
      this.store.list(resources.daemonSets, namespace),
      this.store.list(resources.pods, namespace),
      this.store.list(resources.nodes),
      this.store.list(resources.revisions, namespace),
    ]);
    const daemonSets = daemonSetList.items
      .filter((object) => typeof object.metadata.uid === "string")
      .sort((left, right) =>
        objectNamespace(left)!.localeCompare(objectNamespace(right)!) ||
        objectName(left)!.localeCompare(objectName(right)!));
    const podIndex = daemonSets.length >= 4 ? new ControllerObjectIndex(podList.items, { owner: { apiGroup: "apps", kind: "DaemonSet" } }) : undefined;
    const revisionIndex = daemonSets.length >= 4 ? new ControllerObjectIndex(revisionList.items, { owner: { apiGroup: "apps", kind: "DaemonSet" } }) : undefined;
    await this.objects.each(daemonSets, (daemonSet) => daemonSet,
      (listed) => this.reconcileDaemonSet(listed, podList.items, nodeList.items, revisionList.items, resources, podIndex, revisionIndex));
  }

  private async reconcileDaemonSet(
    listed: KubernetesObject,
    allPods: KubernetesObject[],
    nodes: KubernetesObject[],
    revisions: KubernetesObject[],
    resources: DaemonSetResources,
    podIndex?: ControllerObjectIndex,
    revisionIndex?: ControllerObjectIndex,
  ): Promise<void> {
    const name = objectName(listed);
    const namespace = objectNamespace(listed);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(resources.daemonSets, namespace, name);
    if (current === undefined || current.metadata.uid !== listed.metadata.uid) return;
    // The garbage collector removes the dependents of a deleted DaemonSet.
    if (current.metadata.deletionTimestamp !== undefined) return;
    const context = contextFor(current);
    const ownedPods = await this.claimPods(context, allPods, resources, podIndex);
    const ownedRevisions = await this.claimRevisions(context, revisions, resources, revisionIndex);
    const revisionResult = await this.ensureCurrentRevision(context, ownedRevisions, resources.revisions);
    const currentRevision = revisionResult.revision;
    const hash = revisionHash(currentRevision);
    const placements = new Map<KubernetesObject, NodePlacement>();
    for (const node of nodes) {
      if (objectName(node) !== undefined) placements.set(node, nodePlacement(context, node, this.registry.taintTolerationComparisonOperators));
    }
    // Status still reports progress when quota or admission rejects a Pod.
    let manageError: unknown;
    try {
      await this.managePods(context, ownedPods, nodes, hash, resources.pods, placements);
    } catch (error) {
      manageError = error;
    }
    await this.updateStatus(context, ownedPods, nodes, hash, revisionResult.collisionCount, resources, placements);
    if (manageError !== undefined) throw manageError;
    await this.cleanupRevisionHistory(context, currentRevision, ownedRevisions, ownedPods, resources.revisions);
  }

  private async claimPods(
    context: DaemonSetContext,
    allPods: KubernetesObject[],
    resources: DaemonSetResources,
    index?: ControllerObjectIndex,
  ): Promise<KubernetesObject[]> {
    const owned: KubernetesObject[] = [];
    for (const pod of index?.candidates(context.namespace, context.uid) ?? allPods) {
      if (objectNamespace(pod) !== context.namespace) continue;
      const owner = controllerReference(pod);
      if (ownedByDaemonSet(pod, context)) {
        if (context.selectorMatches(stringLabels(pod))) owned.push(pod);
        else {
          const released = withoutDaemonSetReference(pod, context);
          const saved = await this.store.update(resources.pods, released, pod.metadata.resourceVersion);
          replaceClaimedObject(allPods, index, pod, saved);
        }
        continue;
      }
      if (owner !== undefined || !context.selectorMatches(stringLabels(pod)) ||
        pod.metadata.deletionTimestamp !== undefined || context.object.metadata.deletionTimestamp !== undefined) continue;
      const latest = await this.store.get(resources.daemonSets, context.namespace, context.name);
      if (latest === undefined || latest.metadata.uid !== context.uid || latest.metadata.deletionTimestamp !== undefined) continue;
      const saved = await this.store.update(
        resources.pods,
        withDaemonSetReference(pod, context),
        pod.metadata.resourceVersion,
      );
      replaceClaimedObject(allPods, index, pod, saved);
      owned.push(saved);
    }
    return owned;
  }

  private async claimRevisions(
    context: DaemonSetContext,
    allRevisions: KubernetesObject[],
    resources: DaemonSetResources,
    index?: ControllerObjectIndex,
  ): Promise<KubernetesObject[]> {
    const owned: KubernetesObject[] = [];
    for (const revision of index?.candidates(context.namespace, context.uid) ?? allRevisions) {
      if (objectNamespace(revision) !== context.namespace) continue;
      const owner = controllerReference(revision);
      if (ownedByDaemonSet(revision, context)) {
        owned.push(revision);
        continue;
      }
      if (owner !== undefined || revision.metadata.deletionTimestamp !== undefined) continue;
      const labels = stringLabels(revision);
      if (!context.selectorMatches(labels)) continue;
      const latest = await this.store.get(resources.daemonSets, context.namespace, context.name);
      if (latest === undefined || latest.metadata.uid !== context.uid || latest.metadata.deletionTimestamp !== undefined) continue;
      const saved = await this.store.update(
        resources.revisions,
        withDaemonSetReference(revision, context),
        revision.metadata.resourceVersion,
      );
      replaceClaimedObject(allRevisions, index, revision, saved);
      owned.push(saved);
    }
    return owned;
  }

  private async ensureCurrentRevision(
    context: DaemonSetContext,
    revisions: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<CurrentRevisionResult> {
    const data = revisionData(context.template);
    const maximumRevision = revisions.reduce((maximum, revision) => Math.max(maximum, revisionValue(revision)), 0);
    const matching = revisions
      .filter((revision) => sameRevisionData(revision, data) && revision.metadata.deletionTimestamp === undefined)
      .sort((left, right) => revisionValue(right) - revisionValue(left))[0];
    if (matching !== undefined) {
      const revision = revisionValue(matching) < maximumRevision ? maximumRevision + 1 : revisionValue(matching);
      const current = revisionValue(matching);
      let saved = matching;
      if (revision !== current) {
        const updated = structuredClone(matching);
        updated.revision = revision;
        saved = await this.store.update(resource, updated, matching.metadata.resourceVersion);
      }
      return {
        revision: saved,
        collisionCount: typeof record(context.object.status)?.collisionCount === "number"
          ? Number(record(context.object.status)?.collisionCount)
          : undefined,
      };
    }
    let collisionCount: number | undefined = typeof record(context.object.status)?.collisionCount === "number"
      ? Number(record(context.object.status)?.collisionCount)
      : undefined;
    const templateLabels = stringMap(record(context.template.metadata)?.labels);
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const hash = controllerPodTemplateHash(context.template, collisionCount);
      const name = revisionName(context.name, hash);
      const occupant = await this.store.get(resource, context.namespace, name);
      if (occupant !== undefined) {
        if (sameRevisionData(occupant, data) && ownedByDaemonSet(occupant, context)) {
          return { revision: occupant, collisionCount };
        }
        if (
          sameRevisionData(occupant, data) &&
          controllerReference(occupant) === undefined &&
          context.selectorMatches(stringLabels(occupant))
        ) {
          const adopted = await this.store.update(
            resource,
            withDaemonSetReference(occupant, context),
            occupant.metadata.resourceVersion,
          );
          return { revision: adopted, collisionCount };
        }
        collisionCount = (collisionCount ?? 0) + 1;
        continue;
      }
      const labels = {
        ...templateLabels,
        [daemonSetHashLabel]: hash,
      };
      const revision: KubernetesObject = {
        apiVersion: "apps/v1",
        kind: "ControllerRevision",
        metadata: {
          name,
          namespace: context.namespace,
          labels,
          ...(context.object.metadata.annotations === undefined ? {} : { annotations: structuredClone(context.object.metadata.annotations) }),
          ownerReferences: [controllerRevisionOwner(context)],
        },
        data,
        revision: maximumRevision + 1,
      };
      try {
        return { revision: await this.store.create(resource, revision), collisionCount };
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
        const existing = await this.store.get(resource, context.namespace, name);
        if (existing !== undefined && sameRevisionData(existing, data) && ownedByDaemonSet(existing, context)) {
          return { revision: existing, collisionCount };
        }
        if (
          existing !== undefined &&
          sameRevisionData(existing, data) &&
          controllerReference(existing) === undefined &&
          context.selectorMatches(stringLabels(existing))
        ) {
          const adopted = await this.store.update(
            resource,
            withDaemonSetReference(existing, context),
            existing.metadata.resourceVersion,
          );
          return { revision: adopted, collisionCount };
        }
        collisionCount = (collisionCount ?? 0) + 1;
      }
    }
    throw new Error("could not allocate a ControllerRevision for DaemonSet " + context.name);
  }

  private async managePods(
    context: DaemonSetContext,
    pods: KubernetesObject[],
    nodes: KubernetesObject[],
    currentHash: string,
    podResource: ResourceDefinition,
    placements: ReadonlyMap<KubernetesObject, NodePlacement>,
  ): Promise<void> {
    const nodeByName = new Map(nodes.flatMap((node) => {
      const name = objectName(node);
      return name === undefined ? [] : [[name, node] as const];
    }));
    const deletions = new Set<KubernetesObject>();
    const creations: KubernetesObject[] = [];
    const groups = new Map<string, KubernetesObject[]>();
    for (const pod of pods) {
      const name = podNodeName(pod);
      if (name === undefined || name === "") {
        deletions.add(pod);
        continue;
      }
      const group = groups.get(name) ?? [];
      group.push(pod);
      groups.set(name, group);
    }
    for (const [name, group] of groups) {
      const node = nodeByName.get(name);
      const placement = node === undefined ? undefined : placements.get(node);
      if (placement === undefined || !placement.shouldContinue) {
        for (const pod of group) {
          if (pod.metadata.deletionTimestamp === undefined) deletions.add(pod);
        }
      }
    }

    const desiredNodes = [...nodeByName.entries()]
      .filter(([, node]) => placements.get(node)?.shouldRun === true)
      .map(([name, node]) => ({ name, node }));
    const bounds = rolloutBounds(context, desiredNodes.length);
    const now = Date.now();
    let unavailable = desiredNodes.filter(({ name }) => {
      const ready = activePods(groups.get(name) ?? []).some((pod) =>
        podIsAvailable(pod, context.minReadySeconds, now));
      return !ready;
    }).length;
    let surgeUsed = desiredNodes.reduce((sum, { name }) => {
      const count = (groups.get(name) ?? []).filter((pod) => !podIsTerminal(pod)).length;
      return sum + Math.max(0, count - 1);
    }, 0);
    const noOldRevision = !pods.some((pod) =>
      podRevision(pod) !== currentHash && !podIsTerminal(pod));

    for (const { name, node } of desiredNodes) {
      const group = groups.get(name) ?? [];
      let backingOff = false;
      for (const terminal of group.filter((pod) => pod.metadata.deletionTimestamp === undefined && podIsTerminal(pod))) {
        // A kubelet can reject every replacement, so failed Pods are replaced with backoff as upstream does.
        if (record(terminal.status)?.phase === "Failed") {
          const key = [context.uid, context.generation, name].join("/"), delay = this.failedPodBackoff.remaining(key);
          if (delay > 0) {
            backingOff = true;
            this.queue?.requestAfter(context.namespace, delay);
            continue;
          }
          this.failedPodBackoff.next(key);
        }
        deletions.add(terminal);
      }
      const active = activePods(group).sort(compareCreationTime);
      const updated = active.filter((pod) => podRevision(pod) === currentHash);
      const old = active.filter((pod) => podRevision(pod) !== currentHash);
      if (bounds.strategy === "OnDelete") {
        if (active.length === 0 && !backingOff && !group.some((pod) => pod.metadata.deletionTimestamp !== undefined)) creations.push(node);
        for (const extra of active.slice(1)) deletions.add(extra);
        continue;
      }
      if (updated.length > 0) {
        const newPod = updated[0] as KubernetesObject;
        if (podIsAvailable(newPod, context.minReadySeconds, now)) {
          for (const oldPod of old) deletions.add(oldPod);
        }
        for (const duplicate of updated.slice(1)) deletions.add(duplicate);
        continue;
      }
      if (old.length === 0) {
        if (backingOff) continue;
        if (group.some((pod) => pod.metadata.deletionTimestamp !== undefined) && bounds.maxSurge === 0) continue;
        if (noOldRevision || group.length === 0 || bounds.maxSurge > 0 && surgeUsed < bounds.maxSurge) {
          creations.push(node);
          if (group.length > 0) surgeUsed += 1;
        }
        continue;
      }
      const oldAvailable = old.some((pod) => podIsAvailable(pod, context.minReadySeconds, now));
      if (bounds.maxSurge > 0 && surgeUsed < bounds.maxSurge) {
        creations.push(node);
        surgeUsed += 1;
        continue;
      }
      if (!oldAvailable || unavailable < bounds.maxUnavailable) {
        deletions.add(old[0] as KubernetesObject);
        if (oldAvailable) unavailable += 1;
      }
    }
    const victims = [...deletions];
    await parallelBatch(victims.length, (index) => this.deleteObject(victims[index]!, podResource));
    let terminating = false;
    await slowStartBatch(creations.length, async (index) => {
      if (!(await this.createDaemonPod(context, creations[index]!, currentHash, podResource))) terminating = true;
    }, () => Promise.resolve(!terminating));
  }

  private async createDaemonPod(
    context: DaemonSetContext,
    node: KubernetesObject,
    revision: string,
    resource: ResourceDefinition,
  ): Promise<boolean> {
    const templateMetadata = record(context.template.metadata) ?? {};
    const labels = stringMap(templateMetadata.labels);
    labels[daemonSetHashLabel] = revision;
    const annotations = stringMap(templateMetadata.annotations);
    const nodeName = objectName(node)!;
    const suffix = randomUUID().replaceAll("-", "").slice(0, 10);
    const maximumPrefixLength = 253 - suffix.length - 1;
    const prefix = (context.name + "-").slice(0, maximumPrefixLength);
    const spec = structuredClone(context.podSpec);
    spec.restartPolicy = typeof spec.restartPolicy === "string" ? spec.restartPolicy : "Always";
    const serviceAccountName = stringValue(spec.serviceAccountName) ??
      stringValue(spec.serviceAccount) ??
      "default";
    spec.serviceAccountName = serviceAccountName;
    spec.serviceAccount = serviceAccountName;
    spec.nodeName = nodeName;
    const templateReferences = Array.isArray(templateMetadata.ownerReferences)
      ? templateMetadata.ownerReferences.filter((reference) => record(reference)?.controller !== true)
      : [];
    const pod: KubernetesObject = {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name: prefix + suffix,
        namespace: context.namespace,
        uid: randomUUID(),
        creationTimestamp: new Date().toISOString(),
        labels,
        ...(Object.keys(annotations).length === 0 ? {} : { annotations }),
        ownerReferences: [...templateReferences, daemonSetReference(context)],
      },
      spec,
    };
    try {
      await this.store.create(resource, pod);
      return true;
    } catch (error) {
      if (isNamespaceTerminating(error)) return false;
      throw error;
    }
  }

  private async updateStatus(
    context: DaemonSetContext,
    pods: KubernetesObject[],
    nodes: KubernetesObject[],
    currentHash: string,
    collisionCount: number | undefined,
    resources: DaemonSetResources,
    placements: ReadonlyMap<KubernetesObject, NodePlacement>,
  ): Promise<void> {
    const groups = new Map<string, KubernetesObject[]>();
    for (const pod of pods) {
      const name = podNodeName(pod);
      if (name === undefined) continue;
      const group = groups.get(name) ?? [];
      group.push(pod);
      groups.set(name, group);
    }
    let desiredNumberScheduled = 0;
    let currentNumberScheduled = 0;
    let numberMisscheduled = 0;
    let numberReady = 0;
    let updatedNumberScheduled = 0;
    let numberAvailable = 0;
    const now = Date.now();
    for (const node of nodes) {
      const name = objectName(node);
      if (name === undefined) continue;
      const placement = placements.get(node)!;
      const scheduled = (groups.get(name) ?? []).filter((pod) =>
        !podIsTerminal(pod) && pod.metadata.deletionTimestamp === undefined);
      if (placement.shouldRun) {
        desiredNumberScheduled += 1;
        if (scheduled.length === 0) continue;
        currentNumberScheduled += 1;
        if (scheduled.some((pod) => podIsReady(pod))) numberReady += 1;
        if (scheduled.some((pod) => podIsAvailable(pod, context.minReadySeconds, now))) numberAvailable += 1;
        if (scheduled.some((pod) => podRevision(pod) === currentHash)) updatedNumberScheduled += 1;
      } else if ((groups.get(name) ?? []).some((pod) =>
        !podIsTerminal(pod) && pod.metadata.deletionTimestamp === undefined)) {
        numberMisscheduled += 1;
      }
    }
    const currentStatus = record(context.object.status) ?? {};
    const status: RecordValue = {
      observedGeneration: context.generation,
      desiredNumberScheduled,
      currentNumberScheduled,
      numberMisscheduled,
      numberReady,
      updatedNumberScheduled,
      numberAvailable,
      numberUnavailable: Math.max(0, desiredNumberScheduled - numberAvailable),
    };
    if (collisionCount !== undefined) status.collisionCount = collisionCount;
    if (Array.isArray(currentStatus.conditions)) status.conditions = structuredClone(currentStatus.conditions);
    const updated = structuredClone(context.object);
    updated.status = status;
    this.scheduleAvailabilityReconcile(context, pods);
    if (isDeepStrictEqual(context.object.status ?? {}, status)) return;
    await this.store.update(resources.daemonSets, updated, context.object.metadata.resourceVersion);
  }

  private scheduleAvailabilityReconcile(
    context: DaemonSetContext,
    pods: KubernetesObject[],
  ): void {
    const key = context.namespace + "/" + context.uid;
    const needsReconcile = context.minReadySeconds > 0 &&
      pods.some((pod) => podIsReady(pod) && !podIsAvailable(pod, context.minReadySeconds, Date.now()));
    const existing = this.availabilityTimers.get(key);
    if (!needsReconcile) {
      if (existing !== undefined) clearTimeout(existing);
      this.availabilityTimers.delete(key);
      return;
    }
    if (existing !== undefined) return;
    const transitionTimes = pods.flatMap((pod) => {
      if (!podIsReady(pod) || podIsAvailable(pod, context.minReadySeconds, Date.now())) return [];
      const timestamp = stringValue(podReadyCondition(pod)?.lastTransitionTime);
      const parsed = timestamp === undefined ? NaN : Date.parse(timestamp);
      return [Number.isFinite(parsed) ? parsed : Date.now()] as number[];
    });
    const earliestDue = Math.min(...transitionTimes) + context.minReadySeconds * 1_000;
    const delay = Math.min(2_147_483_647, Math.max(50, earliestDue - Date.now() + 50));
    const timer = setTimeout(() => {
      this.availabilityTimers.delete(key);
      void this.queue?.request(context.namespace);
    }, delay);
    this.availabilityTimers.set(key, timer);
  }

  private async cleanupRevisionHistory(
    context: DaemonSetContext,
    currentRevision: KubernetesObject,
    revisions: KubernetesObject[],
    pods: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<void> {
    const old = revisions
      .filter((revision) => revision.metadata.uid !== currentRevision.metadata.uid)
      .sort((left, right) => revisionValue(left) - revisionValue(right));
    // Like upstream cleanupHistory, keep revisions that live Pods still run, oldest revisions go first.
    const liveHashes = new Set(pods.map(podRevision));
    let excess = old.length - context.revisionHistoryLimit;
    for (const revision of old) {
      if (excess <= 0) break;
      if (liveHashes.has(revisionHash(revision))) continue;
      await this.deleteObject(revision, resource);
      excess -= 1;
    }
  }

  private async deleteObject(object: KubernetesObject, resource: ResourceDefinition): Promise<void> {
    const deletion = await requestPodDeletion(this.store, this.deletePodRequest, resource, object);
    if (deletion.handled) return;
    const namespace = objectNamespace(object);
    const name = objectName(object);
    if (namespace === undefined || name === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== object.metadata.uid) return;
    const finalizers = Array.isArray(current.metadata.finalizers) ? current.metadata.finalizers : [];
    if (current.metadata.deletionTimestamp === undefined && finalizers.length > 0) {
      const deleting = structuredClone(current);
      deleting.metadata.deletionTimestamp = new Date().toISOString();
      deleting.metadata.deletionGracePeriodSeconds = 0;
      await this.store.update(resource, deleting, current.metadata.resourceVersion);
      return;
    }
    if (current.metadata.deletionTimestamp === undefined || finalizers.length === 0) {
      await this.store.delete(resource, namespace, name, current.metadata.resourceVersion);
    }
  }
}
