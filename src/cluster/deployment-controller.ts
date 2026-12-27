import { getLabel } from "../api/label-selector-validation.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";
import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { sameBuiltinValue } from "../api/go-semantic-equality.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { controllerPodTemplateHash } from "./workload-hash.js";
import { controllerReference, ControllerObjectIndex, isOwnerKind } from "./controller-object-index.js";

type RecordValue = Record<string, unknown>;

const revisionAnnotation = "deployment.kubernetes.io/revision";
const revisionHistoryAnnotation = "deployment.kubernetes.io/revision-history";
const desiredReplicasAnnotation = "deployment.kubernetes.io/desired-replicas";
const maxReplicasAnnotation = "deployment.kubernetes.io/max-replicas";
const uniquePodLabel = "pod-template-hash";
const annotationsToSkip = new Set([
  "kubectl.kubernetes.io/last-applied-configuration", revisionAnnotation, revisionHistoryAnnotation,
  desiredReplicasAnnotation, maxReplicasAnnotation, "deprecated.deployment.rollback.to",
]);

interface DeploymentContext {
  object: KubernetesObject;
  name: string;
  namespace: string;
  uid: string;
  generation: number;
  replicas: number;
  minReadySeconds: number;
  progressDeadlineSeconds: number;
  revisionHistoryLimit: number;
  paused: boolean;
  selector: RecordValue;
  selectorMatches: (labels: Record<string, string>) => boolean;
  template: RecordValue;
  comparisonTemplate: RecordValue;
}

interface DeploymentResources {
  deployments: ResourceDefinition;
  replicaSets: ResourceDefinition;
  pods: ResourceDefinition;
}

interface NewReplicaSetResult {
  replicaSet?: KubernetesObject;
  collisionCount: number | undefined;
}


function objectName(object: KubernetesObject): string | undefined {
  return typeof object.metadata.name === "string" ? object.metadata.name : undefined;
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return typeof object.metadata.namespace === "string" ? object.metadata.namespace : undefined;
}

function stringMap(value: unknown, field: string): Record<string, string> {
  const source = record(value);
  if (source === undefined) {
    if (value === undefined || value === null) return {};
    throw new Error(field + " must be an object");
  }
  const result: Record<string, string> = {};
  for (const [key, entry] of Object.entries(source)) {
    if (typeof entry !== "string") throw new Error(field + "." + key + " must be a string");
    result[key] = entry;
  }
  return result;
}

function expressionMatches(labels: Record<string, string>, expression: unknown): boolean {
  const item = record(expression);
  const key = typeof item?.key === "string" ? item.key : "";
  const operator = typeof item?.operator === "string" ? item.operator : "";
  const values = Array.isArray(item?.values) ? item.values.filter((value): value is string => typeof value === "string") : [];
  const actual = getLabel(labels, key);
  switch (operator) {
    case "In": return actual !== undefined && values.includes(actual);
    case "NotIn": return actual === undefined || !values.includes(actual);
    case "Exists": return actual !== undefined;
    case "DoesNotExist": return actual === undefined;
    default: throw new Error("unsupported Deployment selector operator " + operator);
  }
}

function selectorMatches(selector: RecordValue, labels: Record<string, string>): boolean {
  const matchLabels = stringMap(selector.matchLabels, "spec.selector.matchLabels");
  const expressions = selector.matchExpressions;
  if (expressions !== undefined && !Array.isArray(expressions)) {
    throw new Error("spec.selector.matchExpressions must be an array");
  }
  return Object.entries(matchLabels).every(([key, value]) => labels[key] === value) &&
    (Array.isArray(expressions) ? expressions : []).every((expression) => expressionMatches(labels, expression));
}

function contextFor(object: KubernetesObject): DeploymentContext {
  const name = objectName(object);
  const namespace = objectNamespace(object);
  const uid = typeof object.metadata.uid === "string" ? object.metadata.uid : undefined;
  const spec = record(object.spec);
  const selector = record(spec?.selector);
  const template = record(spec?.template);
  const templateMetadata = record(template?.metadata) ?? {};
  const templateSpec = record(template?.spec);
  if (name === undefined || namespace === undefined || uid === undefined) {
    throw new Error("Deployment must have a name, namespace, and UID");
  }
  if (spec === undefined || selector === undefined || template === undefined || templateSpec === undefined) {
    throw new Error("Deployment " + namespace + "/" + name + " has an incomplete spec");
  }
  const matchLabels = stringMap(selector.matchLabels, "spec.selector.matchLabels");
  const expressions = selector.matchExpressions;
  if (expressions !== undefined && !Array.isArray(expressions)) {
    throw new Error("spec.selector.matchExpressions must be an array");
  }
  if (Object.keys(matchLabels).length === 0 && (!Array.isArray(expressions) || expressions.length === 0)) {
    throw new Error("Deployment " + namespace + "/" + name + " selector must not be empty");
  }
  const labels = stringMap(templateMetadata.labels, "spec.template.metadata.labels");
  const matches = (candidate: Record<string, string>): boolean => selectorMatches(selector, candidate);
  if (!matches(labels)) throw new Error("Deployment " + namespace + "/" + name + " selector does not match its pod template");
  const replicas = spec.replicas === undefined ? 1 : Number(spec.replicas);
  if (!Number.isSafeInteger(replicas) || replicas < 0) throw new Error("Deployment replicas must be a non-negative integer");
  const generation = typeof object.metadata.generation === "number" ? object.metadata.generation : 1;
  const integer = (value: unknown, fallback: number): number =>
    typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : fallback;
  return {
    object,
    name,
    namespace,
    uid,
    generation,
    replicas,
    minReadySeconds: integer(spec.minReadySeconds, 0),
    progressDeadlineSeconds: integer(spec.progressDeadlineSeconds, 600),
    revisionHistoryLimit: integer(spec.revisionHistoryLimit, 10),
    paused: spec.paused === true,
    selector,
    selectorMatches: matches,
    template,
    comparisonTemplate: templateWithoutHash(template),
  };
}

function ownedByDeployment(object: KubernetesObject, context: DeploymentContext): boolean {
  const reference = controllerReference(object);
  return isOwnerKind(reference, "apps", "Deployment") && reference.name === context.name && reference.uid === context.uid;
}

function ownerReference(context: DeploymentContext): OwnerReference {
  return {
    apiVersion: "apps/v1",
    kind: "Deployment",
    name: context.name,
    uid: context.uid,
    controller: true,
    blockOwnerDeletion: true,
  };
}

function withControllerReference(object: KubernetesObject, context: DeploymentContext): KubernetesObject {
  const updated = structuredClone(object);
  const references = Array.isArray(updated.metadata.ownerReferences)
    ? updated.metadata.ownerReferences.filter((reference) => record(reference)?.controller !== true)
    : [];
  updated.metadata.ownerReferences = [...references, ownerReference(context)];
  return updated;
}

function withoutControllerReference(object: KubernetesObject, context: DeploymentContext): KubernetesObject {
  const updated = structuredClone(object);
  const references = Array.isArray(updated.metadata.ownerReferences)
    ? updated.metadata.ownerReferences.filter((reference) => {
      const candidate = record(reference);
      return candidate?.controller !== true || candidate.kind !== "Deployment" ||
        candidate.name !== context.name || candidate.uid !== context.uid;
    })
    : [];
  if (references.length === 0) delete updated.metadata.ownerReferences;
  else updated.metadata.ownerReferences = references as OwnerReference[];
  return updated;
}

function labelsOf(object: KubernetesObject): Record<string, string> {
  return stringMap(object.metadata.labels, "metadata.labels");
}

function templateWithoutHash(template: RecordValue): RecordValue {
  const updated = { ...template };
  const metadata = { ...(record(template.metadata) ?? {}) };
  updated.metadata = metadata;
  const labels = stringMap(metadata.labels, "spec.template.metadata.labels");
  delete labels[uniquePodLabel];
  if (Object.keys(labels).length === 0) delete metadata.labels;
  else metadata.labels = labels;
  return updated;
}

function samePodTemplate(replicaSet: KubernetesObject, comparisonTemplate: RecordValue): boolean {
  const spec = record(replicaSet.spec);
  const candidate = record(spec?.template);
  return candidate !== undefined &&
    sameBuiltinValue("io.k8s.api.core.v1.PodTemplateSpec", templateWithoutHash(candidate), comparisonTemplate);
}

function revisionOf(object: KubernetesObject): bigint {
  const annotations = record(object.metadata.annotations);
  const revision = annotations?.[revisionAnnotation];
  if (typeof revision !== "string" || !/^\+?\d+$/.test(revision)) return 0n;
  const parsed = BigInt(revision);
  return parsed <= 9_223_372_036_854_775_807n ? parsed : 0n;
}

function compareRevisions(left: KubernetesObject, right: KubernetesObject): number {
  const a = revisionOf(left), b = revisionOf(right);
  return a === b ? 0 : a > b ? 1 : -1;
}

function maxRevisionOf(replicaSets: KubernetesObject[]): bigint {
  return replicaSets.reduce((maximum, replicaSet) => {
    const revision = revisionOf(replicaSet);
    return revision > maximum ? revision : maximum;
  }, 0n);
}

function deploymentAnnotations(context: DeploymentContext, existing?: KubernetesObject): Record<string, string> {
  const annotations = stringMap(existing?.metadata.annotations, "metadata.annotations");
  for (const [key, value] of Object.entries(stringMap(context.object.metadata.annotations, "metadata.annotations"))) {
    if (!annotationsToSkip.has(key)) annotations[key] = value;
  }
  return annotations;
}

function appendRevisionHistory(annotations: Record<string, string>, revision: string): void {
  const history = annotations[revisionHistoryAnnotation];
  const previous = history ? history.split(",") : [];
  let length = history ? history.length + revision.length + 1 : revision.length;
  let start = 0;
  while (length > 2000 && start < previous.length) length -= (previous[start++]?.length ?? 0) + 1;
  if (length <= 2000) annotations[revisionHistoryAnnotation] = [...previous.slice(start), revision].join(",");
}

function replicasOf(object: KubernetesObject): number {
  const value = record(object.spec)?.replicas;
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : 1;
}

function statusCount(object: KubernetesObject, key: string): number {
  const value = record(object.status)?.[key];
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

function replicaAnnotation(object: KubernetesObject, key: string): number | undefined {
  const value = record(object.metadata.annotations)?.[key];
  if (typeof value !== "string" || !/^\d+$/.test(value)) return undefined;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) && parsed <= 2_147_483_647 ? parsed : undefined;
}

function compareCreation(left: KubernetesObject, right: KubernetesObject): number {
  const time = (Date.parse(String(left.metadata.creationTimestamp ?? "")) || 0) -
    (Date.parse(String(right.metadata.creationTimestamp ?? "")) || 0);
  if (time !== 0) return time;
  const a = objectName(left) ?? "", b = objectName(right) ?? "";
  return a < b ? -1 : a > b ? 1 : 0;
}

function replicaSetName(deploymentName: string, hash: string): string {
  const suffix = "-" + hash;
  return deploymentName.slice(0, 253 - suffix.length) + suffix;
}

function parseIntOrPercent(value: unknown, base: number, roundUp: boolean, fallback: number): number {
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return value;
  if (typeof value !== "string") return fallback;
  const match = /^(\d+)%$/.exec(value);
  if (match === null) return fallback;
  const percentage = Number(match[1]);
  return roundUp ? Math.ceil(base * percentage / 100) : Math.floor(base * percentage / 100);
}

function rollingBounds(context: DeploymentContext): { surge: number; unavailable: number } {
  const strategy = record(record(context.object.spec)?.strategy);
  if (strategy?.type === "Recreate") return { surge: 0, unavailable: 0 };
  const rolling = record(strategy?.rollingUpdate);
  const surge = parseIntOrPercent(rolling?.maxSurge, context.replicas, true, Math.ceil(context.replicas * 0.25));
  let unavailable = parseIntOrPercent(rolling?.maxUnavailable, context.replicas, false, Math.floor(context.replicas * 0.25));
  if (surge === 0 && unavailable === 0) unavailable = 1;
  return { surge, unavailable: Math.min(context.replicas, unavailable) };
}

function deploymentCondition(
  conditions: unknown,
  type: string,
): RecordValue | undefined {
  if (!Array.isArray(conditions)) return undefined;
  return conditions.find((condition) => record(condition)?.type === type) as RecordValue | undefined;
}

function setCondition(
  conditions: RecordValue[],
  type: string,
  status: "True" | "False" | "Unknown",
  reason: string,
  message: string,
  now: string,
  forceUpdate = false,
): void {
  const index = conditions.findIndex((condition) => condition.type === type);
  const previous = index < 0 ? undefined : conditions[index];
  if (!forceUpdate && previous?.status === status && previous.reason === reason && previous.message === message) return;
  const condition: RecordValue = {
    type,
    status,
    reason,
    message,
    lastUpdateTime: now,
    lastTransitionTime: previous?.status === status && typeof previous.lastTransitionTime === "string"
      ? previous.lastTransitionTime
      : now,
  };
  if (index < 0) conditions.push(condition);
  else conditions[index] = condition;
}

function conditionTime(condition: RecordValue | undefined): number | undefined {
  const value = condition?.lastUpdateTime ?? condition?.lastTransitionTime;
  if (typeof value !== "string") return undefined;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function activePod(pod: KubernetesObject): boolean {
  const phase = record(pod.status)?.phase;
  return phase !== "Succeeded" && phase !== "Failed";
}

function ownerReplicaSetUid(pod: KubernetesObject): string | undefined {
  const reference = controllerReference(pod);
  return isOwnerKind(reference, "apps", "ReplicaSet") && typeof reference.uid === "string" ? reference.uid : undefined;
}

function indexActivePods(pods: KubernetesObject[]): ReadonlyMap<string, number> {
  const owners = new Map<string, number>();
  for (const pod of pods) {
    const uid = ownerReplicaSetUid(pod);
    if (uid === undefined || !activePod(pod)) continue;
    owners.set(uid, (owners.get(uid) ?? 0) + Number(pod.metadata.deletionTimestamp !== undefined));
  }
  return owners;
}

export interface DeploymentControllerOptions {
  onError?: (error: unknown) => void;
  resyncIntervalMs?: number;
}

export class DeploymentController {
  private readonly onError: (error: unknown) => void;
  private readonly objects: ObjectReconciler;
  private readonly resyncIntervalMs: number;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: DeploymentControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("deployment controller reconciliation failed", error));
    this.objects = new ObjectReconciler((error) => this.onError(error));
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
  }

  async run(signal: AbortSignal): Promise<void> {
    const deployments = this.registry.getByPlural("deployments", "apps", "v1");
    const replicaSets = this.registry.getByPlural("replicasets", "apps", "v1");
    const pods = this.registry.getByPlural("pods", "", "v1");
    if (deployments === undefined || replicaSets === undefined || pods === undefined) return;
    const resources: DeploymentResources = { deployments, replicaSets, pods };
    const queue = new NamespacedReconcileQueue(signal, (namespace, changed) => this.reconcile(resources, namespace, changed), this.onError);
    this.objects.queue = queue;
    const resync = setInterval(() => {
      void queue.request();
    }, this.resyncIntervalMs);
    try {
      const watchers = [deployments, replicaSets, pods].map((resource) => this.watchResource(resource, queue, signal));
      await queue.request();
      await Promise.all(watchers);
    } finally {
      clearInterval(resync);
    }
  }

  private async watchResource(resource: ResourceDefinition, queue: NamespacedReconcileQueue, signal: AbortSignal): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onInitial: (changes) => queue.requestInitial(changes),
      onChange: (change) => this.objects.requestChange(change, resource.kind !== "Deployment"),
      onReconnect: () => { void queue.request(); },
      onError: this.onError,
    });
  }

  private async reconcile(resources: DeploymentResources, namespace?: string, changed?: ReadonlySet<string>): Promise<void> {
    const [deploymentList, replicaSetList, podList] = await Promise.all([
      this.store.list(resources.deployments, namespace),
      this.store.list(resources.replicaSets, namespace),
      this.store.list(resources.pods, namespace, { metadataFields: ["ownerReferences", "deletionTimestamp"], statusFields: ["phase"] }),
    ]);
    // Pod changes carry a ReplicaSet UID. Resolve it from this pass's owner index.
    const affected = changed && new Set(changed);
    if (affected && changed) {
      for (const set of replicaSetList.items) {
        const owner = controllerReference(set)?.uid;
        if (owner && set.metadata.uid && changed.has(set.metadata.uid)) affected.add(owner);
      }
    }
    const deployments = deploymentList.items
      .filter((object) => typeof object.metadata.uid === "string" && (!affected || affected.has(object.metadata.uid)))
      .sort((left, right) =>
        (objectNamespace(left) ?? "").localeCompare(objectNamespace(right) ?? "") ||
        (objectName(left) ?? "").localeCompare(objectName(right) ?? ""));
    if (deployments.length === 0) return;
    const replicaSets = new ControllerObjectIndex(replicaSetList.items);
    const podStates = indexActivePods(podList.items);
    await this.objects.each(deployments, (deployment) => deployment,
      (listed) => this.reconcileDeployment(listed, replicaSets, podStates, resources),
      !changed || replicaSetList.items.some((set) => !controllerReference(set)) ? 1 : 5);
  }

  private async reconcileDeployment(
    listed: KubernetesObject,
    replicaSets: ControllerObjectIndex,
    podStates: ReadonlyMap<string, number>,
    resources: DeploymentResources,
  ): Promise<void> {
    const name = objectName(listed);
    const namespace = objectNamespace(listed);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(resources.deployments, namespace, name);
    if (current === undefined || current.metadata.uid !== listed.metadata.uid) return;
    if (current.metadata.deletionTimestamp !== undefined) return;
    const context = contextFor(current);
    const claimed = await this.claimReplicaSets(context, replicaSets, resources);

    let newReplicaSet = claimed
      .filter((replicaSet) =>
        replicaSet.metadata.deletionTimestamp === undefined &&
        samePodTemplate(replicaSet, context.comparisonTemplate))
      .sort((left, right) => compareRevisions(right, left))[0];
    let collisionCount: number | undefined = typeof record(current.status)?.collisionCount === "number"
      ? Number(record(current.status)?.collisionCount)
      : undefined;
    const strategy = record(record(current.spec)?.strategy);
    const strategyType = typeof strategy?.type === "string" ? strategy.type : "RollingUpdate";
    const scalingEvent = claimed.some((replicaSet) => {
      const desired = replicaAnnotation(replicaSet, desiredReplicasAnnotation);
      return replicasOf(replicaSet) > 0 && desired !== undefined && desired !== context.replicas;
    });
    if ((!context.paused && !scalingEvent && (strategyType === "RollingUpdate" || strategyType === "Recreate")) ||
      (newReplicaSet !== undefined && (context.paused || scalingEvent))) {
      const result = await this.ensureNewReplicaSet(context, claimed, newReplicaSet, resources.replicaSets, collisionCount);
      newReplicaSet = result.replicaSet;
      collisionCount = result.collisionCount;
    }

    const oldReplicaSets = claimed.filter((replicaSet) => replicaSet.metadata.uid !== newReplicaSet?.metadata.uid);
    const revision = newReplicaSet === undefined ? undefined : String(revisionOf(newReplicaSet));
    if (context.paused || scalingEvent) {
      await this.reconcileScaling(context, newReplicaSet, oldReplicaSets, resources.replicaSets);
    } else if (newReplicaSet !== undefined) {
      if (strategyType === "Recreate") {
        await this.reconcileRecreate(context, newReplicaSet, oldReplicaSets, podStates, resources.replicaSets);
      } else {
        await this.reconcileRollingUpdate(context, newReplicaSet, oldReplicaSets, resources.replicaSets);
      }
    }

    const allReplicas = claimed.reduce((sum, item) => sum + statusCount(item, "replicas"), 0);
    const available = claimed.reduce((sum, item) => sum + statusCount(item, "availableReplicas"), 0);
    const complete = newReplicaSet !== undefined && replicasOf(newReplicaSet) === context.replicas &&
      statusCount(newReplicaSet, "replicas") === context.replicas && allReplicas === context.replicas &&
      available === context.replicas && oldReplicaSets.every((item) => replicasOf(item) === 0);
    if (context.paused || (!scalingEvent && complete)) {
      await this.cleanupHistory(context, oldReplicaSets, resources.replicaSets);
    }
    await this.updateStatus(context, claimed, newReplicaSet, podStates, collisionCount, revision, resources.deployments);
  }

  private async claimReplicaSets(
    context: DeploymentContext,
    replicaSets: ControllerObjectIndex,
    resources: DeploymentResources,
  ): Promise<KubernetesObject[]> {
    const claimed: KubernetesObject[] = [];
    for (const replicaSet of replicaSets.candidates(context.namespace, context.uid)) {
      const reference = controllerReference(replicaSet);
      const selected = context.selectorMatches(labelsOf(replicaSet));
      if (ownedByDeployment(replicaSet, context)) {
        if (selected) claimed.push(replicaSet);
        else {
          const released = withoutControllerReference(replicaSet, context);
          const saved = await this.store.update(resources.replicaSets, released, replicaSet.metadata.resourceVersion);
          replicaSets.replace(replicaSet, saved);
        }
        continue;
      }
      if (reference !== undefined || !selected || replicaSet.metadata.deletionTimestamp !== undefined ||
        context.object.metadata.deletionTimestamp !== undefined) continue;
      const latest = await this.store.get(resources.deployments, context.namespace, context.name);
      if (latest === undefined || latest.metadata.uid !== context.uid || latest.metadata.deletionTimestamp !== undefined) continue;
      const adopted = withControllerReference(replicaSet, context);
      const saved = await this.store.update(resources.replicaSets, adopted, replicaSet.metadata.resourceVersion);
      replicaSets.replace(replicaSet, saved);
      claimed.push(saved);
    }
    return claimed;
  }

  private async ensureNewReplicaSet(
    context: DeploymentContext,
    replicaSets: KubernetesObject[],
    existing: KubernetesObject | undefined,
    resource: ResourceDefinition,
    initialCollisionCount: number | undefined,
  ): Promise<NewReplicaSetResult> {
    const maxRevision = maxRevisionOf(replicaSets);
    if (existing !== undefined) {
      const existingRevision = revisionOf(existing);
      const nextRevision = maxRevisionOf(replicaSets.filter((item) => item.metadata.uid !== existing.metadata.uid)) + 1n;
      const revision = existingRevision < nextRevision ? nextRevision : existingRevision;
      const annotations = deploymentAnnotations(context, existing);
      const oldRevision = annotations[revisionAnnotation];
      if (oldRevision !== undefined && existingRevision < nextRevision) appendRevisionHistory(annotations, oldRevision);
      annotations[revisionAnnotation] = String(revision);
      const changed = !isDeepStrictEqual(existing.metadata.annotations, annotations) ||
        record(existing.spec)?.minReadySeconds !== context.minReadySeconds;
      if (!changed) return { replicaSet: existing, collisionCount: initialCollisionCount };
      const updated = structuredClone(existing);
      updated.metadata.annotations = annotations;
      updated.spec = { ...(record(updated.spec) ?? {}), minReadySeconds: context.minReadySeconds };
      const saved = await this.store.update(resource, updated, existing.metadata.resourceVersion);
      return { replicaSet: saved, collisionCount: initialCollisionCount };
    }

    let collisionCount = initialCollisionCount;
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const hash = controllerPodTemplateHash(context.template, collisionCount);
      const name = replicaSetName(context.name, hash);
      const occupant = await this.store.get(resource, context.namespace, name);
      if (occupant !== undefined) {
        if (
          occupant.metadata.deletionTimestamp === undefined &&
          samePodTemplate(occupant, context.comparisonTemplate) &&
          (ownedByDeployment(occupant, context) ||
            (controllerReference(occupant) === undefined && context.selectorMatches(labelsOf(occupant))))
        ) {
          const adopted = ownedByDeployment(occupant, context)
            ? occupant
            : await this.store.update(resource, withControllerReference(occupant, context), occupant.metadata.resourceVersion);
          return this.ensureNewReplicaSet(context, [...replicaSets, adopted], adopted, resource, collisionCount);
        }
        collisionCount = (collisionCount ?? 0) + 1;
        continue;
      }
      const template = structuredClone(context.template);
      const templateMetadata = record(template.metadata) ?? {};
      const templateLabels = stringMap(templateMetadata.labels, "spec.template.metadata.labels");
      templateLabels[uniquePodLabel] = hash;
      templateMetadata.labels = templateLabels;
      template.metadata = templateMetadata;
      const selector = structuredClone(context.selector);
      const selectorLabels = stringMap(selector.matchLabels, "spec.selector.matchLabels");
      selectorLabels[uniquePodLabel] = hash;
      selector.matchLabels = selectorLabels;
      const revision = String(maxRevision + 1n);
      const annotations = deploymentAnnotations(context);
      annotations[revisionAnnotation] = revision;
      annotations[desiredReplicasAnnotation] = String(context.replicas);
      annotations[maxReplicasAnnotation] = String(context.replicas + rollingBounds(context).surge);
      const oldReplicas = replicaSets.reduce((total, replicaSet) => total + replicasOf(replicaSet), 0);
      const strategy = record(record(context.object.spec)?.strategy)?.type;
      const initialReplicas = strategy === "Recreate"
        ? (replicaSets.length === 0 ? context.replicas : 0)
        : Math.max(0, Math.min(context.replicas, context.replicas + rollingBounds(context).surge - oldReplicas));
      const replicaSet: KubernetesObject = {
        apiVersion: "apps/v1",
        kind: "ReplicaSet",
        metadata: {
          name,
          namespace: context.namespace,
          labels: structuredClone(templateLabels),
          annotations,
          ownerReferences: [ownerReference(context)],
        },
        spec: {
          replicas: initialReplicas,
          minReadySeconds: context.minReadySeconds,
          selector,
          template,
        },
      };
      try {
        const created = await this.store.create(resource, replicaSet);
        return { replicaSet: created, collisionCount };
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
        collisionCount = (collisionCount ?? 0) + 1;
      }
    }
    throw new Error("could not allocate a unique ReplicaSet name for Deployment " + context.name);
  }

  private async reconcileRollingUpdate(
    context: DeploymentContext,
    newReplicaSet: KubernetesObject,
    oldReplicaSets: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<void> {
    const bounds = rollingBounds(context);
    const oldReplicas = oldReplicaSets.reduce((sum, replicaSet) => sum + replicasOf(replicaSet), 0);
    const newReplicas = replicasOf(newReplicaSet);
    const maxTotal = context.replicas + bounds.surge;
    const targetNewReplicas = newReplicas > context.replicas
      ? context.replicas
      : Math.max(newReplicas, Math.min(context.replicas, maxTotal - oldReplicas));
    if (targetNewReplicas !== newReplicas) {
      await this.scaleReplicaSet(newReplicaSet, targetNewReplicas, context, resource);
      return;
    }

    const totalReplicas = oldReplicas + newReplicas;
    const newUnavailable = Math.max(0, newReplicas - statusCount(newReplicaSet, "availableReplicas"));
    const minimumAvailable = context.replicas - bounds.unavailable;
    let cleanupBudget = Math.max(0, totalReplicas - minimumAvailable - newUnavailable);
    if (cleanupBudget === 0) return;
    const orderedOld = [...oldReplicaSets].sort((left, right) =>
      (Date.parse(String(left.metadata.creationTimestamp ?? "")) || 0) -
      (Date.parse(String(right.metadata.creationTimestamp ?? "")) || 0));
    // Remove unavailable replicas first so a healthy older set can keep serving traffic.
    for (let index = 0; index < orderedOld.length && cleanupBudget > 0; index += 1) {
      const replicaSet = orderedOld[index] as KubernetesObject;
      const currentReplicas = replicasOf(replicaSet);
      const unavailable = Math.max(0, currentReplicas - statusCount(replicaSet, "availableReplicas"));
      const scaledDown = Math.min(unavailable, cleanupBudget);
      if (scaledDown === 0) continue;
      orderedOld[index] = await this.scaleReplicaSet(replicaSet, currentReplicas - scaledDown, context, resource);
      cleanupBudget -= scaledDown;
    }
    let healthyBudget = Math.max(0, statusCount(newReplicaSet, "availableReplicas") +
      orderedOld.reduce((sum, replicaSet) => sum + statusCount(replicaSet, "availableReplicas"), 0) - minimumAvailable);
    for (const replicaSet of orderedOld) {
      if (healthyBudget === 0) break;
      const currentReplicas = replicasOf(replicaSet);
      const scaledDown = Math.min(currentReplicas, healthyBudget);
      if (scaledDown === 0) continue;
      await this.scaleReplicaSet(replicaSet, currentReplicas - scaledDown, context, resource);
      healthyBudget -= scaledDown;
    }
  }

  private async reconcileRecreate(
    context: DeploymentContext,
    newReplicaSet: KubernetesObject,
    oldReplicaSets: KubernetesObject[],
    podStates: ReadonlyMap<string, number>,
    resource: ResourceDefinition,
  ): Promise<void> {
    // Like upstream scaleDownOldReplicaSetsForRecreate, every old ReplicaSet scales down in the same sync.
    const active = oldReplicaSets.filter((replicaSet) => replicasOf(replicaSet) > 0);
    for (const replicaSet of active) await this.scaleReplicaSet(replicaSet, 0, context, resource);
    if (active.length > 0) return;
    const oldPodsRunning = oldReplicaSets.some((replicaSet) =>
      typeof replicaSet.metadata.uid === "string" && podStates.has(replicaSet.metadata.uid));
    if (oldPodsRunning) return;
    await this.scaleReplicaSet(newReplicaSet, context.replicas, context, resource);
  }

  private async reconcileScaling(
    context: DeploymentContext,
    newReplicaSet: KubernetesObject | undefined,
    oldReplicaSets: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<void> {
    const all = newReplicaSet === undefined ? [...oldReplicaSets] : [...oldReplicaSets, newReplicaSet];
    const active = all.filter((replicaSet) => replicasOf(replicaSet) > 0);
    if (active.length <= 1) {
      const latest = active[0] ?? newReplicaSet ?? [...oldReplicaSets].sort(compareCreation).at(-1);
      if (latest !== undefined) await this.scaleReplicaSet(latest, context.replicas, context, resource, true);
      return;
    }
    if (newReplicaSet !== undefined && replicasOf(newReplicaSet) === context.replicas &&
      replicaAnnotation(newReplicaSet, desiredReplicasAnnotation) === context.replicas &&
      statusCount(newReplicaSet, "availableReplicas") === context.replicas) {
      for (const replicaSet of oldReplicaSets.filter((item) => replicasOf(item) > 0)) {
        await this.scaleReplicaSet(replicaSet, 0, context, resource);
      }
      return;
    }
    if (record(record(context.object.spec)?.strategy)?.type === "Recreate") return;

    const maximum = context.replicas + rollingBounds(context).surge;
    const allowed = context.replicas === 0 ? 0 : maximum;
    const difference = allowed - active.reduce((sum, item) => sum + replicasOf(item), 0);
    if (difference !== 0) {
      active.sort((left, right) => replicasOf(right) - replicasOf(left) ||
        (difference > 0 ? compareCreation(right, left) : compareCreation(left, right)));
    }
    let added = 0;
    const sizes = active.map((replicaSet) => {
      const size = replicasOf(replicaSet);
      if (difference === 0 || difference === added) return size;
      const previousMaximum = replicaAnnotation(replicaSet, maxReplicasAnnotation) || statusCount(context.object, "replicas");
      const fraction = context.replicas === 0 ? -size : previousMaximum === 0 ? 0 :
        Math.round(size * maximum / previousMaximum) - size;
      const remaining = difference - added;
      const proportion = difference > 0 ? Math.min(fraction, remaining) : Math.max(fraction, remaining);
      added += proportion;
      return size + proportion;
    });
    sizes[0] = Math.max(0, (sizes[0] ?? 0) + difference - added);
    for (let index = 0; index < active.length; index += 1) {
      await this.scaleReplicaSet(active[index] as KubernetesObject, sizes[index] as number, context, resource, true);
    }
  }

  private async scaleReplicaSet(
    listed: KubernetesObject,
    replicas: number,
    context: DeploymentContext,
    resource: ResourceDefinition,
    forceUpdate = false,
  ): Promise<KubernetesObject> {
    const namespace = objectNamespace(listed);
    const name = objectName(listed);
    if (namespace === undefined || name === undefined) return listed;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== listed.metadata.uid) return listed;
    const sameSize = replicasOf(current) === replicas;
    if (sameSize && (!forceUpdate || (replicaAnnotation(current, desiredReplicasAnnotation) === context.replicas &&
      replicaAnnotation(current, maxReplicasAnnotation) === context.replicas + rollingBounds(context).surge))) return current;
    const updated = structuredClone(current);
    updated.spec = { ...(record(updated.spec) ?? {}), replicas };
    updated.metadata.annotations = {
      ...stringMap(current.metadata.annotations, "metadata.annotations"),
      [desiredReplicasAnnotation]: String(context.replicas),
      [maxReplicasAnnotation]: String(context.replicas + rollingBounds(context).surge),
    };
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async cleanupHistory(
    context: DeploymentContext,
    oldReplicaSets: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<void> {
    const ordered = [...oldReplicaSets].filter((item) => item.metadata.deletionTimestamp === undefined)
      .sort((left, right) => compareRevisions(left, right) || compareCreation(left, right));
    const excess = Math.max(0, ordered.length - context.revisionHistoryLimit);
    for (const replicaSet of ordered.slice(0, excess)) {
      const generation = typeof replicaSet.metadata.generation === "number" ? replicaSet.metadata.generation : 1;
      if (replicasOf(replicaSet) !== 0 || statusCount(replicaSet, "replicas") !== 0 ||
        statusCount(replicaSet, "observedGeneration") < generation) continue;
      await this.deleteReplicaSet(replicaSet, resource);
    }
  }

  private async updateStatus(
    context: DeploymentContext,
    replicaSets: KubernetesObject[],
    newReplicaSet: KubernetesObject | undefined,
    podStates: ReadonlyMap<string, number>,
    collisionCount: number | undefined,
    revision: string | undefined,
    resource: ResourceDefinition,
  ): Promise<void> {
    const replicas = replicaSets.reduce((sum, replicaSet) => sum + statusCount(replicaSet, "replicas"), 0);
    const readyReplicas = replicaSets.reduce((sum, replicaSet) => sum + statusCount(replicaSet, "readyReplicas"), 0);
    const availableReplicas = replicaSets.reduce((sum, replicaSet) => sum + statusCount(replicaSet, "availableReplicas"), 0);
    const updatedReplicas = newReplicaSet === undefined ? 0 : statusCount(newReplicaSet, "replicas");
    const bounds = rollingBounds(context);
    const minimumAvailable = Math.max(0, context.replicas - bounds.unavailable);
    const replicaSetUids = new Set(replicaSets.flatMap((replicaSet) =>
      typeof replicaSet.metadata.uid === "string" ? [replicaSet.metadata.uid] : []));
    let terminatingReplicas = 0;
    for (const uid of replicaSetUids) terminatingReplicas += podStates.get(uid) ?? 0;
    const now = new Date().toISOString();
    const previousStatus = record(context.object.status) ?? {};
    const conditions = Array.isArray(previousStatus.conditions)
      ? (previousStatus.conditions.filter((condition) => record(condition) !== undefined) as RecordValue[])
        .map((condition) => structuredClone(condition))
      : [];
    const previousProgress = deploymentCondition(conditions, "Progressing");
    // Upstream progress messages name the new ReplicaSet, or the Deployment before one exists.
    const progressSubject = typeof newReplicaSet?.metadata.name === "string"
      ? `ReplicaSet ${JSON.stringify(newReplicaSet.metadata.name)}` : `Deployment ${JSON.stringify(context.name)}`;
    const previousObservedGeneration = typeof previousStatus.observedGeneration === "number"
      ? previousStatus.observedGeneration
      : 0;
    const generationChanged = previousObservedGeneration < context.generation;
    const progressMade = generationChanged ||
      updatedReplicas > statusCount(context.object, "updatedReplicas") ||
      readyReplicas > statusCount(context.object, "readyReplicas") ||
      availableReplicas > statusCount(context.object, "availableReplicas") ||
      Math.max(0, replicas - updatedReplicas) <
        Math.max(0, statusCount(context.object, "replicas") - statusCount(context.object, "updatedReplicas"));
    const complete = updatedReplicas === context.replicas &&
      replicas === context.replicas &&
      availableReplicas >= context.replicas;
    // Upstream syncRolloutStatus skips a finished rollout while all replicas are updated, and
    // DeploymentTimedOut never times out the NewReplicaSetAvailable reason.
    const rolloutFinished = previousProgress?.reason === "NewReplicaSetAvailable";
    if (context.paused) {
      if (previousProgress?.reason !== "ProgressDeadlineExceeded") {
        setCondition(conditions, "Progressing", "Unknown", "DeploymentPaused", "Deployment is paused", now);
      }
    } else if (complete) {
      setCondition(conditions, "Progressing", "True", "NewReplicaSetAvailable", `${progressSubject} has successfully progressed.`, now);
    } else if (!rolloutFinished || replicas !== updatedReplicas) {
      if (
        progressMade ||
        previousProgress === undefined ||
        (previousProgress.status !== "True" && previousProgress.reason !== "ProgressDeadlineExceeded")
      ) {
        setCondition(conditions, "Progressing", "True", "ReplicaSetUpdated", `${progressSubject} is progressing.`, now, progressMade);
      } else if (previousProgress.status === "True" && !rolloutFinished && context.progressDeadlineSeconds > 0) {
        const lastProgress = conditionTime(previousProgress);
        const remaining = lastProgress === undefined ? undefined : lastProgress + context.progressDeadlineSeconds * 1_000 - Date.now();
        if (remaining !== undefined && remaining > 0) {
          this.objects.queue?.requestAfter(context.namespace, remaining);
        } else if (remaining !== undefined) {
          setCondition(
            conditions,
            "Progressing",
            "False",
            "ProgressDeadlineExceeded",
            `${progressSubject} has timed out progressing.`,
            now,
          );
        }
      }
    }
    const available = availableReplicas >= minimumAvailable;
    setCondition(
      conditions,
      "Available",
      available ? "True" : "False",
      available ? "MinimumReplicasAvailable" : "MinimumReplicasUnavailable",
      available ? "Deployment has minimum availability." : "Deployment does not have minimum availability.",
      now,
    );
    const status: RecordValue = {
      observedGeneration: context.generation,
      replicas,
      updatedReplicas,
      readyReplicas,
      availableReplicas,
      unavailableReplicas: Math.max(0, replicaSets.reduce((sum, replicaSet) => sum + replicasOf(replicaSet), 0) - availableReplicas),
      conditions,
    };
    if (collisionCount !== undefined) status.collisionCount = collisionCount;
    if (terminatingReplicas > 0) status.terminatingReplicas = terminatingReplicas;
    const annotations = stringMap(context.object.metadata.annotations, "metadata.annotations");
    if (revision !== undefined) annotations[revisionAnnotation] = revision;
    if (isDeepStrictEqual(context.object.status ?? {}, status) &&
      isDeepStrictEqual(context.object.metadata.annotations ?? {}, annotations)) return;
    const updated = structuredClone(context.object);
    updated.status = status;
    if (Object.keys(annotations).length > 0) updated.metadata.annotations = annotations;
    await this.store.update(resource, updated, context.object.metadata.resourceVersion);
  }

  private async deleteReplicaSet(replicaSet: KubernetesObject, resource: ResourceDefinition): Promise<void> {
    const namespace = objectNamespace(replicaSet);
    const name = objectName(replicaSet);
    if (namespace === undefined || name === undefined) return;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== replicaSet.metadata.uid) return;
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
