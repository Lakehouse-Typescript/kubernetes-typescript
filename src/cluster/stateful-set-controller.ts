import { getLabel } from "../api/label-selector-validation.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";
import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { hasOrphanDependentsFinalizer } from "../api/finalizers.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { isOwnerKind } from "./controller-object-index.js";
import { requestPodDeletion, type PodDeletionHandler } from "./pod-deletion.js";
import { controllerRevisionHash, workloadRevisionData } from "./workload-hash.js";

type RecordValue = Record<string, unknown>;

interface StatefulSetResources {
  statefulSets: ResourceDefinition;
  pods: ResourceDefinition;
  claims: ResourceDefinition;
  revisions: ResourceDefinition;
}

interface StatefulSetContext {
  object: KubernetesObject;
  name: string;
  namespace: string;
  uid: string;
  generation: number;
  replicas: number;
  startOrdinal: number;
  minReadySeconds: number;
  revisionHistoryLimit: number;
  managementPolicy: "OrderedReady" | "Parallel";
  strategy: "RollingUpdate" | "OnDelete" | "Recreate";
  partition: number;
  creationPartition: number;
  maxUnavailable: number;
  whenDeleted: "Retain" | "Delete";
  whenScaled: "Retain" | "Delete";
  serviceName: string;
  template: RecordValue;
  templateMetadata: RecordValue;
  templateSpec: RecordValue;
  templateLabels: Record<string, string>;
  claimTemplates: RecordValue[];
  selectorMatches: (labels: Record<string, string>) => boolean;
}

interface RevisionResult {
  revision: KubernetesObject;
  collisionCount: number | undefined;
}

const statefulSetFinalizer = "apps.kubernetes.io/statefulset-pvc-retention";
const controllerRevisionLabel = "controller-revision-hash";
const podNameLabel = "statefulset.kubernetes.io/pod-name";
const podIndexLabel = "apps.kubernetes.io/pod-index";
const maximumReadsByName = 100;


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function integer(value: unknown, fallback: number, field: string): number {
  if (value === undefined || value === null) return fallback;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new Error(field + " must be a non-negative integer");
  }
  return value;
}

function stringMap(value: unknown): Record<string, string> {
  const source = record(value);
  if (source === undefined) return {};
  const result: Record<string, string> = {};
  for (const [key, entry] of Object.entries(source)) {
    if (typeof entry === "string") result[key] = entry;
  }
  return result;
}

function objectName(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.name);
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.namespace);
}

function selectorExpressionMatches(labels: Record<string, string>, expression: unknown): boolean {
  const item = record(expression);
  const key = stringValue(item?.key);
  const operator = stringValue(item?.operator);
  const rawValues = item?.values;
  if (key === undefined || operator === undefined) throw new Error("StatefulSet selector expressions need a key and operator");
  if (rawValues !== undefined && (!Array.isArray(rawValues) || rawValues.some((value) => typeof value !== "string"))) {
    throw new Error("StatefulSet selector expression values must be strings");
  }
  const values = (rawValues ?? []) as string[];
  const actual = getLabel(labels, key);
  switch (operator) {
    case "In": return actual !== undefined && values.includes(actual);
    case "NotIn": return actual === undefined || !values.includes(actual);
    case "Exists": return actual !== undefined;
    case "DoesNotExist": return actual === undefined;
    default: throw new Error("unsupported StatefulSet selector operator " + operator);
  }
}

function contextFor(object: KubernetesObject, maxUnavailableEnabled: boolean): StatefulSetContext {
  const name = objectName(object);
  const namespace = objectNamespace(object);
  const uid = stringValue(object.metadata.uid);
  const spec = record(object.spec);
  const selector = record(spec?.selector);
  const template = record(spec?.template);
  const templateMetadata = record(template?.metadata) ?? {};
  const templateSpec = record(template?.spec);
  if (name === undefined || namespace === undefined || uid === undefined || spec === undefined ||
      selector === undefined || template === undefined || templateSpec === undefined) {
    throw new Error("StatefulSet must have metadata.name, metadata.namespace, metadata.uid, spec.selector, and spec.template.spec");
  }

  const matchLabels = stringMap(selector.matchLabels);
  const expressions = selector.matchExpressions;
  if (expressions !== undefined && !Array.isArray(expressions)) {
    throw new Error("StatefulSet spec.selector.matchExpressions must be an array");
  }
  if (Object.keys(matchLabels).length === 0 && (!Array.isArray(expressions) || expressions.length === 0)) {
    throw new Error("StatefulSet selector must not be empty");
  }
  const selectorMatches = (labels: Record<string, string>): boolean =>
    Object.entries(matchLabels).every(([key, value]) => labels[key] === value) &&
    (Array.isArray(expressions) ? expressions : []).every((expression) => selectorExpressionMatches(labels, expression));
  const templateLabels = stringMap(templateMetadata.labels);
  if (!selectorMatches(templateLabels)) throw new Error("StatefulSet selector does not match its Pod template labels");

  const ordinals = record(spec.ordinals);
  const strategy = record(spec.updateStrategy) ?? {};
  const rolling = record(strategy.rollingUpdate);
  const retention = record(spec.persistentVolumeClaimRetentionPolicy) ?? {};
  const policy = stringValue(spec.podManagementPolicy) ?? "OrderedReady";
  if (policy !== "OrderedReady" && policy !== "Parallel") throw new Error("StatefulSet podManagementPolicy must be OrderedReady or Parallel");
  const strategyType = stringValue(strategy.type) ?? "RollingUpdate";
  if (strategyType !== "RollingUpdate" && strategyType !== "OnDelete" && strategyType !== "Recreate") {
    throw new Error("unsupported StatefulSet update strategy " + strategyType);
  }
  const replicas = integer(spec.replicas, 1, "StatefulSet replicas");
  const partition = integer(rolling?.partition, 0, "StatefulSet rollingUpdate.partition");
  const creationPartition = rolling === undefined
    ? integer(record(object.status)?.currentReplicas, 0, "StatefulSet status.currentReplicas") : partition;
  const startOrdinal = integer(ordinals?.start, 0, "StatefulSet ordinals.start");
  const maxUnavailableValue = maxUnavailableEnabled ? rolling?.maxUnavailable : undefined;
  let maxUnavailable = 1;
  if (typeof maxUnavailableValue === "number") {
    maxUnavailable = integer(maxUnavailableValue, 1, "StatefulSet rollingUpdate.maxUnavailable");
  } else if (typeof maxUnavailableValue === "string") {
    const match = /^(\d+)%$/.exec(maxUnavailableValue);
    if (match === null) throw new Error("StatefulSet rollingUpdate.maxUnavailable must be a number or percentage");
    // Upstream getStatefulSetMaxUnavailable rounds percentages down, then enforces a minimum of one.
    maxUnavailable = Math.floor(replicas * Number(match[1]) / 100);
  } else if (maxUnavailableValue !== undefined && maxUnavailableValue !== null) {
    throw new Error("StatefulSet rollingUpdate.maxUnavailable must be a number or percentage");
  }
  const whenDeleted = stringValue(retention.whenDeleted) ?? "Retain";
  const whenScaled = stringValue(retention.whenScaled) ?? "Retain";
  if (whenDeleted !== "Retain" && whenDeleted !== "Delete") throw new Error("StatefulSet PVC whenDeleted must be Retain or Delete");
  if (whenScaled !== "Retain" && whenScaled !== "Delete") throw new Error("StatefulSet PVC whenScaled must be Retain or Delete");
  const rawClaimTemplates = spec.volumeClaimTemplates;
  if (rawClaimTemplates !== undefined && (!Array.isArray(rawClaimTemplates) || rawClaimTemplates.some((item) => record(item) === undefined))) {
    throw new Error("StatefulSet volumeClaimTemplates must be an array of PersistentVolumeClaims");
  }

  return {
    object,
    name,
    namespace,
    uid,
    generation: typeof object.metadata.generation === "number" ? object.metadata.generation : 1,
    replicas,
    startOrdinal,
    minReadySeconds: integer(spec.minReadySeconds, 0, "StatefulSet minReadySeconds"),
    revisionHistoryLimit: integer(spec.revisionHistoryLimit, 10, "StatefulSet revisionHistoryLimit"),
    managementPolicy: policy,
    strategy: strategyType,
    partition,
    creationPartition,
    maxUnavailable: Math.max(1, Math.min(replicas || 1, maxUnavailable)),
    whenDeleted,
    whenScaled,
    serviceName: stringValue(spec.serviceName) ?? "",
    template,
    templateMetadata,
    templateSpec,
    templateLabels,
    claimTemplates: (rawClaimTemplates ?? []) as RecordValue[],
    selectorMatches,
  };
}

function controllerReference(object: KubernetesObject): OwnerReference | undefined {
  const references = object.metadata.ownerReferences;
  if (!Array.isArray(references)) return undefined;
  return references.find((reference) => record(reference)?.controller === true) as OwnerReference | undefined;
}

function ownedBy(object: KubernetesObject, context: StatefulSetContext): boolean {
  const reference = controllerReference(object);
  return isOwnerKind(reference, "apps", "StatefulSet") && reference.name === context.name && reference.uid === context.uid;
}

function setReference(context: StatefulSetContext): OwnerReference {
  return {
    apiVersion: "apps/v1",
    kind: "StatefulSet",
    name: context.name,
    uid: context.uid,
    blockOwnerDeletion: true,
  };
}

function podControllerReference(context: StatefulSetContext): OwnerReference {
  return { ...setReference(context), controller: true };
}

function isStablePodName(name: string | undefined, context: StatefulSetContext): number | undefined {
  if (name === undefined || !name.startsWith(context.name + "-")) return undefined;
  const suffix = name.slice(context.name.length + 1);
  if (!/^\d+$/.test(suffix)) return undefined;
  const ordinal = Number(suffix);
  return Number.isSafeInteger(ordinal) ? ordinal : undefined;
}

function podOrdinal(pod: KubernetesObject, context: StatefulSetContext): number | undefined {
  return isStablePodName(objectName(pod), context);
}

function isPodForSet(pod: KubernetesObject, context: StatefulSetContext): boolean {
  if (objectNamespace(pod) !== context.namespace || podOrdinal(pod, context) === undefined) return false;
  return (ownedBy(pod, context) || controllerReference(pod) === undefined) &&
    context.selectorMatches(stringMap(pod.metadata.labels));
}

function claimTemplateName(template: RecordValue): string | undefined {
  return stringValue(record(template.metadata)?.name);
}

function claimName(template: RecordValue, context: StatefulSetContext, ordinal: number): string | undefined {
  const name = claimTemplateName(template);
  return name === undefined ? undefined : name + "-" + context.name + "-" + ordinal;
}

function claimTemplateForName(name: string | undefined, context: StatefulSetContext): { template: RecordValue; ordinal: number } | undefined {
  if (name === undefined) return undefined;
  for (const template of context.claimTemplates) {
    const prefix = claimTemplateName(template);
    const targetPrefix = prefix === undefined ? undefined : prefix + "-" + context.name + "-";
    if (targetPrefix === undefined || !name.startsWith(targetPrefix)) continue;
    const suffix = name.slice(targetPrefix.length);
    if (!/^\d+$/.test(suffix)) continue;
    const ordinal = Number(suffix);
    if (Number.isSafeInteger(ordinal)) return { template, ordinal };
  }
  return undefined;
}

function isClaimForSet(claim: KubernetesObject, context: StatefulSetContext): boolean {
  return objectNamespace(claim) === context.namespace && claimTemplateForName(objectName(claim), context) !== undefined;
}

function podIsRunningAndReady(pod: KubernetesObject): boolean {
  const status = record(pod.status);
  if (status?.phase !== "Running") return false;
  const conditions = status?.conditions;
  if (!Array.isArray(conditions)) return false;
  return conditions.some((condition) => {
    const item = record(condition);
    return item?.type === "Ready" && item.status === "True";
  });
}

function podIsReady(pod: KubernetesObject): boolean {
  return pod.metadata.deletionTimestamp === undefined && podIsRunningAndReady(pod);
}

function podReadySince(pod: KubernetesObject): string | undefined {
  const conditions = record(pod.status)?.conditions;
  if (!Array.isArray(conditions)) return undefined;
  const ready = conditions.map(record).find((condition) => condition?.type === "Ready" && condition.status === "True");
  return stringValue(ready?.lastTransitionTime);
}

function podIsAvailable(pod: KubernetesObject, minReadySeconds: number, now: number, includeTerminating = false): boolean {
  if (!(includeTerminating ? podIsRunningAndReady(pod) : podIsReady(pod))) return false;
  if (minReadySeconds === 0) return true;
  const since = podReadySince(pod);
  return since !== undefined && Date.parse(since) + minReadySeconds * 1000 <= now;
}

function podIdentityMatches(pod: KubernetesObject, context: StatefulSetContext, ordinal: number): boolean {
  const name = context.name + "-" + ordinal;
  const labels = stringMap(pod.metadata.labels);
  return objectName(pod) === name && objectNamespace(pod) === context.namespace &&
    labels[podNameLabel] === name && labels[podIndexLabel] === String(ordinal);
}

function podStorageMatches(pod: KubernetesObject, context: StatefulSetContext, ordinal: number): boolean {
  const spec = record(pod.spec);
  const volumes = Array.isArray(spec?.volumes) ? spec.volumes.map(record).filter((volume): volume is RecordValue => volume !== undefined) : [];
  return context.claimTemplates.every((template) => {
    const templateName = claimTemplateName(template);
    const claim = claimName(template, context, ordinal);
    if (templateName === undefined || claim === undefined) return false;
    const volume = volumes.find((candidate) => candidate.name === templateName);
    return record(volume?.persistentVolumeClaim)?.claimName === claim;
  });
}

function podRevision(pod: KubernetesObject): string | undefined {
  return stringValue(stringMap(pod.metadata.labels)[controllerRevisionLabel]);
}

function setProgressingCondition(conditions: unknown[], status: "True" | "False", reason: string, message: string): void {
  const index = conditions.findIndex((condition) => record(condition)?.type === "Progressing");
  const previous = index < 0 ? undefined : record(conditions[index]);
  if (previous?.status === status && previous.reason === reason && previous.message === message) return;
  const condition = {
    type: "Progressing", status, reason, message,
    lastTransitionTime: previous?.status === status ? previous.lastTransitionTime : new Date().toISOString(),
  };
  if (index < 0) conditions.push(condition);
  else conditions[index] = condition;
}

function revisionNumber(revision: KubernetesObject): number {
  return typeof revision.revision === "number" && Number.isSafeInteger(revision.revision) ? revision.revision : 0;
}

function revisionData(context: StatefulSetContext): RecordValue {
  return workloadRevisionData(context.template);
}

function revisionName(context: StatefulSetContext, hash: string): string {
  const suffix = "-" + hash;
  return context.name.slice(0, 223) + suffix;
}

function revisionOwnedBy(revision: KubernetesObject, context: StatefulSetContext): boolean {
  const owner = controllerReference(revision);
  return isOwnerKind(owner, "apps", "StatefulSet") && owner.name === context.name && owner.uid === context.uid;
}

function claimOwnerReferences(
  claim: KubernetesObject,
  context: StatefulSetContext,
  pod?: KubernetesObject,
): OwnerReference[] {
  const parsed = claimTemplateForName(objectName(claim), context);
  const existing = Array.isArray(claim.metadata.ownerReferences) ? claim.metadata.ownerReferences : [];
  if (parsed === undefined) return existing;
  const expectedPodName = context.name + "-" + parsed.ordinal;
  const isSet = (reference: unknown): boolean => {
    const item = record(reference);
    return item?.apiVersion === "apps/v1" && item.kind === "StatefulSet" && item.name === context.name;
  };
  const isPod = (reference: unknown): boolean => {
    const item = record(reference);
    return item?.apiVersion === "v1" && item.kind === "Pod" && item.name === expectedPodName;
  };
  if (existing.some((reference) => isSet(reference) && reference.uid !== context.uid ||
    isPod(reference) && pod !== undefined && reference.uid !== pod.metadata.uid)) return existing;
  if (pod?.metadata.deletionTimestamp !== undefined && existing.some(isPod)) return existing;
  const inRange = parsed.ordinal >= context.startOrdinal && parsed.ordinal < context.startOrdinal + context.replicas;
  if (!inRange && context.whenScaled === "Delete" && pod === undefined) return existing;
  if (pod === undefined && context.whenScaled === "Delete" && existing.some(isPod)) return existing;
  const refs = existing.filter((reference) => !isSet(reference) && !isPod(reference));
  if (refs.some((reference) => reference.controller === true)) return refs;
  if (!inRange && context.whenScaled === "Delete") {
    const name = pod === undefined ? undefined : objectName(pod);
    const uid = pod?.metadata.uid;
    if (name !== undefined && typeof uid === "string") {
      refs.push({ apiVersion: "v1", kind: "Pod", name, uid, controller: true, blockOwnerDeletion: true });
    }
  } else if (context.whenDeleted === "Delete") {
    refs.push(podControllerReference(context));
  }
  return refs;
}

function withPodControllerReference(pod: KubernetesObject, context: StatefulSetContext): KubernetesObject {
  const updated = structuredClone(pod);
  const references = Array.isArray(updated.metadata.ownerReferences)
    ? updated.metadata.ownerReferences.filter((reference) => record(reference)?.controller !== true)
    : [];
  updated.metadata.ownerReferences = [...references, podControllerReference(context)];
  return updated;
}

function withoutPodControllerReference(pod: KubernetesObject, context: StatefulSetContext): KubernetesObject {
  const updated = structuredClone(pod);
  const references = (updated.metadata.ownerReferences ?? []).filter((reference) =>
    reference.controller !== true || reference.uid !== context.uid);
  if (references.length === 0) delete updated.metadata.ownerReferences;
  else updated.metadata.ownerReferences = references;
  return updated;
}

function withRevisionControllerReference(revision: KubernetesObject, context: StatefulSetContext): KubernetesObject {
  const updated = structuredClone(revision);
  const references = Array.isArray(updated.metadata.ownerReferences)
    ? updated.metadata.ownerReferences.filter((reference) => record(reference)?.controller !== true)
    : [];
  updated.metadata.ownerReferences = [...references, podControllerReference(context)];
  return updated;
}

type NamespacedObjects = Map<string, Map<string, KubernetesObject[]>>;

function groupObject(groups: NamespacedObjects, namespace: string, key: string, object: KubernetesObject): void {
  let names = groups.get(namespace);
  if (names === undefined) { names = new Map(); groups.set(namespace, names); }
  let objects = names.get(key);
  if (objects === undefined) { objects = []; names.set(key, objects); }
  objects.push(object);
}

function ordinalPrefix(object: KubernetesObject): string | undefined {
  const name = objectName(object);
  const separator = name?.lastIndexOf("-") ?? -1;
  if (name === undefined || separator < 1) return undefined;
  const ordinal = name.slice(separator + 1);
  return /^\d+$/.test(ordinal) && Number.isSafeInteger(Number(ordinal)) ? name.slice(0, separator) : undefined;
}

// Stable Pod and claim names identify their set. Revisions also support orphan adoption.
class StatefulSetResourceIndex {
  private readonly pods: NamespacedObjects = new Map();
  private readonly claims: NamespacedObjects = new Map();
  private readonly revisions: NamespacedObjects = new Map();
  private readonly orphanRevisions = new Map<string, KubernetesObject[]>();
  private readonly revisionOrder = new Map<KubernetesObject, number>();

  constructor(pods: KubernetesObject[], claims: KubernetesObject[], revisions: KubernetesObject[]) {
    for (const [objects, groups] of [[pods, this.pods], [claims, this.claims]] as const) {
      for (const object of objects) {
        const namespace = objectNamespace(object), prefix = ordinalPrefix(object);
        if (namespace !== undefined && prefix !== undefined) groupObject(groups, namespace, prefix, object);
      }
    }
    for (const [position, revision] of revisions.entries()) {
      const namespace = objectNamespace(revision);
      if (namespace === undefined) continue;
      const owner = controllerReference(revision);
      if (owner === undefined) {
        let orphans = this.orphanRevisions.get(namespace);
        if (orphans === undefined) { orphans = []; this.orphanRevisions.set(namespace, orphans); }
        orphans.push(revision);
      } else if (isOwnerKind(owner, "apps", "StatefulSet") && typeof owner.uid === "string") {
        groupObject(this.revisions, namespace, owner.uid, revision);
      } else continue;
      this.revisionOrder.set(revision, position);
    }
  }

  forContext(context: StatefulSetContext): { pods: KubernetesObject[]; claims: KubernetesObject[]; revisions: KubernetesObject[] } {
    const pods = this.pods.get(context.namespace)?.get(context.name) ?? [];
    const claims: KubernetesObject[] = [];
    const prefixes = new Set<string>();
    for (const template of context.claimTemplates) {
      const name = claimTemplateName(template);
      if (name === undefined) continue;
      const prefix = `${name}-${context.name}`;
      if (prefixes.has(prefix)) continue;
      prefixes.add(prefix);
      for (const claim of this.claims.get(context.namespace)?.get(prefix) ?? []) claims.push(claim);
    }
    const owned = this.revisions.get(context.namespace)?.get(context.uid) ?? [];
    const orphans = context.object.metadata.deletionTimestamp !== undefined ? [] : (this.orphanRevisions.get(context.namespace) ?? [])
      .filter((revision) => context.selectorMatches(stringMap(revision.metadata.labels)));
    const revisions = owned.length === 0 ? orphans : orphans.length === 0 ? owned :
      [...owned, ...orphans].sort((left, right) => this.revisionOrder.get(left)! - this.revisionOrder.get(right)!);
    return { pods, claims, revisions };
  }
}

export interface StatefulSetControllerOptions {
  onError?: (error: unknown) => void;
  resyncIntervalMs?: number;
  deletePod?: PodDeletionHandler;
}

export class StatefulSetController {
  private readonly onError: (error: unknown) => void;
  private readonly objects: ObjectReconciler;
  private readonly resyncIntervalMs: number;
  private readonly deletePodRequest: StatefulSetControllerOptions["deletePod"];
  private readonly reportedUnsupportedRecreateSets = new Set<string>();
  private resourceWrites = 0;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: StatefulSetControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("stateful set reconciliation failed", error));
    this.objects = new ObjectReconciler((error) => this.onError(error));
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
    this.deletePodRequest = options.deletePod;
  }

  async run(signal: AbortSignal): Promise<void> {
    const statefulSets = this.registry.getByPlural("statefulsets", "apps", "v1");
    const pods = this.registry.getByPlural("pods", "", "v1");
    const claims = this.registry.getByPlural("persistentvolumeclaims", "", "v1");
    const revisions = this.registry.getByPlural("controllerrevisions", "apps", "v1");
    if (statefulSets === undefined || pods === undefined || claims === undefined || revisions === undefined) return;
    const resources: StatefulSetResources = { statefulSets, pods, claims, revisions };
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcile(signal, resources, namespace), this.onError);
    this.objects.queue = queue;
    const resync = setInterval(() => void queue.request(), this.resyncIntervalMs);
    try {
      const watchers = [statefulSets, pods, claims, revisions].map((resource) => this.watchResource(resource, queue, signal));
      await queue.request();
      await Promise.all(watchers);
    } finally {
      clearInterval(resync);
    }
  }

  private async watchResource(resource: ResourceDefinition, queue: NamespacedReconcileQueue, signal: AbortSignal): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onInitial: (changes) => queue.requestInitial(changes),
      onChange: (change) => queue.requestChange(change),
      onReconnect: () => { void queue.request(); },
      onError: this.onError,
    });
  }

  private createResource(resource: ResourceDefinition, object: KubernetesObject): Promise<KubernetesObject> {
    if (resource.plural !== "statefulsets") this.resourceWrites++;
    return this.store.create(resource, object);
  }

  private updateResource(resource: ResourceDefinition, object: KubernetesObject, version?: string): Promise<KubernetesObject> {
    if (resource.plural !== "statefulsets") this.resourceWrites++;
    return this.store.update(resource, object, version);
  }

  private deleteResource(resource: ResourceDefinition, namespace: string | undefined, name: string, version?: string): Promise<KubernetesObject> {
    if (resource.plural !== "statefulsets") this.resourceWrites++;
    return this.store.delete(resource, namespace, name, version);
  }

  private async reconcile(signal: AbortSignal, resources: StatefulSetResources, namespace?: string): Promise<void> {
    const [setSnapshot, podSnapshot, claimSnapshot, revisionSnapshot] = await Promise.all([
      this.store.list(resources.statefulSets, namespace),
      this.store.list(resources.pods, namespace),
      this.store.list(resources.claims, namespace),
      this.store.list(resources.revisions, namespace),
    ]);
    const sets = setSnapshot.items.filter((item) => typeof item.metadata.uid === "string");
    if (namespace === undefined && this.reportedUnsupportedRecreateSets.size > 0) {
      const live = new Set(sets.map((set) => set.metadata.uid));
      for (const uid of this.reportedUnsupportedRecreateSets) if (!live.has(uid)) this.reportedUnsupportedRecreateSets.delete(uid);
    }
    const index = sets.length >= 4 ? new StatefulSetResourceIndex(podSnapshot.items, claimSnapshot.items, revisionSnapshot.items) : undefined;
    const snapshotWrites = this.resourceWrites;
    await this.objects.each(sets, (set) => set, async (listed) => {
      if (signal.aborted) return;
      await this.reconcileStatefulSet(listed, podSnapshot.items, claimSnapshot.items, revisionSnapshot.items, resources, index, snapshotWrites);
    });
  }

  private async reconcileStatefulSet(
    listed: KubernetesObject,
    allPods: KubernetesObject[],
    allClaims: KubernetesObject[],
    allRevisions: KubernetesObject[],
    resources: StatefulSetResources,
    index?: StatefulSetResourceIndex,
    snapshotWrites?: number,
  ): Promise<void> {
    const name = objectName(listed);
    const namespace = objectNamespace(listed);
    if (name === undefined || namespace === undefined) return;
    let current = await this.store.get(resources.statefulSets, namespace, name);
    if (current === undefined || current.metadata.uid !== listed.metadata.uid) return;
    const writes = snapshotWrites ?? this.resourceWrites;
    let context = contextFor(current, this.registry.maxUnavailableStatefulSet);
    if (current.metadata.deletionTimestamp === undefined && context.strategy === "Recreate" &&
        !this.registry.statefulSetRecreateStrategy) {
      if (!this.reportedUnsupportedRecreateSets.has(context.uid)) {
        this.reportedUnsupportedRecreateSets.add(context.uid);
        this.onError(new Error(`statefulset ${namespace}/${name} uses Recreate strategy but feature gate StatefulSetRecreateStrategy is disabled`));
      }
      return;
    }

    if (current.metadata.deletionTimestamp === undefined && current.metadata.finalizers?.includes(statefulSetFinalizer)) {
      await this.removeStatefulSetFinalizer(context, resources.statefulSets);
      current = await this.store.get(resources.statefulSets, namespace, name);
      if (current === undefined || current.metadata.uid !== listed.metadata.uid) return;
      context = contextFor(current, this.registry.maxUnavailableStatefulSet);
    }

    const selected = index?.forContext(context);
    let pods = await this.claimPods(context, selected?.pods ?? allPods, resources.pods);
    let claims = (selected?.claims ?? allClaims).filter((claim) => isClaimForSet(claim, context));
    let revisions = await this.claimRevisions(context, selected?.revisions ?? allRevisions, resources.revisions);
    if (current.metadata.deletionTimestamp !== undefined) {
      await this.finalizeStatefulSet(context, pods, claims, resources);
      return;
    }

    const revisionResult = await this.ensureCurrentRevision(context, revisions, resources.revisions);
    const firstOrdinal = context.startOrdinal;
    const lastOrdinal = firstOrdinal + context.replicas;
    const podByOrdinal = new Map<number, KubernetesObject>();
    for (const pod of pods) {
      const ordinal = podOrdinal(pod, context);
      if (ordinal !== undefined) podByOrdinal.set(ordinal, pod);
    }

    const claimsByName = new Map<string, KubernetesObject>();
    for (const claim of claims) {
      const claimName = objectName(claim);
      if (claimName !== undefined) claimsByName.set(claimName, claim);
    }
    // A Pod that has not started needs its claims. Those of a missing Pod are created with that Pod.
    for (const [ordinal, pod] of podByOrdinal) {
      if (ordinal < firstOrdinal || ordinal >= lastOrdinal || (record(pod.status)?.phase ?? "Pending") !== "Pending") continue;
      await this.ensureClaimsForOrdinal(context, ordinal, resources.claims, claimsByName, writes);
    }

    const currentRevisionName = stringValue(record(context.object.status)?.currentRevision);
    const currentRevision = revisions.find((revision) => objectName(revision) === currentRevisionName) ?? revisionResult.revision;
    let failure: { error: unknown } | undefined;
    try {
      await this.reconcilePods(context, pods, podByOrdinal, currentRevision, revisionResult.revision, resources);
    } catch (error) {
      // A Pod that cannot be created must not keep the status from describing the others.
      failure = { error };
    }

    const freshSet = await this.store.get(resources.statefulSets, namespace, name);
    if (freshSet === undefined || freshSet.metadata.uid !== context.uid || freshSet.metadata.deletionTimestamp !== undefined) {
      if (failure !== undefined) throw failure.error;
      return;
    }
    const refresh = this.resourceWrites !== writes || freshSet.metadata.resourceVersion !== current.metadata.resourceVersion;
    current = freshSet;
    context = contextFor(current, this.registry.maxUnavailableStatefulSet);
    if (refresh) {
      const podNames = new Set(pods.map(objectName));
      const claimNames = new Set(claims.map(objectName));
      for (let ordinal = context.startOrdinal; ordinal < context.startOrdinal + context.replicas; ordinal += 1) {
        podNames.add(context.name + "-" + ordinal);
        for (const template of context.claimTemplates) claimNames.add(claimName(template, context, ordinal));
      }
      const [freshPods, freshClaims] = await Promise.all([
        this.readObjects(resources.pods, context.namespace, podNames),
        this.readObjects(resources.claims, context.namespace, claimNames),
      ]);
      pods = freshPods.filter((pod) => ownedBy(pod, context) && isPodForSet(pod, context));
      claims = freshClaims.filter((claim) => isClaimForSet(claim, context));
      const latest = revisionResult.revision;
      revisions = [...revisions.filter((revision) => objectName(revision) !== objectName(latest)), latest];
    }

    const currentPodsByOrdinal = new Map<number, KubernetesObject>();
    for (const pod of pods) {
      const ordinal = podOrdinal(pod, context);
      if (ordinal !== undefined && !currentPodsByOrdinal.has(ordinal)) currentPodsByOrdinal.set(ordinal, pod);
    }
    for (const claim of claims) {
      const parsed = claimTemplateForName(objectName(claim), context);
      if (parsed === undefined) continue;
      const pod = currentPodsByOrdinal.get(parsed.ordinal);
      await this.updateClaimOwners(claim, context, resources.claims, pod, true);
    }

    await this.updateStatus(context, pods, revisions, revisionResult.revision, revisionResult.collisionCount, resources.statefulSets);
    await this.truncateHistory(context, pods, revisions, revisionResult.revision, resources.revisions);
    if (failure !== undefined) throw failure.error;
  }

  // Reads the objects of one set by name, because a namespace can hold those of many sets.
  private async readObjects(
    resource: ResourceDefinition, namespace: string, names: ReadonlySet<string | undefined>,
  ): Promise<KubernetesObject[]> {
    if (names.size > maximumReadsByName) return (await this.store.list(resource, namespace)).items;
    const objects = await Promise.all([...names].map(async (name) =>
      name === undefined ? undefined : this.store.get(resource, namespace, name)));
    return objects.filter((object): object is KubernetesObject => object !== undefined);
  }

  private async claimPods(
    context: StatefulSetContext,
    pods: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<KubernetesObject[]> {
    const result: KubernetesObject[] = [];
    for (const pod of pods) {
      if (objectNamespace(pod) !== context.namespace || podOrdinal(pod, context) === undefined) continue;
      if (ownedBy(pod, context) && !context.selectorMatches(stringMap(pod.metadata.labels))) {
        if (context.object.metadata.deletionTimestamp !== undefined) continue;
        const name = objectName(pod);
        if (name === undefined) continue;
        const current = await this.store.get(resource, context.namespace, name);
        if (current === undefined || current.metadata.uid !== pod.metadata.uid || !ownedBy(current, context) ||
            context.selectorMatches(stringMap(current.metadata.labels))) continue;
        await this.updateResource(resource, withoutPodControllerReference(current, context), current.metadata.resourceVersion);
        continue;
      }
      if (!isPodForSet(pod, context)) continue;
      if (!ownedBy(pod, context) && controllerReference(pod) === undefined) {
        if (context.object.metadata.deletionTimestamp !== undefined || pod.metadata.deletionTimestamp !== undefined) continue;
        const name = objectName(pod);
        if (name === undefined) continue;
        const current = await this.store.get(resource, context.namespace, name);
        if (current === undefined || current.metadata.uid !== pod.metadata.uid || current.metadata.deletionTimestamp !== undefined ||
            controllerReference(current) !== undefined || !isPodForSet(current, context)) continue;
        const adopted = await this.updateResource(resource, withPodControllerReference(current, context), current.metadata.resourceVersion);
        result.push(adopted);
      } else {
        result.push(pod);
      }
    }
    return result;
  }

  private async claimRevisions(
    context: StatefulSetContext,
    revisions: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<KubernetesObject[]> {
    const result: KubernetesObject[] = [];
    for (const revision of revisions) {
      if (objectNamespace(revision) !== context.namespace) continue;
      if (revisionOwnedBy(revision, context)) {
        result.push(revision);
        continue;
      }
      if (context.object.metadata.deletionTimestamp !== undefined) continue;
      if (controllerReference(revision) !== undefined || !context.selectorMatches(stringMap(revision.metadata.labels))) continue;
      const name = objectName(revision);
      if (name === undefined) continue;
      const current = await this.store.get(resource, context.namespace, name);
      if (current === undefined || current.metadata.uid !== revision.metadata.uid || controllerReference(current) !== undefined ||
        !context.selectorMatches(stringMap(current.metadata.labels))) continue;
      result.push(await this.updateResource(resource, withRevisionControllerReference(current, context), current.metadata.resourceVersion));
    }
    return result;
  }

  private async ensureCurrentRevision(
    context: StatefulSetContext,
    revisions: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<RevisionResult> {
    const data = revisionData(context);
    const maximumRevision = revisions.reduce((maximum, revision) => Math.max(maximum, revisionNumber(revision)), 0);
    const matching = revisions
      .filter((revision) => isDeepStrictEqual(revision.data, data))
      .sort((left, right) => revisionNumber(right) - revisionNumber(left))[0];
    if (matching !== undefined) {
      if (revisionNumber(matching) < maximumRevision) {
        const updated = structuredClone(matching);
        updated.revision = maximumRevision + 1;
        const saved = await this.updateResource(resource, updated, matching.metadata.resourceVersion);
        const count = record(context.object.status)?.collisionCount;
        return { revision: saved, collisionCount: typeof count === "number" ? count : undefined };
      }
      const count = record(context.object.status)?.collisionCount;
      return { revision: matching, collisionCount: typeof count === "number" ? count : undefined };
    }

    const count = record(context.object.status)?.collisionCount;
    let collisionCount: number | undefined = typeof count === "number" ? count : undefined;
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const hash = controllerRevisionHash(data, collisionCount);
      const name = revisionName(context, hash);
      const occupant = await this.store.get(resource, context.namespace, name);
      if (occupant !== undefined) {
        if (revisionOwnedBy(occupant, context) && isDeepStrictEqual(occupant.data, data)) {
          return { revision: occupant, collisionCount };
        }
        collisionCount = (collisionCount ?? 0) + 1;
        continue;
      }
      const revision: KubernetesObject = {
        apiVersion: "apps/v1",
        kind: "ControllerRevision",
        metadata: {
          name,
          namespace: context.namespace,
          labels: { ...context.templateLabels, "controller.kubernetes.io/hash": hash },
          ...(context.object.metadata.annotations === undefined ? {} : { annotations: structuredClone(context.object.metadata.annotations) }),
          ownerReferences: [podControllerReference(context)],
        },
        data,
        revision: maximumRevision + 1,
      };
      try {
        return { revision: await this.createResource(resource, revision), collisionCount };
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
        collisionCount = (collisionCount ?? 0) + 1;
      }
    }
    throw new Error("could not allocate a ControllerRevision for StatefulSet " + context.namespace + "/" + context.name);
  }

  private async ensureClaimsForOrdinal(
    context: StatefulSetContext,
    ordinal: number,
    resource: ResourceDefinition,
    claimsByName?: Map<string, KubernetesObject>,
    snapshotWrites?: number,
  ): Promise<void> {
    for (const template of context.claimTemplates) {
      const name = claimName(template, context, ordinal);
      if (name === undefined) continue;
      const snapshotClaim = snapshotWrites === this.resourceWrites ? claimsByName?.get(name) : undefined;
      let claim = snapshotClaim ?? await this.store.get(resource, context.namespace, name);
      if (claim === undefined) {
        const created = structuredClone(template) as KubernetesObject;
        created.apiVersion = "v1";
        created.kind = "PersistentVolumeClaim";
        const metadata = record(created.metadata) ?? {};
        created.metadata = {
          ...metadata,
          name,
          namespace: context.namespace,
          labels: { ...stringMap(metadata.labels), ...stringMap(record(record(context.object.spec)?.selector)?.matchLabels) },
          annotations: { ...stringMap(metadata.annotations) },
          ownerReferences: [],
        };
        const provisional = { ...context, whenScaled: "Retain" as const };
        const refs = claimOwnerReferences(created, provisional);
        created.metadata.ownerReferences = refs;
        try {
          claim = await this.createResource(resource, created);
        } catch (error) {
          if (!(error instanceof ApiError) || error.reason !== "AlreadyExists") throw error;
          claim = await this.store.get(resource, context.namespace, name);
        }
      }
      if (claim !== undefined) {
        await this.updateClaimOwners(claim, context, resource, undefined, snapshotClaim !== undefined);
      }
    }
  }

  private async updateClaimOwners(
    claim: KubernetesObject,
    context: StatefulSetContext,
    resource: ResourceDefinition,
    pod?: KubernetesObject,
    fromSnapshot = false,
  ): Promise<KubernetesObject> {
    const name = objectName(claim);
    if (name === undefined) return claim;
    if (fromSnapshot && claim.metadata.deletionTimestamp === undefined &&
      isDeepStrictEqual(claim.metadata.ownerReferences ?? [], claimOwnerReferences(claim, context, pod))) return claim;
    const current = await this.store.get(resource, context.namespace, name);
    if (current === undefined || current.metadata.uid !== claim.metadata.uid || current.metadata.deletionTimestamp !== undefined) return claim;
    const expected = claimOwnerReferences(current, context, pod);
    if (isDeepStrictEqual(current.metadata.ownerReferences ?? [], expected)) return current;
    const updated = structuredClone(current);
    if (expected.length === 0) delete updated.metadata.ownerReferences;
    else updated.metadata.ownerReferences = expected;
    return this.updateResource(resource, updated, current.metadata.resourceVersion);
  }

  private async reconcilePods(
    context: StatefulSetContext,
    pods: KubernetesObject[],
    podByOrdinal: Map<number, KubernetesObject>,
    currentRevision: KubernetesObject,
    revision: KubernetesObject,
    resources: StatefulSetResources,
  ): Promise<void> {
    const first = context.startOrdinal;
    const last = first + context.replicas;
    const desired: number[] = [];
    for (let ordinal = first; ordinal < last; ordinal += 1) desired.push(ordinal);
    const revisionNameValue = objectName(revision);
    if (revisionNameValue === undefined) return;
    if (context.strategy === "Recreate") {
      const old = pods.filter((pod) => podRevision(pod) !== revisionNameValue);
      if (old.length > 0) {
        for (const pod of old) {
          if (pod.metadata.deletionTimestamp !== undefined) continue;
          const ordinal = podOrdinal(pod, context);
          if (ordinal !== undefined && (ordinal < first || ordinal >= last)) {
            await this.prepareScaledClaims(context, ordinal, pod, resources.claims);
          }
          await this.deletePod(pod, resources.pods);
        }
        return;
      }
    }
    const ordered = context.managementPolicy === "OrderedReady";
    const now = Date.now();
    let repairing = false;
    for (const ordinal of desired) {
      const existing = podByOrdinal.get(ordinal);
      if (existing === undefined) {
        const targetRevision = context.strategy === "RollingUpdate" && ordinal < first + context.creationPartition
          ? currentRevision : revision;
        await this.createStatefulPod(context, ordinal, targetRevision, resources);
        if (ordered) return;
        continue;
      }
      const phase = record(existing.status)?.phase;
      if (phase === "Failed" || phase === "Succeeded") {
        if (existing.metadata.deletionTimestamp === undefined) await this.deletePod(existing, resources.pods);
        if (ordered) return;
        repairing = true;
        continue;
      }
      if (existing.metadata.deletionTimestamp !== undefined) {
        if (ordered) return;
        continue;
      }
      if (ordered && !podIsAvailable(existing, context.minReadySeconds, now)) return;
      if (!podStorageMatches(existing, context, ordinal)) {
        await this.deletePod(existing, resources.pods);
        if (ordered) return;
        repairing = true;
        continue;
      }
      if (!podIdentityMatches(existing, context, ordinal)) {
        await this.repairStatefulPod(existing, context, ordinal, resources.pods);
        if (ordered) return;
        repairing = true;
      }
    }
    if (repairing) return;
    const condemned = pods.filter((pod) => {
      const ordinal = podOrdinal(pod, context);
      return ordinal !== undefined && (ordinal < first || ordinal >= last);
    }).sort((left, right) => (podOrdinal(right, context) ?? -1) - (podOrdinal(left, context) ?? -1));
    const firstUnavailable = [...condemned].reverse().find((pod) =>
      pod.metadata.deletionTimestamp !== undefined || !podIsAvailable(pod, context.minReadySeconds, now));
    for (const pod of condemned) {
      const ordinal = podOrdinal(pod, context);
      if (ordinal === undefined) continue;
      if (pod.metadata.deletionTimestamp !== undefined) {
        if (ordered) return;
        continue;
      }
      if (ordered && !podIsAvailable(pod, context.minReadySeconds, now) && pod !== firstUnavailable) return;
      await this.prepareScaledClaims(context, ordinal, pod, resources.claims);
      await this.deletePod(pod, resources.pods);
      if (ordered) return;
    }
    if (context.strategy !== "RollingUpdate") return;
    const updateMin = Math.min(last, first + context.partition);
    if (!this.registry.maxUnavailableStatefulSet) {
      for (let ordinal = last - 1; ordinal >= updateMin; ordinal--) {
        const pod = podByOrdinal.get(ordinal);
        if (pod === undefined) return;
        if (podRevision(pod) !== revisionNameValue && pod.metadata.deletionTimestamp === undefined) {
          await this.deletePod(pod, resources.pods);
          return;
        }
        if (!podIsAvailable(pod, context.minReadySeconds, now)) return;
      }
      return;
    }
    const targetPods = desired.map((ordinal) => podByOrdinal.get(ordinal)).filter((pod): pod is KubernetesObject => pod !== undefined);
    const unavailable = context.replicas - targetPods.filter((pod) => podIsAvailable(pod, context.minReadySeconds, now)).length;
    let budget = Math.max(0, context.maxUnavailable - unavailable);
    const candidates = targetPods
      .filter((pod) => (podOrdinal(pod, context) ?? -1) >= updateMin &&
        pod.metadata.deletionTimestamp === undefined && podRevision(pod) !== revisionNameValue)
      .sort((left, right) => (podOrdinal(right, context) ?? -1) - (podOrdinal(left, context) ?? -1));
    if (!ordered) {
      for (const pod of candidates) {
        if (!podIsAvailable(pod, context.minReadySeconds, now)) await this.deletePod(pod, resources.pods);
      }
    }
    for (const pod of candidates) {
      if (budget <= 0) return;
      if (!ordered && !podIsAvailable(pod, context.minReadySeconds, now)) continue;
      await this.deletePod(pod, resources.pods);
      budget -= 1;
    }
  }

  private async repairStatefulPod(
    pod: KubernetesObject, context: StatefulSetContext, ordinal: number, resource: ResourceDefinition,
  ): Promise<void> {
    const name = objectName(pod);
    if (name === undefined) return;
    const current = await this.store.get(resource, context.namespace, name);
    if (current === undefined || current.metadata.uid !== pod.metadata.uid || current.metadata.deletionTimestamp !== undefined) return;
    const updated = structuredClone(current);
    if (!podIdentityMatches(current, context, ordinal)) {
      updated.metadata.labels = { ...stringMap(current.metadata.labels), [podNameLabel]: name, [podIndexLabel]: String(ordinal) };
    }
    await this.updateResource(resource, updated, current.metadata.resourceVersion);
  }

  private async createStatefulPod(
    context: StatefulSetContext,
    ordinal: number,
    revision: KubernetesObject,
    resources: StatefulSetResources,
  ): Promise<void> {
    const name = context.name + "-" + ordinal;
    const existing = await this.store.get(resources.pods, context.namespace, name);
    if (existing !== undefined) {
      const owner = controllerReference(existing);
      if (!isOwnerKind(owner, "apps", "StatefulSet") || owner.uid !== context.uid) {
        throw new Error("StatefulSet cannot create Pod " + context.namespace + "/" + name + " because that name is already in use");
      }
      return;
    }

    await this.ensureClaimsForOrdinal(context, ordinal, resources.claims);
    for (const template of context.claimTemplates) {
      const claimNameValue = claimName(template, context, ordinal);
      if (claimNameValue === undefined) continue;
      const claim = await this.store.get(resources.claims, context.namespace, claimNameValue);
      if (claim === undefined || claim.metadata.deletionTimestamp !== undefined) return;
      if (context.whenScaled === "Delete" && claim.metadata.ownerReferences?.some((owner) =>
        owner.apiVersion === "v1" && owner.kind === "Pod" && owner.name === name)) return;
    }

    const revisionTemplate = record(record(record(revision.data)?.spec)?.template);
    const templateMetadata = record(revisionTemplate?.metadata) ?? context.templateMetadata;
    const templateSpec = record(revisionTemplate?.spec) ?? context.templateSpec;
    const labels = { ...stringMap(templateMetadata.labels) };
    labels[podNameLabel] = name;
    labels[podIndexLabel] = String(ordinal);
    const revisionNameValue = objectName(revision);
    if (revisionNameValue !== undefined) labels[controllerRevisionLabel] = revisionNameValue;
    const annotations = stringMap(templateMetadata.annotations);
    const templateReferences = Array.isArray(templateMetadata.ownerReferences)
      ? templateMetadata.ownerReferences.filter((reference) => record(reference)?.controller !== true) as OwnerReference[]
      : [];
    const spec = structuredClone(templateSpec);
    spec.hostname = name;
    spec.subdomain = context.serviceName;
    if (typeof spec.restartPolicy !== "string") spec.restartPolicy = "Always";
    if (typeof spec.serviceAccountName !== "string") {
      spec.serviceAccountName = typeof spec.serviceAccount === "string" ? spec.serviceAccount : "default";
    }
    spec.serviceAccount = spec.serviceAccountName;
    const volumes = Array.isArray(spec.volumes) ? spec.volumes.filter((volume) => record(volume) !== undefined) as RecordValue[] : [];
    for (const template of context.claimTemplates) {
      const templateName = claimTemplateName(template);
      const claim = claimName(template, context, ordinal);
      if (templateName === undefined || claim === undefined) continue;
      const currentVolume = volumes.find((volume) => volume.name === templateName);
      if (currentVolume === undefined) volumes.push({ name: templateName, persistentVolumeClaim: { claimName: claim } });
      else currentVolume.persistentVolumeClaim = { claimName: claim };
    }
    if (volumes.length > 0 || Array.isArray(spec.volumes)) spec.volumes = volumes;

    const pod: KubernetesObject = {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name,
        namespace: context.namespace,
        labels,
        ...(Object.keys(annotations).length > 0 ? { annotations } : {}),
        ownerReferences: [...templateReferences, podControllerReference(context)],
      },
      spec,
    };
    await this.createResource(resources.pods, pod);
  }

  private async prepareScaledClaims(
    context: StatefulSetContext, ordinal: number, pod: KubernetesObject, resource: ResourceDefinition,
  ): Promise<void> {
    for (const template of context.claimTemplates) {
      const name = claimName(template, context, ordinal);
      const claim = name === undefined ? undefined : await this.store.get(resource, context.namespace, name);
      if (claim !== undefined) await this.updateClaimOwners(claim, context, resource, pod);
    }
  }

  private async updateStatus(
    context: StatefulSetContext,
    pods: KubernetesObject[],
    revisions: KubernetesObject[],
    updateRevision: KubernetesObject,
    collisionCount: number | undefined,
    resource: ResourceDefinition,
  ): Promise<void> {
    const updateRevisionName = objectName(updateRevision) ?? "";
    const previousStatus = record(context.object.status) ?? {};
    const activePods = pods.filter((pod) => pod.metadata.deletionTimestamp === undefined);
    const desiredPods = activePods.filter((pod) => {
      const ordinal = podOrdinal(pod, context);
      return ordinal !== undefined && ordinal >= context.startOrdinal && ordinal < context.startOrdinal + context.replicas;
    });
    const readyReplicas = pods.filter(podIsRunningAndReady).length;
    const updatedReplicas = activePods.filter((pod) => podRevision(pod) === updateRevisionName).length;
    const complete = updatedReplicas === context.replicas && readyReplicas === context.replicas && pods.length === context.replicas;
    let currentRevision = stringValue(previousStatus.currentRevision) ?? "";
    const ownedRevisionNames = new Set(revisions.filter((revision) => revisionOwnedBy(revision, context)).map(objectName));
    if (revisionOwnedBy(updateRevision, context)) ownedRevisionNames.add(objectName(updateRevision));
    if (currentRevision === "" || !ownedRevisionNames.has(currentRevision)) {
      const counts = new Map<string, number>();
      for (const pod of desiredPods) {
        const revision = podRevision(pod);
        if (revision !== undefined && revision !== "") counts.set(revision, (counts.get(revision) ?? 0) + 1);
      }
      currentRevision = [...counts.entries()].sort((left, right) => right[1] - left[1])[0]?.[0] ?? updateRevisionName;
    }
    if (complete) currentRevision = updateRevisionName;

    const now = Date.now();
    for (const pod of context.minReadySeconds === 0 ? [] : pods) {
      const since = podReadySince(pod);
      const wait = since === undefined ? 0 : Date.parse(since) + context.minReadySeconds * 1000 - now;
      if (wait > 0) this.objects.queue?.requestAfter(context.namespace, wait);
    }
    const status: RecordValue = {
      observedGeneration: context.generation,
      replicas: pods.length,
      readyReplicas,
      availableReplicas: pods.filter((pod) => podIsAvailable(pod, context.minReadySeconds, now, true)).length,
      currentReplicas: activePods.filter((pod) => podRevision(pod) === currentRevision).length,
      updatedReplicas,
      currentRevision,
      updateRevision: updateRevisionName,
    };
    if (collisionCount !== undefined) status.collisionCount = collisionCount;
    const conditions = Array.isArray(previousStatus.conditions) ? structuredClone(previousStatus.conditions) : [];
    if (context.strategy === "Recreate") {
      if (pods.some((pod) => podRevision(pod) !== updateRevisionName)) {
        setProgressingCondition(conditions, "True", "RecreateInProgress", "Deleting old revision pods");
      } else if (currentRevision !== updateRevisionName) {
        setProgressingCondition(conditions, "True", "RecreateInProgress", "Waiting for new-revision pods to be created");
      }
      if (complete && conditions.some((condition) => record(condition)?.type === "Progressing")) {
        setProgressingCondition(conditions, "False", "RecreateCompleted", "All pods recreated successfully");
      }
    }
    if (conditions.length > 0) status.conditions = conditions;
    if (isDeepStrictEqual(context.object.status ?? {}, status)) return;
    const current = await this.store.get(resource, context.namespace, context.name);
    if (current === undefined || current.metadata.uid !== context.uid) return;
    const updated = structuredClone(current);
    updated.status = status;
    await this.updateResource(resource, updated, current.metadata.resourceVersion);
  }

  private async truncateHistory(
    context: StatefulSetContext,
    pods: KubernetesObject[],
    revisions: KubernetesObject[],
    updateRevision: KubernetesObject,
    resource: ResourceDefinition,
  ): Promise<void> {
    const live = new Set<string>([objectName(updateRevision) ?? ""]);
    const currentRevision = stringValue(record(context.object.status)?.currentRevision);
    if (currentRevision !== undefined) live.add(currentRevision);
    for (const pod of pods) {
      const revision = podRevision(pod);
      if (revision !== undefined) live.add(revision);
    }
    const historic = revisions.filter((revision) => {
      const name = objectName(revision);
      return name !== undefined && !live.has(name);
    }).sort((left, right) => revisionNumber(left) - revisionNumber(right));
    const removeCount = Math.max(0, historic.length - context.revisionHistoryLimit);
    for (const revision of historic.slice(0, removeCount)) await this.deleteObject(revision, resource);
  }

  private async finalizeStatefulSet(
    context: StatefulSetContext,
    pods: KubernetesObject[],
    claims: KubernetesObject[],
    resources: StatefulSetResources,
  ): Promise<void> {
    if (!hasOrphanDependentsFinalizer(context.object)) {
      const podByOrdinal = new Map(pods.map((pod) => [podOrdinal(pod, context), pod]));
      for (const claim of claims) {
        const ordinal = claimTemplateForName(objectName(claim), context)?.ordinal;
        const pod = ordinal === undefined ? undefined : podByOrdinal.get(ordinal);
        await this.updateClaimOwners(claim, context, resources.claims, pod);
      }
    }
    await this.removeStatefulSetFinalizer(context, resources.statefulSets);
  }

  private async removeStatefulSetFinalizer(context: StatefulSetContext, resource: ResourceDefinition): Promise<void> {
    const current = await this.store.get(resource, context.namespace, context.name);
    if (current === undefined || current.metadata.uid !== context.uid) return;
    const finalizers = Array.isArray(current.metadata.finalizers) ? current.metadata.finalizers : [];
    const remaining = finalizers.filter((finalizer) => finalizer !== statefulSetFinalizer);
    if (remaining.length === finalizers.length) return;
    const updated = structuredClone(current);
    if (remaining.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = remaining;
    const saved = await this.updateResource(resource, updated, current.metadata.resourceVersion);
    if (remaining.length === 0 && saved.metadata.deletionTimestamp !== undefined) {
      await this.deleteResource(resource, context.namespace, context.name, saved.metadata.resourceVersion);
    }
  }

  private async deleteObject(object: KubernetesObject, resource: ResourceDefinition): Promise<boolean> {
    const namespace = resource.namespaced ? objectNamespace(object) : undefined;
    const name = objectName(object);
    if (name === undefined) return true;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== object.metadata.uid) return true;
    const finalizers = Array.isArray(current.metadata.finalizers) ? current.metadata.finalizers : [];
    if (finalizers.length > 0) {
      if (current.metadata.deletionTimestamp === undefined) {
        const deleting = structuredClone(current);
        deleting.metadata.deletionTimestamp = new Date().toISOString();
        deleting.metadata.deletionGracePeriodSeconds = 0;
        await this.updateResource(resource, deleting, current.metadata.resourceVersion);
      }
      return false;
    }
    await this.deleteResource(resource, namespace, name, current.metadata.resourceVersion);
    return true;
  }

  private async deletePod(object: KubernetesObject, resource: ResourceDefinition): Promise<boolean> {
    this.resourceWrites++;
    const result = await requestPodDeletion(this.store, this.deletePodRequest, resource, object);
    return result.handled ? result.deleted : this.deleteObject(object, resource);
  }
}
