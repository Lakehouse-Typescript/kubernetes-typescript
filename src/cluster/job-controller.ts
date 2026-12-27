import { getLabel } from "../api/label-selector-validation.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";
import { slowStartBatch } from "./slow-start-batch.js";
import { record } from "../api/json.js";
import { isNamespaceTerminating } from "../api/errors.js";
import { foregroundDeletionFinalizer, orphanDependentsFinalizer } from "../api/finalizers.js";
import { updateResourceGeneration } from "../api/resource-generation.js";
import { randomInt } from "node:crypto";
import { setImmediate as yieldToEventLoop } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import { compareListObjects, type ObjectStore } from "../storage/object-store.js";
import { requestPodDeletion, type PodDeletionHandler } from "./pod-deletion.js";
import { IndexIntervals } from "./index-intervals.js";
import { isOwnerKind } from "./controller-object-index.js";
import { PodLabelIndex } from "./pod-label-index.js";
import { sortPodsForDeletion } from "./replica-controller.js";

type RecordValue = Record<string, unknown>;

interface JobContext {
  object: KubernetesObject;
  name: string;
  namespace: string;
  uid: string;
  generation: number;
  completions?: number;
  parallelism: number;
  backoffLimit: number;
  backoffLimitPerIndex?: number;
  maxFailedIndexes?: number;
  activeDeadlineSeconds?: number;
  ttlSecondsAfterFinished?: number;
  completionMode: "NonIndexed" | "Indexed";
  podReplacementPolicy: "TerminatingOrFailed" | "Failed";
  restartPolicy: "Never" | "OnFailure";
  manualSelector: boolean;
  suspend: boolean;
  selectorMatches: (labels: Record<string, string>) => boolean;
  template: RecordValue;
  templateMetadata: RecordValue;
  templateSpec: RecordValue;
  templateLabels: Record<string, string>;
  podFailurePolicy?: RecordValue;
  successPolicy?: RecordValue;
}

interface PodFailureResult {
  action: "Count" | "Ignore" | "FailJob" | "FailIndex";
  message?: string;
}

interface JobEvaluation {
  succeededPods: KubernetesObject[];
  failedPods: KubernetesObject[];
  activePods: KubernetesObject[];
  completedIndexes: IndexIntervals;
  failedIndexes: IndexIntervals;
  failedByIndex: Map<number, number>;
  ignoredByIndex: Map<number, number>;
  succeededCount: number;
  countedFailures: number;
  failedJobMessage?: string;
}

interface PodCreation {
  index?: number;
  failedAttempts: number;
  ignoredAttempts: number;
}

interface JobBackoff {
  namespace: string;
  failures: number;
  lastFailure?: number;
  seen: Set<string>;
}

const jobControllerFinalizer = "batch.kubernetes.io/job-controller-cleanup";
const maxPodCreationsPerSync = 500;
const podCreationBatchSize = 16;
const jobTrackingFinalizer = "batch.kubernetes.io/job-tracking";
const jobUIDLabel = "batch.kubernetes.io/controller-uid";
const jobNameLabel = "batch.kubernetes.io/job-name";
const legacyJobUIDLabel = "controller-uid";
const legacyJobNameLabel = "job-name";
const completionIndexLabel = "batch.kubernetes.io/job-completion-index";
const completionIndexAnnotation = "batch.kubernetes.io/job-completion-index";
const indexFailureCountAnnotation = "batch.kubernetes.io/job-index-failure-count";
const indexIgnoredFailureCountAnnotation = "batch.kubernetes.io/job-index-ignored-failure-count";
const maxUncountedPods = 500;
const generatedNameCharacters = "bcdfghjklmnpqrstvwxz2456789";

function jobPodNamePrefix(jobName: string, index: number | undefined): string {
  const suffix = index === undefined ? "-" : `-${index}-`;
  return jobName.slice(0, 58 - suffix.length) + suffix;
}

function generatedPodSuffix(): string {
  return Array.from({ length: 5 }, () => generatedNameCharacters.charAt(randomInt(generatedNameCharacters.length))).join("");
}

function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function numberValue(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) ? value : undefined;
}

function objectName(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.name);
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.namespace);
}

function stringMap(value: unknown): Record<string, string> {
  const source = record(value);
  if (source === undefined) return {};
  const result: Record<string, string> = {};
  for (const [key, entry] of Object.entries(source)) if (typeof entry === "string") result[key] = entry;
  return result;
}

function selectorExpressionMatches(labels: Record<string, string>, expression: unknown): boolean {
  const item = record(expression);
  const key = stringValue(item?.key);
  const operator = stringValue(item?.operator);
  const values = Array.isArray(item?.values) ? item.values as string[] : [];
  if (key === undefined || operator === undefined) throw new Error("Job selector expressions need a key and operator");
  const actual = getLabel(labels, key);
  switch (operator) {
    case "In": return actual !== undefined && values.includes(actual);
    case "NotIn": return actual === undefined || !values.includes(actual);
    case "Exists": return actual !== undefined;
    case "DoesNotExist": return actual === undefined;
    default: throw new Error("unsupported Job selector operator " + operator);
  }
}

function selectorFor(selector: unknown): (labels: Record<string, string>) => boolean {
  const configured = record(selector);
  if (configured === undefined) throw new Error("Job selector is required before Pods can be reconciled");
  const matchLabels = stringMap(configured.matchLabels);
  const expressions = configured.matchExpressions;
  if (expressions !== undefined && !Array.isArray(expressions)) throw new Error("Job selector.matchExpressions must be an array");
  if (Object.keys(matchLabels).length === 0 && (!Array.isArray(expressions) || expressions.length === 0)) {
    throw new Error("Job selector must not be empty");
  }
  return (labels) => Object.entries(matchLabels).every(([key, value]) => labels[key] === value) &&
    (Array.isArray(expressions) ? expressions : []).every((expression) => selectorExpressionMatches(labels, expression));
}

function controllerReference(object: KubernetesObject): OwnerReference | undefined {
  const refs = object.metadata.ownerReferences;
  if (!Array.isArray(refs)) return undefined;
  return refs.find((reference) => record(reference)?.controller === true) as OwnerReference | undefined;
}

// Owned Pods are found by UID. Orphans are narrowed by the Job's label selector.
class JobPodIndex {
  private readonly owned = new Map<string, Map<string, KubernetesObject[]>>();
  private readonly orphans = new Map<string, KubernetesObject[]>();
  private readonly order = new Map<KubernetesObject, number>();
  private readonly labels = new PodLabelIndex((namespace) => this.orphans.get(namespace) ?? [],
    (namespace) => this.orphans.get(namespace)?.length ?? 0);

  constructor(pods: readonly KubernetesObject[]) {
    for (const [position, pod] of pods.entries()) {
      const namespace = objectNamespace(pod);
      if (namespace === undefined) continue;
      const owner = controllerReference(pod);
      if (owner !== undefined && (!isOwnerKind(owner, "batch", "Job") || typeof owner.uid !== "string")) continue;
      this.order.set(pod, position);
      if (owner === undefined) {
        let group = this.orphans.get(namespace);
        if (group === undefined) { group = []; this.orphans.set(namespace, group); }
        group.push(pod);
      } else if (typeof owner.uid === "string") {
        let namespaceOwners = this.owned.get(namespace);
        if (namespaceOwners === undefined) { namespaceOwners = new Map(); this.owned.set(namespace, namespaceOwners); }
        let group = namespaceOwners.get(owner.uid);
        if (group === undefined) { group = []; namespaceOwners.set(owner.uid, group); }
        group.push(pod);
      }
    }
  }

  candidates(context: JobContext): KubernetesObject[] {
    const owned = this.owned.get(context.namespace)?.get(context.uid) ?? [];
    const selector = record(record(context.object.spec)?.selector);
    const matchLabels = stringMap(selector?.matchLabels);
    const orphans = this.labels.matching(context.namespace, matchLabels);
    if (owned.length === 0) return orphans;
    if (orphans.length === 0) return owned;
    return [...owned, ...orphans].sort((left, right) => this.order.get(left)! - this.order.get(right)!);
  }
}

function externallyManaged(job: KubernetesObject): boolean {
  const managedBy = stringValue(record(job.spec)?.managedBy);
  return managedBy !== undefined && managedBy !== "kubernetes.io/job-controller";
}

function jobReference(context: JobContext): OwnerReference {
  return {
    apiVersion: "batch/v1",
    kind: "Job",
    name: context.name,
    uid: context.uid,
    controller: true,
    blockOwnerDeletion: true,
  };
}

function withJobReference(pod: KubernetesObject, context: JobContext): KubernetesObject {
  const updated = structuredClone(pod);
  const refs = Array.isArray(updated.metadata.ownerReferences)
    ? updated.metadata.ownerReferences.filter((reference) => record(reference)?.controller !== true)
    : [];
  updated.metadata.ownerReferences = [...refs, jobReference(context)];
  return updated;
}

function jobContext(object: KubernetesObject): JobContext {
  const name = objectName(object);
  const namespace = objectNamespace(object);
  const uid = stringValue(object.metadata.uid);
  const spec = record(object.spec);
  const template = record(spec?.template);
  const templateMetadata = record(template?.metadata) ?? {};
  const templateSpec = record(template?.spec);
  if (name === undefined || namespace === undefined || uid === undefined || spec === undefined || template === undefined || templateSpec === undefined) {
    throw new Error("Job must have a name, namespace, UID, spec, and Pod template");
  }
  const restartPolicy = stringValue(templateSpec.restartPolicy) ?? "Never";
  if (restartPolicy !== "Never" && restartPolicy !== "OnFailure") throw new Error("Job Pod restartPolicy must be Never or OnFailure");
  const completionMode = stringValue(spec.completionMode) ?? "NonIndexed";
  if (completionMode !== "NonIndexed" && completionMode !== "Indexed") throw new Error("Job completionMode must be NonIndexed or Indexed");
  const replacementPolicy = stringValue(spec.podReplacementPolicy) ?? (spec.podFailurePolicy === undefined ? "TerminatingOrFailed" : "Failed");
  if (replacementPolicy !== "TerminatingOrFailed" && replacementPolicy !== "Failed") throw new Error("unsupported Job podReplacementPolicy " + replacementPolicy);
  const selectorMatches = selectorFor(spec.selector);
  return {
    object,
    name,
    namespace,
    uid,
    generation: numberValue(object.metadata.generation) ?? 1,
    completions: numberValue(spec.completions),
    parallelism: numberValue(spec.parallelism) ?? 1,
    backoffLimit: numberValue(spec.backoffLimit) ?? (spec.backoffLimitPerIndex === undefined ? 6 : 2_147_483_647),
    backoffLimitPerIndex: numberValue(spec.backoffLimitPerIndex),
    maxFailedIndexes: numberValue(spec.maxFailedIndexes),
    activeDeadlineSeconds: numberValue(spec.activeDeadlineSeconds),
    ttlSecondsAfterFinished: numberValue(spec.ttlSecondsAfterFinished),
    completionMode,
    podReplacementPolicy: replacementPolicy,
    restartPolicy,
    manualSelector: spec.manualSelector === true,
    suspend: spec.suspend === true,
    selectorMatches,
    template,
    templateMetadata,
    templateSpec,
    templateLabels: stringMap(templateMetadata.labels),
    podFailurePolicy: record(spec.podFailurePolicy),
    successPolicy: record(spec.successPolicy),
  };
}

function podIndex(pod: KubernetesObject): number | undefined {
  const annotations = stringMap(pod.metadata.annotations);
  const labels = stringMap(pod.metadata.labels);
  const value = annotations[completionIndexAnnotation] ?? labels[completionIndexLabel];
  if (value === undefined || !/^\d+$/.test(value)) return undefined;
  const index = Number(value);
  return Number.isSafeInteger(index) ? index : undefined;
}

function validPodIndex(context: JobContext, pod: KubernetesObject): number | undefined {
  const index = podIndex(pod);
  return index !== undefined && index < (context.completions ?? 0) ? index : undefined;
}

function terminalPhase(pod: KubernetesObject): "Succeeded" | "Failed" | undefined {
  const phase = stringValue(record(pod.status)?.phase);
  return phase === "Succeeded" || phase === "Failed" ? phase : undefined;
}

function jobPodPhase(pod: KubernetesObject, context: JobContext): "Succeeded" | "Failed" | undefined {
  const phase = terminalPhase(pod);
  if (phase !== undefined) return phase;
  return context.podReplacementPolicy === "TerminatingOrFailed" && pod.metadata.deletionTimestamp !== undefined ? "Failed" : undefined;
}

function trackingFinalizer(pod: KubernetesObject): boolean {
  return Array.isArray(pod.metadata.finalizers) && pod.metadata.finalizers.includes(jobTrackingFinalizer);
}

function uidSet(value: unknown): Set<string> {
  return new Set(Array.isArray(value) ? value.filter((uid): uid is string => typeof uid === "string" && uid.length > 0) : []);
}

function uncountedPods(status: RecordValue): { succeeded: Set<string>; failed: Set<string> } {
  const pending = record(status.uncountedTerminatedPods) ?? {};
  return { succeeded: uidSet(pending.succeeded), failed: uidSet(pending.failed) };
}

function failureAnnotation(pod: KubernetesObject, key: string): number {
  const value = stringMap(pod.metadata.annotations)[key];
  if (value === undefined || !/^\d+$/.test(value)) return 0;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) && parsed <= 2_147_483_647 ? parsed : 0;
}

function podReady(pod: KubernetesObject): boolean {
  const conditions = record(pod.status)?.conditions;
  if (!Array.isArray(conditions)) return false;
  return conditions.some((condition) => {
    const item = record(condition);
    return item?.type === "Ready" && item.status === "True";
  });
}

function failurePolicyResult(context: JobContext, pod: KubernetesObject): PodFailureResult {
  const rules = context.podFailurePolicy?.rules;
  if (!Array.isArray(rules)) return { action: "Count" };
  const status = record(pod.status) ?? {};
  const conditions = Array.isArray(status.conditions) ? status.conditions.map(record).filter((item) => item !== undefined) : [];
  const containerStatuses = [
    ...(Array.isArray(status.containerStatuses) ? status.containerStatuses : []),
    ...(Array.isArray(status.initContainerStatuses) ? status.initContainerStatuses : []),
  ].map(record).filter((item) => item !== undefined);
  for (const [ruleIndex, rawRule] of rules.entries()) {
    const rule = record(rawRule);
    if (rule === undefined) continue;
    let message: string | undefined;
    const exitCodes = record(rule.onExitCodes);
    if (exitCodes !== undefined) {
      const operator = stringValue(exitCodes.operator);
      const values = Array.isArray(exitCodes.values) ? exitCodes.values.filter((value) => typeof value === "number") as number[] : [];
      const matched = containerStatuses.find((container) => {
        if (exitCodes.containerName !== undefined && container.name !== exitCodes.containerName) return false;
        const code = record(record(container.state)?.terminated)?.exitCode;
        return typeof code === "number" && code !== 0 &&
          (operator === "In" ? values.includes(code) : operator === "NotIn" ? !values.includes(code) : false);
      });
      if (matched === undefined) continue;
      const code = record(record(matched.state)?.terminated)?.exitCode;
      message = `Container ${String(matched.name)} for pod ${String(pod.metadata.namespace)}/${String(pod.metadata.name)} failed with exit code ${String(code)} matching ${String(rule.action)} rule at index ${ruleIndex}`;
    } else if (Array.isArray(rule.onPodConditions)) {
      const patterns: unknown[] = rule.onPodConditions;
      const matched = conditions.find((condition) => patterns.some((rawPattern) => {
        const pattern = record(rawPattern);
        if (pattern === undefined || typeof pattern.type !== "string") return false;
        const expectedStatus = stringValue(pattern.status) ?? "True";
        return condition?.type === pattern.type && condition.status === expectedStatus;
      }));
      if (matched === undefined) continue;
      message = `Pod ${String(pod.metadata.namespace)}/${String(pod.metadata.name)} has condition ${String(matched.type)} matching ${String(rule.action)} rule at index ${ruleIndex}`;
    } else continue;
    const action = stringValue(rule.action);
    if (action === "Ignore" || action === "FailJob" || action === "FailIndex") {
      return { action, message: action === "FailJob" ? message : undefined };
    }
    return { action: "Count" };
  }
  return { action: "Count" };
}

function matchedSuccessPolicy(context: JobContext, completed: IndexIntervals): string | undefined {
  const rules = context.successPolicy?.rules;
  if (!Array.isArray(rules) || completed.size === 0) return undefined;
  for (const [index, rawRule] of rules.entries()) {
    const rule = record(rawRule);
    if (rule === undefined) continue;
    const requiredIndexes = IndexIntervals.parse(rule.succeededIndexes, context.completions ?? 0);
    const requiredCount = numberValue(rule.succeededCount);
    if (rule.succeededIndexes !== undefined && requiredIndexes.size === 0) continue;
    if (requiredCount !== undefined) {
      const count = requiredIndexes.size === 0
        ? completed.size
        : requiredIndexes.intersectionSize(completed);
      if (count < requiredCount) continue;
    } else if (requiredIndexes.size > 0 && requiredIndexes.intersectionSize(completed) < requiredIndexes.size) {
      continue;
    }
    if (requiredIndexes.size > 0 || requiredCount !== undefined) return `Matched rules at index ${index}`;
  }
  return undefined;
}

function evaluateJob(context: JobContext, pods: KubernetesObject[]): JobEvaluation {
  const status = record(context.object.status) ?? {};
  const completedIndexes = IndexIntervals.parse(status.completedIndexes, context.completions ?? 0);
  const failedIndexes = IndexIntervals.parse(status.failedIndexes, context.completions ?? 0);
  const pending = uncountedPods(status);
  const succeededPods: KubernetesObject[] = [];
  const failedPods: KubernetesObject[] = [];
  const activePods: KubernetesObject[] = [];
  const failedByIndex = new Map<number, number>();
  const ignoredByIndex = new Map<number, number>();
  let countedFailures = (numberValue(status.failed) ?? 0) + pending.failed.size;
  let newlySucceeded = 0;
  let failedJobMessage: string | undefined;
  for (const pod of pods) {
    const phase = jobPodPhase(pod, context);
    if (terminalPhase(pod) === undefined) {
      activePods.push(pod);
      if (phase === undefined) continue;
    }
    const uid = stringValue(pod.metadata.uid);
    const tracked = uid !== undefined && trackingFinalizer(pod);
    const alreadyPending = uid !== undefined && (pending.succeeded.has(uid) || pending.failed.has(uid));
    const validIndex = validPodIndex(context, pod);
    if (phase === "Succeeded") {
      succeededPods.push(pod);
      if (tracked && !alreadyPending && context.completionMode === "NonIndexed") newlySucceeded += 1;
      if (context.completionMode === "Indexed" && tracked && validIndex !== undefined) {
        completedIndexes.add(validIndex);
      }
      continue;
    }
    failedPods.push(pod);
    const result = failurePolicyResult(context, pod);
    if (tracked && result.action === "FailJob") failedJobMessage ??= result.message ?? "Pod failure policy marked the Job failed";
    if (tracked && result.action === "FailIndex" && validIndex !== undefined) failedIndexes.add(validIndex);
    if (tracked && !alreadyPending && result.action !== "Ignore") {
      countedFailures += 1;
    }
    if (tracked && validIndex !== undefined && context.completionMode === "Indexed") {
      const attempts = failureAnnotation(pod, indexFailureCountAnnotation) + (result.action === "Ignore" ? 0 : 1);
      const ignored = failureAnnotation(pod, indexIgnoredFailureCountAnnotation) + (result.action === "Ignore" ? 1 : 0);
      failedByIndex.set(validIndex, Math.max(failedByIndex.get(validIndex) ?? 0, attempts));
      ignoredByIndex.set(validIndex, Math.max(ignoredByIndex.get(validIndex) ?? 0, ignored));
    }
  }
  const perIndexLimit = context.backoffLimitPerIndex;
  if (perIndexLimit !== undefined) {
    for (const [index, failures] of failedByIndex) if (failures > perIndexLimit) failedIndexes.add(index);
  }
  failedIndexes.removeAll(completedIndexes);
  const succeededCount = context.completionMode === "Indexed"
    ? completedIndexes.size
    : (numberValue(status.succeeded) ?? 0) + pending.succeeded.size + newlySucceeded;
  return { succeededPods, failedPods, activePods, completedIndexes, failedIndexes, failedByIndex, ignoredByIndex, succeededCount, countedFailures, failedJobMessage };
}

// Mirrors upstream manageJob/activePodsForRemoval: Indexed Jobs always drop duplicate and out-of-range
// indexes, then the least valuable Pods go until no more than the wanted number remain active.
function activePodsForRemoval(context: JobContext, evaluation: JobEvaluation, active: KubernetesObject[]): KubernetesObject[] {
  const wantActive = context.completions === undefined
    ? evaluation.succeededCount > 0 ? active.length : context.parallelism
    : Math.min(context.parallelism, Math.max(0, context.completions - evaluation.succeededCount));
  const removeAtLeast = Math.max(0, active.length - wantActive);
  const remove: KubernetesObject[] = [];
  let remaining = active;
  if (context.completionMode === "Indexed") {
    const byIndex = new Map<number, KubernetesObject[]>();
    for (const pod of active) {
      const index = validPodIndex(context, pod);
      if (index === undefined) remove.push(pod);
      else {
        const group = byIndex.get(index);
        if (group === undefined) byIndex.set(index, [pod]);
        else group.push(pod);
      }
    }
    remaining = [];
    for (const group of byIndex.values()) {
      const ordered = sortPodsForDeletion(group, [], Date.now(), false);
      remaining.push(ordered.pop() as KubernetesObject);
      remove.push(...ordered);
    }
  }
  if (remove.length < removeAtLeast) {
    remove.push(...sortPodsForDeletion(remaining, [], Date.now(), false).slice(0, removeAtLeast - remove.length));
  }
  return remove.slice(0, maxPodCreationsPerSync);
}

function trackedUids(pods: KubernetesObject[]): Set<string> {
  return new Set(pods.filter(trackingFinalizer).map((pod) => stringValue(pod.metadata.uid)).filter((uid): uid is string => uid !== undefined));
}

function foldUncounted(status: RecordValue, withFinalizer: Set<string>): void {
  const pending = uncountedPods(status);
  for (const field of ["succeeded", "failed"] as const) {
    let count = numberValue(status[field]) ?? 0;
    for (const uid of pending[field]) {
      if (!withFinalizer.has(uid)) {
        pending[field].delete(uid);
        count += 1;
      }
    }
    status[field] = count;
  }
  const remaining: RecordValue = {};
  if (pending.succeeded.size > 0) remaining.succeeded = [...pending.succeeded];
  if (pending.failed.size > 0) remaining.failed = [...pending.failed];
  status.uncountedTerminatedPods = remaining;
}

function prepareTracking(
  context: JobContext, pods: KubernetesObject[], evaluation: JobEvaluation, ending: boolean,
): { status: RecordValue; remove: KubernetesObject[]; allProcessed: boolean } {
  const status = structuredClone(record(context.object.status) ?? {});
  foldUncounted(status, trackedUids(pods));
  const pending = uncountedPods(status);
  const completed = IndexIntervals.parse(status.completedIndexes, context.completions ?? 0);
  const failed = IndexIntervals.parse(status.failedIndexes, context.completions ?? 0);
  const activeIndexes = new Set(evaluation.activePods
    .filter((pod) => pod.metadata.deletionTimestamp === undefined)
    .map(podIndex).filter((index): index is number => index !== undefined));
  const delayed = new Map<number, { pod: KubernetesObject; count: number; time: number }>();
  if (!ending && context.backoffLimitPerIndex !== undefined) {
    for (const pod of evaluation.failedPods) {
      const index = podIndex(pod);
      if (!trackingFinalizer(pod) || index === undefined || index >= (context.completions ?? 0) ||
          activeIndexes.has(index) || evaluation.completedIndexes.has(index) || evaluation.failedIndexes.has(index)) continue;
      const count = failureAnnotation(pod, indexFailureCountAnnotation) + failureAnnotation(pod, indexIgnoredFailureCountAnnotation);
      const time = finishedAt(pod) ?? 0;
      const old = delayed.get(index);
      if (old === undefined || count > old.count || (count === old.count && time >= old.time)) delayed.set(index, { pod, count, time });
    }
  }
  const delayedPods = new Set([...delayed.values()].map(({ pod }) => pod.metadata.uid));
  const candidates = pods.filter((pod) => trackingFinalizer(pod) && jobPodPhase(pod, context) !== undefined && typeof pod.metadata.uid === "string");
  candidates.sort((left, right) => {
    const leftPending = pending.succeeded.has(String(left.metadata.uid)) || pending.failed.has(String(left.metadata.uid));
    const rightPending = pending.succeeded.has(String(right.metadata.uid)) || pending.failed.has(String(right.metadata.uid));
    if (leftPending !== rightPending) return leftPending ? -1 : 1;
    return context.completionMode === "Indexed" ? (podIndex(left) ?? Infinity) - (podIndex(right) ?? Infinity) : 0;
  });
  const remove: KubernetesObject[] = [];
  let allProcessed = true;
  for (const pod of candidates) {
    const uid = String(pod.metadata.uid);
    if (delayedPods.has(pod.metadata.uid) && !pending.succeeded.has(uid) && !pending.failed.has(uid)) continue;
    if (remove.length >= maxUncountedPods) {
      allProcessed = false;
      continue;
    }
    remove.push(pod);
    const validIndex = validPodIndex(context, pod);
    if (jobPodPhase(pod, context) === "Succeeded") {
      if (context.completionMode === "Indexed") {
        if (validIndex !== undefined) completed.add(validIndex);
      } else if (!pending.failed.has(uid)) pending.succeeded.add(uid);
    } else {
      const result = failurePolicyResult(context, pod);
      if (context.completionMode === "Indexed" && validIndex !== undefined && evaluation.failedIndexes.has(validIndex)) failed.add(validIndex);
      if (result.action !== "Ignore" && (context.completionMode !== "Indexed" || validIndex !== undefined) && !pending.succeeded.has(uid)) {
        pending.failed.add(uid);
      }
    }
  }
  failed.removeAll(completed);
  if (context.completionMode === "Indexed") {
    status.succeeded = completed.size;
    const completedIndexes = completed.toString();
    const failedIndexes = failed.toString();
    if (completedIndexes === "") delete status.completedIndexes;
    else status.completedIndexes = completedIndexes;
    if (failedIndexes === "") delete status.failedIndexes;
    else status.failedIndexes = failedIndexes;
  }
  const remaining: RecordValue = {};
  if (pending.succeeded.size > 0) remaining.succeeded = [...pending.succeeded];
  if (pending.failed.size > 0) remaining.failed = [...pending.failed];
  status.uncountedTerminatedPods = remaining;
  return { status, remove, allProcessed };
}

function restartCount(pod: KubernetesObject): number {
  const status = record(pod.status) ?? {};
  const containers = [
    ...(Array.isArray(status.containerStatuses) ? status.containerStatuses : []),
    ...(Array.isArray(status.initContainerStatuses) ? status.initContainerStatuses : []),
  ];
  return containers.reduce((total, value) => total + (numberValue(record(value)?.restartCount) ?? 0), 0);
}

function pastBackoffLimitOnFailure(context: JobContext, pods: KubernetesObject[]): boolean {
  if (context.restartPolicy !== "OnFailure") return false;
  let restarts = 0;
  for (const pod of pods) {
    const phase = record(pod.status)?.phase;
    if (phase === "Running" || phase === "Pending") restarts += restartCount(pod);
  }
  return context.backoffLimit === 0 ? restarts > 0 : restarts >= context.backoffLimit;
}

function finishedAt(pod: KubernetesObject): number | undefined {
  const status = record(pod.status) ?? {};
  const init = record(pod.spec)?.initContainers;
  const sidecars = new Set((Array.isArray(init) ? init : []).map(record)
    .filter((container) => container?.restartPolicy === "Always").map((container) => container?.name));
  const containers = [
    ...(Array.isArray(status.containerStatuses) ? status.containerStatuses : []),
    ...(Array.isArray(status.initContainerStatuses) ? status.initContainerStatuses.filter((item) => sidecars.has(record(item)?.name)) : []),
  ];
  let latest: number | undefined;
  for (const value of containers) {
    const item = record(value);
    const timestamp = stringValue(record(record(item?.state)?.terminated)?.finishedAt);
    const time = timestamp === undefined || timestamp.startsWith("0001-01-01") ? NaN : Date.parse(timestamp);
    if (!Number.isFinite(time)) {
      latest = undefined;
      break;
    }
    latest = Math.max(latest ?? time, time);
  }
  if (latest !== undefined) return latest;
  const conditions = Array.isArray(status.conditions) ? status.conditions.map(record) : [];
  const ready = conditions.find((condition) => condition?.type === "Ready" && condition.status === "False");
  const readyTime = stringValue(ready?.lastTransitionTime);
  if (readyTime !== undefined && Number.isFinite(Date.parse(readyTime))) return Date.parse(readyTime);
  const deletion = stringValue(pod.metadata.deletionTimestamp);
  if (deletion !== undefined && Number.isFinite(Date.parse(deletion))) {
    return Date.parse(deletion) - (numberValue(pod.metadata.deletionGracePeriodSeconds) ?? 0) * 1000;
  }
  const created = stringValue(pod.metadata.creationTimestamp);
  const time = created === undefined ? NaN : Date.parse(created);
  return Number.isFinite(time) ? time : undefined;
}

function retryDelay(failures: number): number {
  return failures <= 0 ? 0 : Math.min(10_000 * (2 ** Math.min(6, failures - 1)), 10 * 60_000);
}

function backoffUntil(backoff: JobBackoff, now: number): number {
  return backoff.lastFailure === undefined ? now : backoff.lastFailure + retryDelay(backoff.failures);
}

function lastFailureByIndex(evaluation: JobEvaluation): Map<number, number> {
  const latest = new Map<number, number>();
  for (const pod of evaluation.failedPods) {
    const index = podIndex(pod), time = finishedAt(pod);
    if (index !== undefined && time !== undefined && Number.isFinite(time)) latest.set(index, Math.max(latest.get(index) ?? time, time));
  }
  return latest;
}

function conditionFor(
  type: string,
  status: "True" | "False",
  reason: string,
  message: string,
  now: string,
  previous: unknown,
): RecordValue {
  const old = Array.isArray(previous) ? previous.map(record).find((item) => item?.type === type) : undefined;
  const unchanged = old?.status === status && old.reason === reason && old.message === message;
  return {
    type,
    status,
    reason,
    message,
    lastTransitionTime: old?.status === status ? old.lastTransitionTime ?? now : now,
    lastProbeTime: unchanged ? old.lastProbeTime ?? now : now,
  };
}

function setCondition(conditions: unknown, next: RecordValue): RecordValue[] {
  const items = Array.isArray(conditions) ? conditions.map(record).filter((item) => item !== undefined) as RecordValue[] : [];
  const index = items.findIndex((condition) => condition.type === next.type);
  if (index < 0) items.push(next);
  else items[index] = next;
  return items;
}

function terminalCondition(job: KubernetesObject): "Complete" | "Failed" | undefined {
  const conditions = record(job.status)?.conditions;
  if (!Array.isArray(conditions)) return undefined;
  for (const condition of conditions) {
    const item = record(condition);
    if (item?.status === "True" && (item.type === "Complete" || item.type === "Failed")) return item.type;
  }
  return undefined;
}

function trueCondition(job: KubernetesObject, type: string): RecordValue | undefined {
  const conditions = record(job.status)?.conditions;
  if (!Array.isArray(conditions)) return undefined;
  return conditions.map(record).find((condition) => condition?.type === type && condition.status === "True");
}

export interface JobControllerOptions {
  onError?: (error: unknown) => void;
  resyncIntervalMs?: number;
  deletePod?: PodDeletionHandler;
}

export class JobController {
  private readonly onError: (error: unknown) => void;
  private readonly objects: ObjectReconciler;
  private readonly resyncIntervalMs: number;
  private readonly deletePodRequest: PodDeletionHandler | undefined;
  private readonly backoffs = new Map<string, JobBackoff>();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: JobControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("Job reconciliation failed", error));
    this.objects = new ObjectReconciler((error) => this.onError(error));
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
    this.deletePodRequest = options.deletePod;
  }

  async run(signal: AbortSignal): Promise<void> {
    const jobs = this.registry.getByPlural("jobs", "batch", "v1");
    const pods = this.registry.getByPlural("pods", "", "v1");
    if (jobs === undefined || pods === undefined) return;
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcile(jobs, pods, namespace), this.onError);
    this.objects.queue = queue;
    const resync = setInterval(() => void queue.request(), this.resyncIntervalMs);
    try {
      const watchers = [jobs, pods].map((resource) => this.watchResource(resource, queue, signal));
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

  private nextBackoff(context: JobContext, pods: KubernetesObject[]): JobBackoff {
    const previous = this.backoffs.get(context.uid);
    const present = trackedUids(pods);
    const seen = new Set([...(previous?.seen ?? [])].filter((uid) => present.has(uid)));
    const pending = uncountedPods(record(context.object.status) ?? {});
    let failures = previous?.failures ?? 0;
    let lastFailure = previous?.lastFailure;
    let latestSuccess: number | undefined;
    const newFailures: number[] = [];
    for (const pod of pods) {
      const uid = stringValue(pod.metadata.uid);
      const phase = jobPodPhase(pod, context);
      if (uid === undefined || phase === undefined || !present.has(uid) || seen.has(uid) ||
          pending.succeeded.has(uid) || pending.failed.has(uid)) continue;
      seen.add(uid);
      const time = finishedAt(pod) ?? Date.now();
      if (phase === "Succeeded") latestSuccess = Math.max(latestSuccess ?? time, time);
      else newFailures.push(time);
    }
    if (latestSuccess !== undefined) {
      failures = 0;
      lastFailure = undefined;
    }
    for (const time of newFailures) {
      if (latestSuccess !== undefined && time <= latestSuccess) continue;
      failures += 1;
      lastFailure = Math.max(lastFailure ?? time, time);
    }
    return { namespace: context.namespace, failures, lastFailure, seen };
  }

  private async reconcile(jobsResource: ResourceDefinition, podResource: ResourceDefinition, namespace?: string): Promise<void> {
    const [jobSnapshot, podSnapshot] = await Promise.all([
      this.store.list(jobsResource, namespace), this.store.list(podResource, namespace),
    ]);
    const jobs = jobSnapshot.items.filter((job) => typeof job.metadata.uid === "string");
    const podIndex = jobs.length >= 4 ? new JobPodIndex(podSnapshot.items) : undefined;
    const liveUids = new Set(jobs.map((job) => job.metadata.uid));
    for (const [uid, backoff] of this.backoffs) {
      if ((namespace === undefined || backoff.namespace === namespace) && !liveUids.has(uid)) this.backoffs.delete(uid);
    }
    await this.objects.each(jobs, (job) => job,
      (listed) => this.reconcileJob(listed, podSnapshot.items, jobsResource, podResource, podIndex));
    const jobsByName = new Map(jobs.map((job) => [(objectNamespace(job) ?? "") + "/" + String(job.metadata.name), job]));
    for (const pod of podSnapshot.items) {
      if (!Array.isArray(pod.metadata.finalizers) || !pod.metadata.finalizers.includes(jobTrackingFinalizer)) continue;
      const owner = controllerReference(pod);
      if (owner !== undefined && (owner.kind !== "Job" || owner.apiVersion !== "batch/v1")) continue;
      const job = owner === undefined ? undefined : jobsByName.get((objectNamespace(pod) ?? "") + "/" + owner.name);
      if (job?.metadata.uid === owner?.uid && job !== undefined && (externallyManaged(job) ||
        job.metadata.deletionTimestamp === undefined && terminalCondition(job) === undefined)) continue;
      await this.cleanOrphanTrackingFinalizer(pod, jobsResource, podResource);
    }
  }

  private async cleanOrphanTrackingFinalizer(
    pod: KubernetesObject,
    jobsResource: ResourceDefinition,
    podResource: ResourceDefinition,
  ): Promise<void> {
    const name = objectName(pod);
    const namespace = objectNamespace(pod);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(podResource, namespace, name);
    if (current === undefined || current.metadata.uid !== pod.metadata.uid || typeof current.metadata.resourceVersion !== "string") return;
    const owner = controllerReference(current);
    if (owner !== undefined) {
      if (owner.kind !== "Job" || owner.apiVersion !== "batch/v1") return;
      const job = await this.store.get(jobsResource, namespace, owner.name);
      if (job?.metadata.uid === owner.uid && job !== undefined && (externallyManaged(job) ||
        job.metadata.deletionTimestamp === undefined && terminalCondition(job) === undefined)) return;
    }
    await this.setPodTrackingFinalizer(current, podResource, false, current.metadata.resourceVersion);
  }

  private async reconcileJob(
    listed: KubernetesObject,
    allPods: KubernetesObject[],
    jobsResource: ResourceDefinition,
    podResource: ResourceDefinition,
    podIndex?: JobPodIndex,
  ): Promise<void> {
    const name = objectName(listed);
    const namespace = objectNamespace(listed);
    if (name === undefined || namespace === undefined) return;
    let current = await this.store.get(jobsResource, namespace, name);
    if (current === undefined || current.metadata.uid !== listed.metadata.uid) return;
    if (externallyManaged(current)) {
      // The TTL applies whichever controller finished the Job.
      await this.expireIfNeeded(current, jobsResource, Date.now());
      return;
    }
    if (current.metadata.deletionTimestamp !== undefined) {
      await this.removeJobControllerFinalizer(namespace, name, String(current.metadata.uid), jobsResource);
      return;
    }
    current = await this.ensureSelector(current, jobsResource);
    const context = jobContext(current);
    const pods = await this.claimPods(context, podIndex?.candidates(context) ?? allPods, podResource);
    await this.reconcileJobPods(context, pods, jobsResource, podResource);
  }

  private async ensureSelector(job: KubernetesObject, resource: ResourceDefinition): Promise<KubernetesObject> {
    const spec = record(job.spec) ?? {};
    const selector = record(spec.selector);
    const matchLabels = record(selector?.matchLabels);
    const manualSelector = spec.manualSelector === true;
    const matchExpressions = selector?.matchExpressions;
    if (manualSelector || (matchLabels !== undefined && Object.keys(matchLabels).length > 0) ||
        (Array.isArray(matchExpressions) && matchExpressions.length > 0)) return job;

    const name = objectName(job);
    const namespace = objectNamespace(job);
    const uid = stringValue(job.metadata.uid);
    if (name === undefined || namespace === undefined || uid === undefined) return job;
    const updated = structuredClone(job);
    const updatedSpec = structuredClone(spec);
    const labels = {
      [jobUIDLabel]: uid,
      [jobNameLabel]: name,
      [legacyJobUIDLabel]: uid,
      [legacyJobNameLabel]: name,
    };
    updatedSpec.selector = { matchLabels: { [jobUIDLabel]: uid, [jobNameLabel]: name } };
    const template = record(updatedSpec.template) ?? {};
    const metadata = record(template.metadata) ?? {};
    template.metadata = { ...metadata, labels: { ...stringMap(metadata.labels), ...labels } };
    updatedSpec.template = template;
    updated.spec = updatedSpec;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== uid) return job;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async claimPods(context: JobContext, allPods: KubernetesObject[], resource: ResourceDefinition): Promise<KubernetesObject[]> {
    const result: KubernetesObject[] = [];
    for (const pod of allPods) {
      if (objectNamespace(pod) !== context.namespace) continue;
      const owner = controllerReference(pod);
      const owned = isOwnerKind(owner, "batch", "Job") && owner.name === context.name && owner.uid === context.uid;
      const matches = context.selectorMatches(stringMap(pod.metadata.labels));
      if (owned && !matches && context.object.metadata.deletionTimestamp === undefined) {
        const name = objectName(pod);
        if (name === undefined) continue;
        const current = await this.store.get(resource, context.namespace, name);
        if (current === undefined || current.metadata.uid !== pod.metadata.uid) continue;
        const currentOwner = controllerReference(current);
        if (currentOwner?.uid !== context.uid) continue;
        if (context.selectorMatches(stringMap(current.metadata.labels))) {
          result.push(await this.setPodTrackingFinalizer(current, resource, true));
          continue;
        }
        const released = structuredClone(current);
        const references = (released.metadata.ownerReferences ?? []).filter((reference) => reference.uid !== context.uid);
        if (references.length === 0) delete released.metadata.ownerReferences;
        else released.metadata.ownerReferences = references;
        const finalizers = (released.metadata.finalizers ?? []).filter((finalizer) => finalizer !== jobTrackingFinalizer);
        if (finalizers.length === 0) delete released.metadata.finalizers;
        else released.metadata.finalizers = finalizers;
        await this.store.update(resource, released, current.metadata.resourceVersion);
        continue;
      }
      if (!owned && (owner !== undefined || !matches || context.object.metadata.deletionTimestamp !== undefined ||
        pod.metadata.deletionTimestamp !== undefined)) continue;
      let claimed: KubernetesObject;
      if (!owned) {
        const name = objectName(pod);
        if (name === undefined) continue;
        const current = await this.store.get(resource, context.namespace, name);
        if (current === undefined || current.metadata.uid !== pod.metadata.uid) continue;
        if (controllerReference(current) !== undefined || current.metadata.deletionTimestamp !== undefined ||
          !context.selectorMatches(stringMap(current.metadata.labels))) continue;
        claimed = await this.store.update(resource, withJobReference(current, context), current.metadata.resourceVersion);
      } else {
        claimed = pod;
      }
      const tracked = !owned || terminalPhase(claimed) === undefined
        ? await this.setPodTrackingFinalizer(claimed, resource, true)
        : claimed;
      const currentOwner = controllerReference(tracked);
      if (isOwnerKind(currentOwner, "batch", "Job") && currentOwner.name === context.name && currentOwner.uid === context.uid) result.push(tracked);
    }
    return result;
  }

  private async reconcileJobPods(
    context: JobContext,
    initialPods: KubernetesObject[],
    jobsResource: ResourceDefinition,
    podResource: ResourceDefinition,
  ): Promise<void> {
    const now = Date.now();
    const oldStatus = record(context.object.status) ?? {};
    let pods = initialPods;
    let evaluation = evaluateJob(context, pods);
    const terminal = terminalCondition(context.object);
    if (terminal !== undefined) {
      for (const pod of evaluation.activePods) await this.deleteActivePod(pod, podResource);
      const condition = trueCondition(context.object, terminal);
      await this.updateStatus(context, pods, evaluation, terminal, undefined, jobsResource,
        stringValue(condition?.reason), stringValue(condition?.message));
      return;
    }

    let startTime = stringValue(oldStatus.startTime);
    if (startTime === undefined && !context.suspend) {
      startTime = new Date(now).toISOString();
      const updatedStatus = { ...oldStatus, startTime };
      await this.writeStatus(context, updatedStatus, jobsResource);
      const fresh = await this.store.get(jobsResource, context.namespace, context.name);
      if (fresh !== undefined && fresh.metadata.uid === context.uid) {
        context = jobContext(fresh);
        pods = await this.claimPods(context, initialPods, podResource);
        evaluation = evaluateJob(context, pods);
      }
    }

    const deadline = context.suspend || startTime === undefined || context.activeDeadlineSeconds === undefined
      ? undefined : Date.parse(startTime) + context.activeDeadlineSeconds * 1000;
    let failureReason: string | undefined;
    let failureMessage: string | undefined;
    const existingFailureTarget = trueCondition(context.object, "FailureTarget");
    const existingSuccessTarget = trueCondition(context.object, "SuccessCriteriaMet");
    if (existingFailureTarget !== undefined) {
      failureReason = stringValue(existingFailureTarget.reason) ?? "JobFailed";
      failureMessage = stringValue(existingFailureTarget.message) ?? "Job is failing";
    } else if (existingSuccessTarget === undefined && evaluation.failedJobMessage !== undefined) {
      failureReason = "PodFailurePolicy";
      failureMessage = evaluation.failedJobMessage;
    } else if (existingSuccessTarget === undefined &&
        (evaluation.countedFailures > context.backoffLimit || pastBackoffLimitOnFailure(context, pods))) {
      failureReason = "BackoffLimitExceeded";
      failureMessage = "Job has reached the specified backoff limit";
    } else if (existingSuccessTarget === undefined && deadline !== undefined && deadline <= now) {
      failureReason = "DeadlineExceeded";
      failureMessage = "Job was active longer than its specified deadline";
    } else if (existingSuccessTarget === undefined && context.maxFailedIndexes !== undefined && evaluation.failedIndexes.size > context.maxFailedIndexes) {
      failureReason = "MaxFailedIndexesExceeded";
      failureMessage = "Job has exceeded the maximum number of failed indexes";
    }

    const desiredCompletions = context.completions ?? 1;
    const policyMessage = context.completionMode === "Indexed" ? matchedSuccessPolicy(context, evaluation.completedIndexes) : undefined;
    const successPolicySatisfied = policyMessage !== undefined;
    const indexedComplete = context.completionMode === "Indexed" &&
      (evaluation.completedIndexes.size >= desiredCompletions || successPolicySatisfied);
    const nonIndexedComplete = context.completionMode === "NonIndexed" &&
      (context.completions === undefined
        ? evaluation.succeededCount > 0 && evaluation.activePods.every((pod) => pod.metadata.deletionTimestamp !== undefined)
        : evaluation.succeededCount >= desiredCompletions);
    const allIndexesAccounted = context.completionMode === "Indexed" &&
      evaluation.completedIndexes.size + evaluation.failedIndexes.size >= desiredCompletions;
    if (failureReason === undefined && existingSuccessTarget === undefined && !successPolicySatisfied &&
        allIndexesAccounted && evaluation.failedIndexes.size > 0) {
      failureReason = "FailedIndexes";
      failureMessage = "Job has one or more failed indexes";
    }
    const succeeded = failureReason === undefined && (existingSuccessTarget !== undefined || indexedComplete || nonIndexedComplete);
    if (failureReason !== undefined || succeeded) {
      for (const pod of evaluation.activePods) await this.deleteActivePod(pod, podResource);
      const successReason = existingSuccessTarget !== undefined
        ? stringValue(existingSuccessTarget.reason) ?? "CompletionsReached"
        : successPolicySatisfied ? "SuccessPolicy" : succeeded ? "CompletionsReached" : undefined;
      const successMessage = existingSuccessTarget !== undefined
        ? stringValue(existingSuccessTarget.message)
        : policyMessage ?? (succeeded ? "Reached expected number of succeeded pods" : undefined);
      if (evaluation.activePods.length > 0) {
        const latestSnapshot = await this.store.list(podResource, context.namespace);
        pods = latestSnapshot.items.filter((pod) => {
          const owner = controllerReference(pod);
          return isOwnerKind(owner, "batch", "Job") && owner.name === context.name && owner.uid === context.uid;
        });
        evaluation = evaluateJob(context, pods);
      }
      const targetCondition = failureReason !== undefined
        ? "FailureTarget"
        : "SuccessCriteriaMet";
      await this.updateStatus(
        context,
        pods,
        evaluation,
        evaluation.activePods.length > 0 ? undefined : succeeded ? "Complete" : "Failed",
        undefined,
        jobsResource,
        failureReason ?? successReason,
        failureMessage ?? successMessage,
        targetCondition,
      );
      return;
    }

    if (context.suspend) {
      for (const pod of evaluation.activePods) await this.deleteActivePod(pod, podResource);
      await this.updateStatus(context, pods, evaluation, undefined, "Suspended", jobsResource);
      return;
    }
    if (deadline !== undefined) this.objects.queue?.requestAfter(context.namespace, deadline - now);

    const activeNonTerminating = evaluation.activePods.filter((pod) => pod.metadata.deletionTimestamp === undefined);
    const excess = activePodsForRemoval(context, evaluation, activeNonTerminating);
    if (excess.length > 0) {
      // Deletions take precedence over creations within one sync, as in upstream manageJob.
      for (const pod of excess) await this.deleteActivePod(pod, podResource);
      const latestSnapshot = await this.store.list(podResource, context.namespace);
      pods = latestSnapshot.items.filter((pod) => {
        const owner = controllerReference(pod);
        return isOwnerKind(owner, "batch", "Job") && owner.name === context.name && owner.uid === context.uid;
      });
      await this.updateStatus(context, pods, evaluateJob(context, pods), undefined, undefined, jobsResource);
      return;
    }
    const terminating = evaluation.activePods.filter((pod) => pod.metadata.deletionTimestamp !== undefined);
    const canRetryAt = backoffUntil(this.nextBackoff(context, pods), now);
    let missing: PodCreation[] = [];
    if (context.completionMode === "Indexed" && context.backoffLimitPerIndex !== undefined) {
      missing = this.missingIndexes(context, evaluation, activeNonTerminating);
    } else if (now < canRetryAt) {
      this.objects.queue?.requestAfter(context.namespace, canRetryAt - now);
    } else if (context.completionMode === "Indexed") {
      missing = this.missingIndexes(context, evaluation, activeNonTerminating);
    } else {
      const occupying = activeNonTerminating.length + (context.podReplacementPolicy === "Failed" ? terminating.length : 0);
      const capacity = Math.max(0, context.parallelism - occupying);
      const remaining = context.completions === undefined
        ? evaluation.succeededCount > 0 ? 0 : capacity
        : Math.max(0, desiredCompletions - evaluation.succeededCount - occupying);
      missing = Array.from({ length: Math.min(capacity, remaining, maxPodCreationsPerSync) }, () => ({ failedAttempts: 0, ignoredAttempts: 0 }));
    }
    const { proceed, created: createdPods, failure } = await this.createPods(context, missing, podResource);
    if (!proceed) return;

    // Claimed and created Pods contain the controller's changes from this pass.
    if (createdPods.length > 0) {
      const names = new Set(createdPods.map(objectName));
      const owned = createdPods.filter((pod) => {
        const owner = controllerReference(pod);
        return isOwnerKind(owner, "batch", "Job") && owner.name === context.name && owner.uid === context.uid;
      });
      pods = [...pods.filter((pod) => !names.has(objectName(pod))), ...owned].sort(compareListObjects);
      evaluation = evaluateJob(context, pods);
    }
    await this.updateStatus(context, pods, evaluation, undefined, undefined, jobsResource);
    if (failure !== undefined) throw failure.error;
  }

  private missingIndexes(context: JobContext, evaluation: JobEvaluation, activePods: KubernetesObject[]): PodCreation[] {
    const completions = context.completions ?? 0;
    const excluded = evaluation.completedIndexes.clone();
    excluded.addAll(evaluation.failedIndexes);
    const occupied = context.podReplacementPolicy === "Failed" ? evaluation.activePods : activePods;
    excluded.addAll(IndexIntervals.fromIndexes(occupied.map(podIndex).filter((index): index is number => index !== undefined)));
    const limit = Math.min(maxPodCreationsPerSync, context.parallelism - occupied.length);
    const missing: PodCreation[] = [];
    const lastFailures = context.backoffLimitPerIndex === undefined ? undefined : lastFailureByIndex(evaluation);
    const now = Date.now();
    for (let index = excluded.nextMissing(0, completions);
      index !== undefined && missing.length < limit;
      index = excluded.nextMissing(index + 1, completions)) {
      const failedAttempts = evaluation.failedByIndex.get(index) ?? 0;
      const ignoredAttempts = evaluation.ignoredByIndex.get(index) ?? 0;
      const lastFailure = lastFailures?.get(index);
      if (lastFailure !== undefined && failedAttempts + ignoredAttempts > 0) {
        const wait = lastFailure + retryDelay(failedAttempts + ignoredAttempts) - now;
        if (wait > 0) {
          this.objects.queue?.requestAfter(context.namespace, wait);
          continue;
        }
      }
      missing.push({ index, failedAttempts, ignoredAttempts });
    }
    return missing;
  }

  // A failure is returned with the Pods created before it, so that status can count them.
  private async createPods(
    context: JobContext,
    missing: PodCreation[],
    resource: ResourceDefinition,
  ): Promise<{ proceed: boolean; created: KubernetesObject[]; failure?: { error: unknown } }> {
    const created: KubernetesObject[] = [];
    let namespaceTerminating = false, checked = 0;
    try {
      const completed = await slowStartBatch(missing.length, async (position) => {
        const { index, failedAttempts, ignoredAttempts } = missing[position]!;
        const pod = await this.createPod(context, index, failedAttempts, resource, ignoredAttempts);
        if (pod === undefined) namespaceTerminating = true;
        else created.push(pod);
      }, async () => {
        if (namespaceTerminating) return false;
        if (created.length - checked < podCreationBatchSize) return true;
        checked = created.length;
        return this.continuePodCreation(context);
      });
      return { proceed: completed || namespaceTerminating, created };
    } catch (error) {
      return { proceed: true, created, failure: { error } };
    }
  }

  private async continuePodCreation(context: JobContext): Promise<boolean> {
    await yieldToEventLoop();
    const resource = this.registry.getByPlural("jobs", "batch", "v1");
    if (resource === undefined) return false;
    const current = await this.store.get(resource, context.namespace, context.name);
    return current?.metadata.uid === context.uid && current.metadata.deletionTimestamp === undefined &&
      current.metadata.resourceVersion === context.object.metadata.resourceVersion;
  }

  private async createPod(
    context: JobContext, index: number | undefined, failedAttempts: number, resource: ResourceDefinition, ignoredAttempts = 0,
  ): Promise<KubernetesObject | undefined> {
    const generateName = jobPodNamePrefix(context.name, index);
    const name = generateName + generatedPodSuffix();
    const labels = { ...context.templateLabels };
    const selectorLabels = record(record(context.object.spec)?.selector)?.matchLabels;
    Object.assign(labels, stringMap(selectorLabels));
    if (!context.manualSelector) {
      labels[jobUIDLabel] = context.uid;
      labels[jobNameLabel] = context.name;
      labels[legacyJobUIDLabel] = context.uid;
      labels[legacyJobNameLabel] = context.name;
    }
    const annotations = stringMap(context.templateMetadata.annotations);
    const spec = structuredClone(context.templateSpec);
    spec.restartPolicy = context.restartPolicy;
    if (index !== undefined) {
      spec.hostname = `${context.name}-${index}`;
      labels[completionIndexLabel] = String(index);
      annotations[completionIndexAnnotation] = String(index);
      if (context.backoffLimitPerIndex !== undefined) {
        annotations[indexFailureCountAnnotation] = String(failedAttempts);
        if (ignoredAttempts > 0) annotations[indexIgnoredFailureCountAnnotation] = String(ignoredAttempts);
        else delete annotations[indexIgnoredFailureCountAnnotation];
      }
      for (const containerList of [spec.containers, spec.initContainers]) {
        if (!Array.isArray(containerList)) continue;
        for (const rawContainer of containerList) {
          const container = record(rawContainer);
          if (container === undefined) continue;
          const env = Array.isArray(container.env) ? container.env.filter((item) => record(item) !== undefined) as RecordValue[] : [];
          if (!env.some((item) => item.name === "JOB_COMPLETION_INDEX")) {
            env.push({ name: "JOB_COMPLETION_INDEX", valueFrom: { fieldRef: {
              apiVersion: "v1", fieldPath: `metadata.labels['${completionIndexLabel}']`,
            } } });
          }
          container.env = env;
        }
      }
    }
    const templateRefs = Array.isArray(context.templateMetadata.ownerReferences)
      ? context.templateMetadata.ownerReferences.filter((reference) => record(reference)?.controller !== true) as OwnerReference[]
      : [];
    const pod: KubernetesObject = {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name,
        generateName,
        namespace: context.namespace,
        labels,
        ...(Object.keys(annotations).length > 0 ? { annotations } : {}),
        ownerReferences: [...templateRefs, jobReference(context)],
        finalizers: [jobTrackingFinalizer],
      },
      spec,
    };
    try {
      return await this.store.create(resource, pod);
    } catch (error) {
      if (isNamespaceTerminating(error)) return undefined;
      throw error;
    }
  }

  private async updateStatus(
    context: JobContext,
    pods: KubernetesObject[],
    evaluation: JobEvaluation,
    terminal?: "Complete" | "Failed",
    suspended?: "Suspended",
    resource?: ResourceDefinition,
    reason?: string,
    message?: string,
    targetCondition?: "FailureTarget" | "SuccessCriteriaMet",
  ): Promise<void> {
    const jobResource = resource ?? this.registry.getByPlural("jobs", "batch", "v1");
    const podResource = this.registry.getByPlural("pods", "", "v1");
    if (jobResource === undefined || podResource === undefined) return;
    const previous = record(context.object.status) ?? {};
    const tracking = prepareTracking(context, pods, evaluation, terminal !== undefined || targetCondition !== undefined);
    const active = evaluation.activePods.filter((pod) => pod.metadata.deletionTimestamp === undefined);
    const status: RecordValue = {
      ...tracking.status,
      observedGeneration: context.generation,
      active: active.length,
      ready: active.filter(podReady).length,
      terminating: evaluation.activePods.filter((pod) => pod.metadata.deletionTimestamp !== undefined).length,
    };
    const conditions = Array.isArray(previous.conditions) ? structuredClone(previous.conditions) as unknown[] : [];
    const conditionNow = new Date().toISOString();
    if (suspended !== undefined) {
      delete status.startTime;
      const next = conditionFor("Suspended", "True", "JobSuspended", "Job is suspended", conditionNow, conditions);
      status.conditions = setCondition(conditions, next);
    } else {
      const suspendedIndex = Array.isArray(conditions) ? conditions.findIndex((item) => record(item)?.type === "Suspended") : -1;
      if (suspendedIndex >= 0) {
        const next = conditionFor("Suspended", "False", "JobResumed", "Job is active", conditionNow, conditions);
        status.conditions = setCondition(conditions, next);
      }
    }
    if (terminal !== undefined) {
      if (terminal === "Complete") {
        const next = conditionFor(
          "Complete",
          "True",
          reason ?? "CompletionsReached",
          message ?? "Job completed successfully",
          conditionNow,
          conditions,
        );
        status.conditions = setCondition(status.conditions ?? conditions, next);
        status.completionTime = stringValue(previous.completionTime) ?? conditionNow;
      } else {
        const next = conditionFor("Failed", "True", reason ?? "JobFailed", message ?? "Job failed", conditionNow, conditions);
        status.conditions = setCondition(status.conditions ?? conditions, next);
        delete status.completionTime;
      }
    }
    if (targetCondition !== undefined) {
      const targetReason = reason ?? (targetCondition === "SuccessCriteriaMet" ? "SuccessPolicy" : "JobFailed");
      const targetMessage = message ?? (targetCondition === "SuccessCriteriaMet" ? "Job reached its success policy" : "Job is failing");
      const next = conditionFor(targetCondition, "True", targetReason, targetMessage, conditionNow, status.conditions ?? conditions);
      status.conditions = setCondition(status.conditions ?? conditions, next);
    }
    if (status.startTime === undefined && !context.suspend && suspended === undefined) {
      status.startTime = stringValue(previous.startTime) ?? conditionNow;
    }
    const staged = structuredClone(status);
    if (terminal !== undefined && terminalCondition(context.object) === undefined) {
      const old = conditions.map(record).find((condition) => condition?.type === terminal);
      const stagedConditions = Array.isArray(staged.conditions)
        ? staged.conditions.filter((condition) => record(condition)?.type !== terminal) : [];
      if (old !== undefined) stagedConditions.push(old);
      staged.conditions = stagedConditions;
      if (previous.completionTime === undefined) delete staged.completionTime;
      else staged.completionTime = previous.completionTime;
    }
    const saved = await this.writeStatus(context, staged, jobResource);
    if (saved === undefined) return;
    this.backoffs.set(context.uid, this.nextBackoff(context, pods));

    const withFinalizer = trackedUids(pods);
    for (const pod of tracking.remove) {
      const updated = await this.setPodTrackingFinalizer(pod, podResource, false, pod.metadata.resourceVersion);
      if (!trackingFinalizer(updated)) withFinalizer.delete(String(pod.metadata.uid));
    }
    const folded = structuredClone(staged);
    foldUncounted(folded, withFinalizer);
    const pending = uncountedPods(folded);
    const ready = tracking.allProcessed && pending.succeeded.size === 0 && pending.failed.size === 0 &&
      tracking.remove.every((pod) => !withFinalizer.has(String(pod.metadata.uid)));
    if (terminal !== undefined && ready) {
      const final = Array.isArray(status.conditions) ? status.conditions.map(record).find((condition) => condition?.type === terminal) : undefined;
      if (final !== undefined) folded.conditions = setCondition(folded.conditions, final);
      if (status.completionTime === undefined) delete folded.completionTime;
      else folded.completionTime = status.completionTime;
    }
    const updated = await this.writeStatus({ ...context, object: saved }, folded, jobResource);
    if (terminal !== undefined && updated !== undefined && terminalCondition(updated) !== undefined) {
      await this.expireIfNeeded(updated, jobResource, Date.now());
    }
  }

  private async writeStatus(context: JobContext, status: RecordValue, resource: ResourceDefinition): Promise<KubernetesObject | undefined> {
    const current = await this.store.get(resource, context.namespace, context.name);
    if (current === undefined || current.metadata.uid !== context.uid) return undefined;
    if (current.metadata.generation !== context.generation) return undefined;
    const observedResourceVersion = context.object.metadata.resourceVersion;
    if (typeof observedResourceVersion === "string" && current.metadata.resourceVersion !== observedResourceVersion) return undefined;
    if (isDeepStrictEqual(current.status ?? {}, status)) return current;
    const updated = structuredClone(current);
    updated.status = status;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async expireIfNeeded(job: KubernetesObject, resource: ResourceDefinition, now: number): Promise<void> {
    const seconds = numberValue(record(job.spec)?.ttlSecondsAfterFinished);
    if (seconds === undefined) return;
    const terminal = terminalCondition(job);
    if (terminal === undefined || job.metadata.deletionTimestamp !== undefined) return;
    const finished = stringValue(trueCondition(job, terminal)?.lastTransitionTime);
    const expiresAt = finished === undefined ? Number.NaN : Date.parse(finished) + seconds * 1000;
    if (!Number.isFinite(expiresAt)) return;
    if (expiresAt > now) {
      this.objects.queue?.requestAfter(objectNamespace(job) ?? "", expiresAt - now);
      return;
    }
    // Foreground deletion keeps the Job until the garbage collector has removed its Pods.
    const deleting = structuredClone(job);
    deleting.metadata.deletionTimestamp = new Date(now).toISOString();
    deleting.metadata.deletionGracePeriodSeconds = 0;
    deleting.metadata.finalizers = [
      ...(deleting.metadata.finalizers ?? []).filter((finalizer) =>
        finalizer !== orphanDependentsFinalizer && finalizer !== foregroundDeletionFinalizer),
      foregroundDeletionFinalizer,
    ];
    updateResourceGeneration(resource, deleting, job);
    await this.store.update(resource, deleting, job.metadata.resourceVersion);
  }

  private async setPodTrackingFinalizer(
    pod: KubernetesObject,
    resource: ResourceDefinition,
    enabled: boolean,
    expectedVersion?: string,
  ): Promise<KubernetesObject> {
    const name = objectName(pod);
    const namespace = objectNamespace(pod);
    if (name === undefined || namespace === undefined) return pod;
    if (enabled && (trackingFinalizer(pod) || pod.metadata.deletionTimestamp !== undefined)) return pod;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== pod.metadata.uid) return pod;
    if (expectedVersion !== undefined && current.metadata.resourceVersion !== expectedVersion) return current;
    const finalizers = Array.isArray(current.metadata.finalizers) ? current.metadata.finalizers : [];
    const nextFinalizers = enabled
      ? current.metadata.deletionTimestamp === undefined && !finalizers.includes(jobTrackingFinalizer)
        ? [...finalizers, jobTrackingFinalizer]
        : finalizers
      : finalizers.filter((finalizer) => finalizer !== jobTrackingFinalizer);
    if (isDeepStrictEqual(finalizers, nextFinalizers)) return current;
    const updated = structuredClone(current);
    if (nextFinalizers.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = nextFinalizers;
    const saved = await this.store.update(resource, updated, current.metadata.resourceVersion);
    if (!enabled && nextFinalizers.length === 0 && saved.metadata.deletionTimestamp !== undefined) {
      const deletion = await requestPodDeletion(this.store, this.deletePodRequest, resource, saved);
      const grace = numberValue(saved.metadata.deletionGracePeriodSeconds) ?? 0;
      const deletedAt = Date.parse(saved.metadata.deletionTimestamp);
      if (!deletion.handled && (grace <= 0 || Number.isFinite(deletedAt) && deletedAt <= Date.now())) {
        await this.store.delete(resource, namespace, name, saved.metadata.resourceVersion);
      }
    }
    return saved;
  }

  private async removeJobControllerFinalizer(
    namespace: string,
    name: string,
    uid: string,
    resource: ResourceDefinition,
  ): Promise<void> {
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== uid) return;
    const finalizers = Array.isArray(current.metadata.finalizers) ? current.metadata.finalizers : [];
    const remaining = finalizers.filter((finalizer) => finalizer !== jobControllerFinalizer);
    if (remaining.length === finalizers.length) return;
    const updated = structuredClone(current);
    if (remaining.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = remaining;
    const saved = await this.store.update(resource, updated, current.metadata.resourceVersion);
    if (remaining.length === 0 && saved.metadata.deletionTimestamp !== undefined) {
      await this.store.delete(resource, namespace, name, saved.metadata.resourceVersion);
    }
  }

  private async deleteActivePod(pod: KubernetesObject, resource: ResourceDefinition): Promise<void> {
    if (pod.metadata.deletionTimestamp !== undefined) return;
    const current = await this.setPodTrackingFinalizer(pod, resource, false, pod.metadata.resourceVersion);
    if (current.metadata.uid !== pod.metadata.uid || current.metadata.deletionTimestamp !== undefined ||
        terminalPhase(current) !== undefined || trackingFinalizer(current)) return;
    await this.deleteObject(current, resource);
  }

  private async deleteObject(object: KubernetesObject, resource: ResourceDefinition): Promise<boolean> {
    const deletion = await requestPodDeletion(this.store, this.deletePodRequest, resource, object);
    if (deletion.handled) return deletion.deleted;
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
        await this.store.update(resource, deleting, current.metadata.resourceVersion);
      }
      return false;
    }
    await this.store.delete(resource, namespace, name, current.metadata.resourceVersion);
    return true;
  }
}
