import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";
import { ControllerObjectIndex, isOwnerKind } from "./controller-object-index.js";
import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import { parseCronSchedule, nextCronOccurrence, previousCronOccurrence, validateTimeZone, type CronSchedule } from "../api/cron-schedule.js";
import { normalizeObject, type ResourceDefinition, type ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";

type RecordValue = Record<string, unknown>;

interface CronJobContext {
  object: KubernetesObject;
  name: string;
  namespace: string;
  uid: string;
  schedule: string;
  parsedSchedule: CronSchedule;
  timeZone: string;
  concurrencyPolicy: "Allow" | "Forbid" | "Replace";
  suspend: boolean;
  startingDeadlineSeconds?: number;
  successfulJobsHistoryLimit: number;
  failedJobsHistoryLimit: number;
  jobTemplate: RecordValue;
  jobSpec: RecordValue;
}

interface DueSchedule {
  scheduledTime?: number;
  // The first run in the future, which differs from scheduledTime when a run is due or was missed.
  nextTime?: number;
  blocked: boolean;
}

interface ScheduleCacheEntry extends DueSchedule {
  signature: string;
  checkedMinute: number;
}

interface CronJobPassCache {
  schedules: Map<string, CronSchedule>;
  timeZones: Set<string>;
  defaultTimeZone?: string;
}

const cronJobPassCacheLimit = 128;

const cronJobFinalizer = "batch.kubernetes.io/cronjob-controller-cleanup";
const scheduledTimestampAnnotation = "batch.kubernetes.io/cronjob-scheduled-timestamp";


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function integerValue(value: unknown): number | undefined {
  return typeof value === "number" && Number.isSafeInteger(value) ? value : undefined;
}

function objectName(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.name);
}

function objectNamespace(object: KubernetesObject): string | undefined {
  return stringValue(object.metadata.namespace);
}

function controllerReference(object: KubernetesObject): OwnerReference | undefined {
  const refs = object.metadata.ownerReferences;
  if (!Array.isArray(refs)) return undefined;
  return refs.find((reference) => record(reference)?.controller === true) as OwnerReference | undefined;
}

function ownedByCronJob(job: KubernetesObject, context: CronJobContext): boolean {
  const owner = controllerReference(job);
  return isOwnerKind(owner, "batch", "CronJob") && owner.name === context.name && owner.uid === context.uid;
}

function cronJobReference(context: CronJobContext): OwnerReference {
  return {
    apiVersion: "batch/v1",
    kind: "CronJob",
    name: context.name,
    uid: context.uid,
    controller: true,
    blockOwnerDeletion: true,
  };
}

function terminalJobCondition(job: KubernetesObject): "Complete" | "Failed" | undefined {
  const conditions = record(job.status)?.conditions;
  if (!Array.isArray(conditions)) return undefined;
  for (const raw of conditions) {
    const condition = record(raw);
    if (condition?.status === "True" && (condition.type === "Complete" || condition.type === "Failed")) {
      return condition.type;
    }
  }
  return undefined;
}

function finishedTime(job: KubernetesObject): number {
  const status = record(job.status) ?? {};
  const conditions = Array.isArray(status.conditions) ? status.conditions.map(record) : [];
  const timestamp = stringValue(status.completionTime) ?? stringValue(
    conditions.find((condition) => condition?.type === "Complete" || condition?.type === "Failed")?.lastTransitionTime,
  ) ?? stringValue(job.metadata.creationTimestamp);
  const parsed = timestamp === undefined ? Number.NaN : Date.parse(timestamp);
  return Number.isFinite(parsed) ? parsed : 0;
}

// Upstream byJobStartTime: earlier status.startTime first, Jobs without one last, ties by name.
function compareJobStartTime(left: KubernetesObject, right: KubernetesObject): number {
  const startTime = (job: KubernetesObject): number => {
    const parsed = Date.parse(stringValue(record(job.status)?.startTime) ?? "");
    return Number.isFinite(parsed) ? parsed : Number.POSITIVE_INFINITY;
  };
  return startTime(left) - startTime(right) ||
    Buffer.compare(Buffer.from(String(left.metadata.name)), Buffer.from(String(right.metadata.name)));
}

function cronJobContext(object: KubernetesObject, cache: CronJobPassCache): CronJobContext {
  const name = objectName(object);
  const namespace = objectNamespace(object);
  const uid = stringValue(object.metadata.uid);
  const spec = record(object.spec);
  const schedule = stringValue(spec?.schedule);
  const jobTemplate = record(spec?.jobTemplate);
  const jobSpec = record(jobTemplate?.spec);
  if (name === undefined || namespace === undefined || uid === undefined || spec === undefined || schedule === undefined || jobTemplate === undefined || jobSpec === undefined) {
    throw new Error("CronJob must have a name, namespace, UID, schedule, and Job template");
  }
  const timeZone = stringValue(spec.timeZone) ?? (cache.defaultTimeZone ??= Intl.DateTimeFormat().resolvedOptions().timeZone);
  if (!cache.timeZones.has(timeZone)) {
    if (!validateTimeZone(timeZone)) throw new Error("CronJob has an invalid time zone " + timeZone);
    if (cache.timeZones.size < cronJobPassCacheLimit) cache.timeZones.add(timeZone);
  }
  const concurrencyPolicy = stringValue(spec.concurrencyPolicy) ?? "Allow";
  if (concurrencyPolicy !== "Allow" && concurrencyPolicy !== "Forbid" && concurrencyPolicy !== "Replace") {
    throw new Error("CronJob concurrencyPolicy must be Allow, Forbid, or Replace");
  }
  let parsedSchedule = cache.schedules.get(schedule);
  if (parsedSchedule === undefined) {
    parsedSchedule = parseCronSchedule(schedule);
    if (cache.schedules.size < cronJobPassCacheLimit) cache.schedules.set(schedule, parsedSchedule);
  }
  return {
    object,
    name,
    namespace,
    uid,
    schedule,
    parsedSchedule,
    timeZone,
    concurrencyPolicy,
    suspend: spec.suspend === true,
    startingDeadlineSeconds: integerValue(spec.startingDeadlineSeconds),
    successfulJobsHistoryLimit: integerValue(spec.successfulJobsHistoryLimit) ?? 3,
    failedJobsHistoryLimit: integerValue(spec.failedJobsHistoryLimit) ?? 1,
    jobTemplate,
    jobSpec,
  };
}

function referenceFor(job: KubernetesObject): RecordValue | undefined {
  const name = objectName(job);
  const namespace = objectNamespace(job);
  const uid = stringValue(job.metadata.uid);
  if (name === undefined || namespace === undefined || uid === undefined) return undefined;
  return { apiVersion: "batch/v1", kind: "Job", name, namespace, uid };
}

function activeJobs(jobs: KubernetesObject[]): KubernetesObject[] {
  return jobs.filter((job) => terminalJobCondition(job) === undefined);
}

function jobObjectLabels(value: unknown): Record<string, string> {
  const source = record(value);
  if (source === undefined) return {};
  return Object.fromEntries(Object.entries(source).filter((entry): entry is [string, string] => typeof entry[1] === "string"));
}

function formatRfc3339InTimeZone(timestamp: number, timeZone: string): string {
  const parts = new Map(new Intl.DateTimeFormat("en-US", {
    timeZone,
    calendar: "gregory",
    numberingSystem: "latn",
    hourCycle: "h23",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    timeZoneName: "longOffset",
  }).formatToParts(timestamp).map((part) => [part.type, part.value]));
  // Go's RFC3339 layout writes Z for a zero offset and drops the seconds of historical offsets.
  const offsetMatch = /^GMT([+-])(\d{2}):(\d{2})(?::\d{2})?$/.exec(parts.get("timeZoneName") ?? "GMT");
  const zone = offsetMatch === null || offsetMatch[2]! + offsetMatch[3]! === "0000" ? "Z" :
    offsetMatch[1]! + offsetMatch[2]! + ":" + offsetMatch[3]!;
  return `${parts.get("year")}-${parts.get("month")}-${parts.get("day")}T${parts.get("hour")}:${parts.get("minute")}:${parts.get("second")}${zone}`;
}

export interface CronJobControllerOptions {
  onError?: (error: unknown) => void;
  resyncIntervalMs?: number;
}

export class CronJobController {
  private readonly onError: (error: unknown) => void;
  private readonly objects: ObjectReconciler;
  private readonly resyncIntervalMs: number;
  private readonly scheduleCache = new Map<string, ScheduleCacheEntry>();

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: CronJobControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("CronJob reconciliation failed", error));
    this.objects = new ObjectReconciler((error) => this.onError(error));
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
  }

  async run(signal: AbortSignal): Promise<void> {
    const cronJobs = this.registry.getByPlural("cronjobs", "batch", "v1");
    const jobs = this.registry.getByPlural("jobs", "batch", "v1");
    if (cronJobs === undefined || jobs === undefined) return;
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcile(cronJobs, jobs, namespace), this.onError);
    this.objects.queue = queue;
    const resync = setInterval(() => void queue.request(), this.resyncIntervalMs);
    try {
      const watchers = [cronJobs, jobs].map((resource) => this.watchResource(resource, queue, signal));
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

  private async reconcile(cronJobResource: ResourceDefinition, jobResource: ResourceDefinition, namespace?: string): Promise<void> {
    const [cronJobSnapshot, jobSnapshot] = await Promise.all([
      this.store.list(cronJobResource, namespace), this.store.list(jobResource, namespace),
    ]);
    const cronJobs = cronJobSnapshot.items.filter((cronJob) => typeof cronJob.metadata.uid === "string");
    if (namespace === undefined && this.scheduleCache.size > 0) {
      const live = new Set(cronJobs.map((cronJob) => (objectNamespace(cronJob) ?? "") + "/" + String(cronJob.metadata.uid)));
      for (const key of this.scheduleCache.keys()) if (!live.has(key)) this.scheduleCache.delete(key);
    }
    const cache: CronJobPassCache = { schedules: new Map(), timeZones: new Set() };
    const jobs = cronJobs.length >= 4 ? new ControllerObjectIndex(jobSnapshot.items, { owner: { apiGroup: "batch", kind: "CronJob" }, includeOrphans: false }) : undefined;
    await this.objects.each(cronJobs, (cronJob) => cronJob,
      (listed) => this.reconcileCronJob(listed, jobSnapshot.items, cronJobResource, jobResource, cache, jobs));
  }

  private async reconcileCronJob(
    listed: KubernetesObject,
    allJobs: KubernetesObject[],
    cronJobResource: ResourceDefinition,
    jobResource: ResourceDefinition,
    cache: CronJobPassCache,
    jobs?: ControllerObjectIndex,
  ): Promise<void> {
    const name = objectName(listed);
    const namespace = objectNamespace(listed);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(cronJobResource, namespace, name);
    if (current === undefined || current.metadata.uid !== listed.metadata.uid) return;
    if (current.metadata.deletionTimestamp !== undefined) {
      await this.removeCronJobControllerFinalizer(namespace, name, String(current.metadata.uid), cronJobResource);
      this.scheduleCache.delete(namespace + "/" + String(current.metadata.uid));
      return;
    }
    const context = cronJobContext(current, cache);
    const cacheKey = namespace + "/" + context.uid;
    let children = (jobs?.owned(namespace, context.uid) ?? allJobs)
      .filter((job) => objectNamespace(job) === namespace && ownedByCronJob(job, context));
    const active = activeJobs(children);
    const lastSuccessfulTime = children
      .filter((job) => terminalJobCondition(job) === "Complete")
      .map(finishedTime)
      .filter((value) => value > 0)
      .sort((left, right) => right - left)[0];
    await this.updateStatus(current, active, lastSuccessfulTime, undefined, cronJobResource);

    // Persist the completion time before pruning the last successful Job.
    children = await this.pruneHistory(context, children, jobResource);
    if (context.suspend) return;
    const now = Date.now();
    const due = this.scheduledTime(context, now);
    if (due?.nextTime !== undefined) this.objects.queue?.requestAfter(namespace, due.nextTime - now);
    if (due === undefined || due.blocked || due.scheduledTime === undefined || due.scheduledTime > Date.now()) return;
    const scheduledTime = due.scheduledTime;
    if (context.startingDeadlineSeconds !== undefined &&
        scheduledTime + context.startingDeadlineSeconds * 1000 < Date.now()) return;

    const currentActive = activeJobs(children);
    if (context.concurrencyPolicy === "Forbid" && currentActive.length > 0) return;
    const replaced = new Set<string>();
    if (context.concurrencyPolicy === "Replace") {
      for (const job of currentActive) {
        await this.deleteObject(job, jobResource);
        if (typeof job.metadata.uid === "string") replaced.add(job.metadata.uid);
      }
    }

    const created = await this.createJob(context, scheduledTime, jobResource);
    if (created === undefined) return;
    const nextChildren = children.filter((job) => job.metadata.uid !== created.metadata.uid && !replaced.has(String(job.metadata.uid)));
    nextChildren.push(created);
    await this.updateStatus(current, activeJobs(nextChildren), lastSuccessfulTime, scheduledTime, cronJobResource);
    this.scheduleCache.delete(cacheKey);
  }

  private scheduledTime(context: CronJobContext, now: number): DueSchedule | undefined {
    const status = record(context.object.status) ?? {};
    const lastScheduleTime = stringValue(status.lastScheduleTime);
    const creationTime = stringValue(context.object.metadata.creationTimestamp);
    const baseline = Date.parse(lastScheduleTime ?? creationTime ?? new Date(now).toISOString());
    let after = Number.isFinite(baseline) ? baseline : now;
    if (context.startingDeadlineSeconds !== undefined) {
      after = Math.max(after, now - context.startingDeadlineSeconds * 1000);
    }
    const signature = JSON.stringify([
      context.schedule,
      context.timeZone,
      context.startingDeadlineSeconds,
      context.concurrencyPolicy,
      lastScheduleTime,
      creationTime,
    ]);
    const cacheKey = context.namespace + "/" + context.uid;
    const cached = this.scheduleCache.get(cacheKey);
    const minute = Math.floor(now / 60_000);
    if (cached?.signature === signature) {
      if (cached.blocked) return { blocked: true };
      if (cached.scheduledTime !== undefined && (cached.scheduledTime > now || cached.checkedMinute === minute)) return cached;
    }

    let cursor = after;
    let next = nextCronOccurrence(context.parsedSchedule, cursor, context.timeZone);
    if (next === undefined) {
      this.scheduleCache.set(cacheKey, { signature, checkedMinute: minute, blocked: true });
      return { blocked: true };
    }
    let latest: number | undefined;
    let missed = 0;
    while (next <= now) {
      missed += 1;
      if (missed > 100) {
        const mostRecent = previousCronOccurrence(context.parsedSchedule, now, context.timeZone, after) ?? latest;
        if (mostRecent === undefined || mostRecent <= after) {
          this.scheduleCache.set(cacheKey, { signature, checkedMinute: minute, blocked: true });
          return { blocked: true };
        }
        latest = mostRecent;
        next = nextCronOccurrence(context.parsedSchedule, now, context.timeZone);
        break;
      }
      latest = next;
      cursor = next;
      next = nextCronOccurrence(context.parsedSchedule, cursor, context.timeZone);
      if (next === undefined) break;
    }
    const scheduledTime = latest ?? next;
    if (scheduledTime === undefined) return undefined;
    const entry = { signature, scheduledTime, nextTime: next, checkedMinute: minute, blocked: false };
    this.scheduleCache.set(cacheKey, entry);
    return entry;
  }

  private async createJob(
    context: CronJobContext,
    scheduledTime: number,
    resource: ResourceDefinition,
  ): Promise<KubernetesObject | undefined> {
    // Upstream formats the annotation in spec.timeZone, which time.LoadLocation reads as UTC when unset.
    const scheduledAt = formatRfc3339InTimeZone(scheduledTime, stringValue(record(context.object.spec)?.timeZone) ?? "UTC");
    const timestamp = Math.floor(scheduledTime / 60_000).toString();
    const suffix = "-" + timestamp;
    const name = context.name + suffix;
    const existing = await this.store.get(resource, context.namespace, name);
    if (existing !== undefined) {
      const owner = controllerReference(existing);
      return isOwnerKind(owner, "batch", "CronJob") && owner.uid === context.uid ? existing : undefined;
    }

    const templateMetadata = record(context.jobTemplate.metadata) ?? {};
    const annotations = jobObjectLabels(templateMetadata.annotations);
    annotations[scheduledTimestampAnnotation] = scheduledAt;
    const job: KubernetesObject = {
      apiVersion: resource.apiVersion,
      kind: "Job",
      metadata: {
        name,
        namespace: context.namespace,
        labels: jobObjectLabels(templateMetadata.labels),
        annotations,
        ownerReferences: [cronJobReference(context)],
      },
      spec: structuredClone(context.jobSpec),
    };
    const normalized = normalizeObject(job, resource, context.namespace);
    return this.store.create(resource, normalized);
  }

  private async pruneHistory(
    context: CronJobContext,
    jobs: KubernetesObject[],
    resource: ResourceDefinition,
  ): Promise<KubernetesObject[]> {
    let retained = [...jobs];
    for (const [terminal, limit] of [
      ["Complete", context.successfulJobsHistoryLimit],
      ["Failed", context.failedJobsHistoryLimit],
    ] as const) {
      const completed = retained.filter((job) => terminalJobCondition(job) === terminal).sort(compareJobStartTime);
      for (const job of completed.slice(0, Math.max(0, completed.length - limit))) {
        await this.deleteObject(job, resource);
        retained = retained.filter((item) => item.metadata.uid !== job.metadata.uid);
      }
    }
    return retained;
  }

  private async updateStatus(
    cronJob: KubernetesObject,
    active: KubernetesObject[],
    lastSuccessfulTime: number | undefined,
    lastScheduleTime: number | undefined,
    resource: ResourceDefinition,
  ): Promise<KubernetesObject | undefined> {
    const namespace = objectNamespace(cronJob);
    const name = objectName(cronJob);
    if (namespace === undefined || name === undefined) return undefined;
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== cronJob.metadata.uid) return undefined;
    const previous = record(current.status) ?? {};
    const activeReferences = active.map(referenceFor).filter((value): value is RecordValue => value !== undefined)
      .sort((left, right) => String(left.name).localeCompare(String(right.name)));
    const status: RecordValue = { ...structuredClone(previous), active: activeReferences };
    if (lastSuccessfulTime !== undefined) {
      const previousTime = Date.parse(stringValue(previous.lastSuccessfulTime) ?? "");
      if (!Number.isFinite(previousTime) || lastSuccessfulTime > previousTime) status.lastSuccessfulTime = new Date(lastSuccessfulTime).toISOString();
    }
    if (lastScheduleTime !== undefined) status.lastScheduleTime = new Date(lastScheduleTime).toISOString();
    if (isDeepStrictEqual(current.status ?? {}, status)) return current;
    const updated = structuredClone(current);
    updated.status = status;
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async removeCronJobControllerFinalizer(
    namespace: string,
    name: string,
    uid: string,
    resource: ResourceDefinition,
  ): Promise<void> {
    const current = await this.store.get(resource, namespace, name);
    if (current === undefined || current.metadata.uid !== uid) return;
    const finalizers = Array.isArray(current.metadata.finalizers) ? current.metadata.finalizers : [];
    const remaining = finalizers.filter((finalizer) => finalizer !== cronJobFinalizer);
    if (remaining.length === finalizers.length) return;
    const updated = structuredClone(current);
    if (remaining.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = remaining;
    const saved = await this.store.update(resource, updated, current.metadata.resourceVersion);
    if (remaining.length === 0 && saved.metadata.deletionTimestamp !== undefined) {
      await this.store.delete(resource, namespace, name, saved.metadata.resourceVersion);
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
        await this.store.update(resource, deleting, current.metadata.resourceVersion);
      }
      return false;
    }
    await this.store.delete(resource, namespace, name, current.metadata.resourceVersion);
    return true;
  }
}
