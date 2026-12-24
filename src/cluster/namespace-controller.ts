import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import { foregroundDeletionFinalizer, namespaceDeletionFinalizer, orphanDependentsFinalizer } from "../api/finalizers.js";
import type { NamespaceRemoteResource, NamespaceResourceClient, NamespaceResourceDiscovery } from "../api/namespace-resources.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { storageResourceKey as storageKey, storageKeyGroup, storageKeyVersion } from "../storage/resource-key.js";
import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { listCurrent } from "../storage/list-snapshot.js";
import { RetryBackoff } from "./retry-backoff.js";
import { parallelBatch } from "./slow-start-batch.js";

type DeletionPropagationPolicy = "Background" | "Foreground" | "Orphan";


function namespacedResources(resources: ResourceDefinition[]): ResourceDefinition[] {
  const result = new Map<string, ResourceDefinition>();
  for (const resource of resources) {
    if (!resource.namespaced || !resource.verbs.includes("delete")) continue;
    const key = storageKey(resource);
    const current = result.get(key);
    if (current === undefined || (resource.group === storageKeyGroup(resource) &&
      (resource.version === resource.storageVersion || resource.version === storageKeyVersion(resource)))) result.set(key, resource);
  }
  return [...result.values()].sort((left, right) => storageKey(left).localeCompare(storageKey(right)));
}

function resourceLabel(resource: { plural: string; group: string }): string {
  return resource.group === "" ? resource.plural : resource.plural + "." + resource.group;
}

type NamespaceConditionValue = {
  type: string;
  status: "True" | "False";
  reason: string;
  message: string;
};

function namespaceConditionValues(
  discoveryErrors: string[],
  parsingErrors: string[],
  deletionErrors: string[],
  remainingResources: Map<string, number>,
  remainingFinalizers: Map<string, number>,
): NamespaceConditionValue[] {
  const conditions: NamespaceConditionValue[] = [
    {
      type: "NamespaceDeletionDiscoveryFailure",
      status: discoveryErrors.length === 0 ? "False" : "True",
      reason: discoveryErrors.length === 0 ? "ResourcesDiscovered" : "DiscoveryFailed",
      message: discoveryErrors.length === 0 ? "All resources successfully discovered" : discoveryErrors.join(", "),
    },
    {
      type: "NamespaceDeletionGVParsingFailure",
      status: parsingErrors.length === 0 ? "False" : "True",
      reason: parsingErrors.length === 0 ? "ParsedGroupVersions" : "GroupVersionParsingFailed",
      message: parsingErrors.length === 0 ? "All legacy kube types successfully parsed" : parsingErrors.join(", "),
    },
    {
      type: "NamespaceDeletionContentFailure",
      status: deletionErrors.length === 0 ? "False" : "True",
      reason: deletionErrors.length === 0 ? "ContentDeleted" : "ContentDeletionFailed",
      message: deletionErrors.length === 0
        ? "All content successfully deleted, may be waiting on finalization"
        : "Failed to delete all resource types, " + deletionErrors.length + " remaining: " + deletionErrors.join(", "),
    },
  ];
  const resources = [...remainingResources.entries()]
    .filter(([, count]) => count > 0)
    .map(([resource, count]) => resource + " has " + count + " resource instances")
    .sort();
  conditions.push(resources.length === 0
    ? {
      type: "NamespaceContentRemaining",
      status: "False",
      reason: "ContentRemoved",
      message: "All content successfully removed",
    }
    : {
      type: "NamespaceContentRemaining",
      status: "True",
      reason: "SomeResourcesRemain",
      message: "Some resources are remaining: " + resources.join(", "),
    });
  const finalizers = [...remainingFinalizers.entries()]
    .filter(([, count]) => count > 0)
    .map(([finalizer, count]) => finalizer + " in " + count + " resource instances")
    .sort();
  conditions.push(finalizers.length === 0
    ? {
      type: "NamespaceFinalizersRemaining",
      status: "False",
      reason: "ContentHasNoFinalizers",
      message: "All content-preserving finalizers finished",
    }
    : {
      type: "NamespaceFinalizersRemaining",
      status: "True",
      reason: "SomeFinalizersRemain",
      message: "Some content in the namespace has finalizers remaining: " + finalizers.join(", "),
    });
  return conditions;
}

function updateNamespaceConditions(currentValue: unknown, desired: NamespaceConditionValue[], now: string): Record<string, unknown>[] {
  const conditions = Array.isArray(currentValue)
    ? currentValue.map(record).filter((value): value is Record<string, unknown> => value !== undefined)
    : [];
  for (const next of desired) {
    const index = conditions.findIndex((condition) => condition.type === next.type);
    const current = index < 0 ? undefined : conditions[index];
    if (current === undefined) {
      conditions.push({ ...next, lastTransitionTime: now });
      continue;
    }
    if (current.status === next.status && current.reason === next.reason && current.message === next.message) continue;
    conditions[index] = {
      ...current,
      ...next,
      lastTransitionTime: current.status === next.status && typeof current.lastTransitionTime === "string"
        ? current.lastTransitionTime
        : now,
    };
  }
  return conditions;
}

function collectRemainingContent(
  resource: { plural: string; group: string },
  objects: KubernetesObject[],
  remainingResources: Map<string, number>,
  remainingFinalizers: Map<string, number>,
): void {
  if (objects.length === 0) return;
  remainingResources.set(resourceLabel(resource), objects.length);
  for (const object of objects) {
    const finalizers = Array.isArray(object.metadata.finalizers)
      ? new Set(object.metadata.finalizers.filter((finalizer): finalizer is string => typeof finalizer === "string"))
      : new Set<string>();
    for (const finalizer of finalizers) {
      remainingFinalizers.set(finalizer, (remainingFinalizers.get(finalizer) ?? 0) + 1);
    }
  }
}

function hasContentFinalizers(objects: KubernetesObject[]): boolean {
  return objects.some((object) => Array.isArray(object.metadata.finalizers) && object.metadata.finalizers.length > 0);
}

function estimatePodGracePeriodMs(objects: KubernetesObject[], namespaceDeletionTimestamp: unknown): number {
  if (typeof namespaceDeletionTimestamp !== "string") return 0;
  const deletionTime = Date.parse(namespaceDeletionTimestamp);
  if (!Number.isFinite(deletionTime)) return 0;
  let estimateSeconds = 0;
  for (const object of objects) {
    const phase = record(object.status)?.phase;
    if (phase === "Succeeded" || phase === "Failed") continue;
    const gracePeriodSeconds = record(object.spec)?.terminationGracePeriodSeconds;
    if (typeof gracePeriodSeconds === "number" && Number.isSafeInteger(gracePeriodSeconds) && gracePeriodSeconds > estimateSeconds) {
      estimateSeconds = gracePeriodSeconds;
    }
  }
  const estimateMs = estimateSeconds * 1_000;
  return Date.now() - deletionTime >= estimateMs ? 0 : estimateMs;
}

// Another background deletion changes a terminating object only while it still propagates to dependents.
function deletionRequested(object: KubernetesObject): boolean {
  const finalizers = object.metadata.finalizers ?? [];
  return object.metadata.deletionTimestamp !== undefined &&
    !finalizers.includes(foregroundDeletionFinalizer) && !finalizers.includes(orphanDependentsFinalizer);
}

function hasNamespaceDeletionFinalizer(namespace: KubernetesObject): boolean {
  const spec = record(namespace.spec);
  return Array.isArray(spec?.finalizers) && spec.finalizers.includes(namespaceDeletionFinalizer);
}

export interface NamespaceControllerOptions {
  resyncIntervalMs?: number;
  deletionGracePeriodMs?: number;
  onError?: (error: unknown) => void;
  resourceClient?: NamespaceResourceClient;
}

export class NamespaceController {
  private readonly resyncIntervalMs: number;
  private readonly deletionGracePeriodMs: number;
  private readonly onError: (error: unknown) => void;
  private readonly resourceClient: NamespaceResourceClient | undefined;
  private readonly graceTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private readonly deletionObservations = new Map<string, { uid: string; deletionTimestamp: string; observedAt: number }>();
  // Content changes matter only in these namespaces. The set is replaced before each pass lists content.
  private terminating = new Set<string>();
  private readonly backoff = new RetryBackoff(500, 30_000);
  private reconcilePromise: Promise<void> | undefined;
  private reconcileDirty = false;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    private readonly deleteObject: (
      resource: ResourceDefinition,
      object: KubernetesObject,
      policy: DeletionPropagationPolicy,
    ) => Promise<void>,
    private readonly finalizeNamespace: (namespace: KubernetesObject) => Promise<void>,
    options: NamespaceControllerOptions = {},
  ) {
    this.resyncIntervalMs = options.resyncIntervalMs ?? 30_000;
    this.deletionGracePeriodMs = options.deletionGracePeriodMs ?? 0;
    this.resourceClient = options.resourceClient;
    this.onError = options.onError ?? ((error) => console.error("Namespace reconciliation failed", error));
  }

  async run(signal: AbortSignal): Promise<void> {
    const namespaces = this.registry.getByPlural("namespaces");
    if (namespaces === undefined) return;
    const resources = [namespaces, ...namespacedResources(this.registry.list())];
    const resync = setInterval(() => {
      void this.requestReconcile(signal, namespaces);
    }, this.resyncIntervalMs);
    try {
      await Promise.all(resources.map((resource) =>
        this.watchResource(resource, namespaces, signal, resource === namespaces)));
    } finally {
      clearInterval(resync);
      for (const timer of this.graceTimers.values()) clearTimeout(timer);
      this.graceTimers.clear();
    }
  }

  private async watchResource(
    resource: ResourceDefinition,
    namespaces: ResourceDefinition,
    signal: AbortSignal,
    watchesNamespaces: boolean,
  ): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: watchesNamespaces }, signal, {
      onInitial: (changes) => watchesNamespaces && changes.length > 0
        ? this.requestReconcile(signal, namespaces)
        : undefined,
      onChange: (change) => {
        const { name, namespace } = change.object.metadata;
        if (!watchesNamespaces && (namespace === undefined || !this.terminating.has(namespace))) return undefined;
        if (watchesNamespaces && change.type === "DELETED" && typeof name === "string") {
          this.clearGraceTimer(name);
          this.deletionObservations.delete(name);
        }
        return this.requestReconcile(signal, namespaces);
      },
      onReconnect: () => this.requestReconcile(signal, namespaces),
      onError: (error) => this.reportError(error),
    });
  }

  private requestReconcile(signal: AbortSignal, namespaces: ResourceDefinition): Promise<void> {
    this.reconcileDirty = true;
    if (this.reconcilePromise !== undefined) return this.reconcilePromise;
    this.reconcilePromise = (async () => {
      let retryDelayMs = 250;
      while (this.reconcileDirty && !signal.aborted) {
        this.reconcileDirty = false;
        try {
          await this.reconcile(namespaces, signal);
          retryDelayMs = 250;
        } catch (error) {
          this.reconcileDirty = true;
          this.reportError(error);
          await waitForAbort(signal, retryDelayMs);
          retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
        }
      }
    })().finally(() => {
      this.reconcilePromise = undefined;
      if (this.reconcileDirty && !signal.aborted) void this.requestReconcile(signal, namespaces);
    });
    return this.reconcilePromise;
  }

  private reportError(error: unknown): void {
    try {
      this.onError(error);
    } catch (reportingError) {
      console.error("Namespace controller error handler failed", reportingError);
    }
  }

  private async reconcile(namespaces: ResourceDefinition, signal: AbortSignal): Promise<void> {
    const resources = namespacedResources(this.registry.list());
    const pods = resources.find((resource) => resource.group === "" && resource.plural === "pods");
    const namespaceList = await this.store.list(namespaces);
    this.terminating = new Set(namespaceList.items.filter((namespace) =>
      namespace.metadata.deletionTimestamp !== undefined && hasNamespaceDeletionFinalizer(namespace))
      .map((namespace) => namespace.metadata.name ?? ""));
    let discovery: NamespaceResourceDiscovery = { resources: [], discoveryErrors: [], parsingErrors: [] };
    if (this.resourceClient !== undefined && this.terminating.size > 0) {
      try {
        discovery = await this.resourceClient.discoverNamespacedResources();
      } catch (error) {
        discovery.discoveryErrors.push("Resource discovery failed: " + errorMessage(error));
      }
    }
    for (const namespace of namespaceList.items) {
      const name = namespace.metadata.name;
      if (typeof name !== "string") continue;
      if (namespace.metadata.deletionTimestamp === undefined || !hasNamespaceDeletionFinalizer(namespace)) {
        this.clearGraceTimer(name);
        this.deletionObservations.delete(name);
        continue;
      }
      const deletionTimestamp = namespace.metadata.deletionTimestamp;
      const uid = typeof namespace.metadata.uid === "string" ? namespace.metadata.uid : "";
      let observation = this.deletionObservations.get(name);
      if (observation === undefined || observation.uid !== uid || observation.deletionTimestamp !== deletionTimestamp) {
        observation = { uid, deletionTimestamp, observedAt: Date.now() };
        this.deletionObservations.set(name, observation);
      }
      const propagationWindowRemainingMs = this.deletionGracePeriodMs - (Date.now() - observation.observedAt);
      if (propagationWindowRemainingMs > 0) {
        this.scheduleGraceReconcile(name, namespaces, signal, propagationWindowRemainingMs);
        continue;
      }
      this.clearGraceTimer(name);
      try {
        const deletionErrors = new Set<string>();
        const remainingResources = new Map<string, number>();
        const remainingFinalizers = new Map<string, number>();
        let podsRemain = false;
        let podGraceEstimateMs = 0;
        if (pods !== undefined) {
          await this.requestDeletion(pods, name, deletionErrors);
          try {
            const podItems = (await listCurrent(this.store, pods, name)).items;
            collectRemainingContent(pods, podItems, remainingResources, remainingFinalizers);
            podsRemain = podItems.length > 0;
            podGraceEstimateMs = estimatePodGracePeriodMs(podItems, namespace.metadata.deletionTimestamp);
            if (podsRemain && podGraceEstimateMs === 0 && !hasContentFinalizers(podItems)) {
              deletionErrors.add("unexpected pods remaining in namespace " + name);
            }
          } catch (error) {
            deletionErrors.add("failed to list pods in namespace " + name + ": " + errorMessage(error));
            podsRemain = true;
          }
        }

        if (!podsRemain) {
          for (const resource of resources) {
            if (resource === pods) continue;
            await this.requestDeletion(resource, name, deletionErrors);
          }
          for (const resource of discovery.resources) {
            await this.requestRemoteDeletion(resource, name, deletionErrors);
          }

          for (const resource of resources) {
            try {
              const objects = (await listCurrent(this.store, resource, name)).items;
              collectRemainingContent(resource, objects, remainingResources, remainingFinalizers);
              if (objects.length > 0 && !hasContentFinalizers(objects)) {
                deletionErrors.add("unexpected " + resourceLabel(resource) + " remaining in namespace " + name);
              }
            } catch (error) {
              deletionErrors.add("failed to list " + resourceLabel(resource) + " in namespace " + name + ": " + errorMessage(error));
            }
          }
          if (this.resourceClient !== undefined) {
            for (const resource of discovery.resources) {
              try {
                const objects = await this.resourceClient.listNamespacedResource(resource, name);
                collectRemainingContent(resource, objects, remainingResources, remainingFinalizers);
                if (objects.length > 0 && !hasContentFinalizers(objects)) {
                  deletionErrors.add("unexpected " + resourceLabel(resource) + " remaining in namespace " + name);
                }
              } catch (error) {
                deletionErrors.add("failed to list " + resourceLabel(resource) + " in namespace " + name + ": " + errorMessage(error));
              }
            }
          }
        }

        await this.updateNamespaceStatus(namespaces, namespace, namespaceConditionValues(
          discovery.discoveryErrors,
          discovery.parsingErrors,
          [...deletionErrors].sort(),
          remainingResources,
          remainingFinalizers,
        ));
        if (podsRemain && podGraceEstimateMs > 0) {
          this.scheduleGraceReconcile(name, namespaces, signal, podGraceEstimateMs);
        }
        if (!podsRemain && remainingResources.size === 0 && deletionErrors.size === 0 &&
            discovery.discoveryErrors.length === 0 && discovery.parsingErrors.length === 0) {
          await this.finalizeNamespace(namespace);
          this.backoff.forget(uid);
        } else {
          // Custom resources and content that another component finalizes may change without an event here.
          this.scheduleGraceReconcile(name, namespaces, signal, this.backoff.next(uid));
        }
      } catch (error) {
        this.reportError(error);
        this.scheduleGraceReconcile(name, namespaces, signal, this.backoff.next(uid));
      }
    }
  }

  private scheduleGraceReconcile(
    namespace: string,
    resource: ResourceDefinition,
    signal: AbortSignal,
    delayMs: number,
  ): void {
    if (this.graceTimers.has(namespace) || signal.aborted) return;
    const timer = setTimeout(() => {
      this.graceTimers.delete(namespace);
      void this.requestReconcile(signal, resource);
    }, Math.max(0, delayMs));
    timer.unref();
    this.graceTimers.set(namespace, timer);
  }

  private clearGraceTimer(namespace: string): void {
    const timer = this.graceTimers.get(namespace);
    if (timer === undefined) return;
    clearTimeout(timer);
    this.graceTimers.delete(namespace);
  }

  private async requestDeletion(resource: ResourceDefinition, namespace: string, errors: Set<string>): Promise<void> {
    let objects: KubernetesObject[];
    try {
      objects = (await listCurrent(this.store, resource, namespace)).items;
    } catch (error) {
      errors.add("failed to list " + resource.plural + " in namespace " + namespace + ": " + errorMessage(error));
      return;
    }
    const pending = objects.filter((object) => typeof object.metadata.name === "string" && !deletionRequested(object));
    await parallelBatch(pending.length, async (index) => {
      const object = pending[index]!;
      try {
        await this.deleteObject(resource, object, "Background");
      } catch (error) {
        if (error instanceof ApiError && error.reason === "NotFound") return;
        errors.add("failed to delete " + resourceLabel(resource) + " " + namespace + "/" + String(object.metadata.name) + ": " +
          errorMessage(error));
      }
    });
  }

  private async requestRemoteDeletion(resource: NamespaceRemoteResource, namespace: string, errors: Set<string>): Promise<void> {
    if (this.resourceClient === undefined) return;
    try {
      if (await this.resourceClient.deleteNamespacedCollection(resource, namespace)) return;
      const objects = await this.resourceClient.listNamespacedResource(resource, namespace);
      for (const object of objects) {
        try {
          await this.resourceClient.deleteNamespacedResource(resource, namespace, object);
        } catch (error) {
          errors.add("failed to delete " + resourceLabel(resource) + " " + namespace + "/" +
            String(object.metadata.name) + ": " + errorMessage(error));
        }
      }
    } catch (error) {
      errors.add("failed to delete " + resourceLabel(resource) + " in namespace " + namespace + ": " + errorMessage(error));
    }
  }

  private async updateNamespaceStatus(
    resource: ResourceDefinition,
    candidate: KubernetesObject,
    desiredConditions: NamespaceConditionValue[],
  ): Promise<void> {
    const name = candidate.metadata.name;
    const uid = candidate.metadata.uid;
    if (typeof name !== "string" || typeof uid !== "string") return;
    for (let attempt = 0; attempt < 5; attempt++) {
      const current = await this.store.get(resource, undefined, name);
      if (
        current === undefined ||
        current.metadata.uid !== uid ||
        current.metadata.deletionTimestamp === undefined ||
        !hasNamespaceDeletionFinalizer(current)
      ) return;
      const currentStatus = record(current.status) ?? {};
      const nextStatus = {
        ...currentStatus,
        phase: "Terminating",
        conditions: updateNamespaceConditions(currentStatus.conditions, desiredConditions, new Date().toISOString()),
      };
      if (isDeepStrictEqual(currentStatus, nextStatus)) return;
      const updated = structuredClone(current);
      updated.status = nextStatus;
      try {
        await this.store.update(resource, updated, current.metadata.resourceVersion);
        return;
      } catch (error) {
        if (!(error instanceof ApiError) || error.reason !== "Conflict" || attempt === 4) throw error;
      }
    }
  }
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
