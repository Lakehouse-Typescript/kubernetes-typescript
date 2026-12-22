import type { ServiceAccountAdmission } from "./service-account-admission.js";
import type { ResourceDefinition } from "../api/resources.js";
import { ApiError, namespaceTerminating, notFound } from "../api/errors.js";
import { addVolumeProtectionFinalizer } from "../api/finalizers.js";
import { initializePersistentVolumeStatus } from "../api/persistent-volume-status.js";
import { defaultWorkloadPodSpec, initializePodStatus } from "../api/pod-defaults.js";
import { defaultPodLevelResources, fixedPodLevelDefaults, podLevelDefaultsEnabled } from "../api/pod-level-defaults.js";
import type { PodQosOptions } from "../api/pod-qos.js";
import type { KubernetesObject } from "../api/types.js";
import { initializeResourceGeneration, updateResourceGeneration } from "../api/resource-generation.js";
import { initializeApiServiceStatus } from "../api/api-service-status.js";
import type {
  ObjectStore,
  StoreGetOptions,
  StoreList,
  StoreListOptions,
  StoreListPage,
  StoreListPageOptions,
  StoreListProjection,
  StoreTransactionOperation,
  StoreUpdateOptions,
  WatchOptions,
  WatchSubscription,
} from "../storage/object-store.js";
import { ResourceQuotaController, type ResourceQuotaMutation } from "./resource-quota-controller.js";
import { LimitRangeAdmission } from "./limit-range-admission.js";
import { PriorityAdmission } from "./priority-admission.js";
import { RuntimeClassAdmission } from "./runtime-class-admission.js";
import type { DefaultIngressClassAdmission } from "./default-ingress-class-admission.js";
import { addDefaultTolerations } from "./default-tolerations.js";
import type { PodSecurityAdmission } from "./pod-security-admission.js";
import { isDeepStrictEqual } from "node:util";
import { randomUUID } from "node:crypto";
import { clonePlainObject } from "../util/clone.js";

const maxQuotaReservationAttempts = 5;

function initializeCreatedMetadata(resource: ResourceDefinition, object: KubernetesObject): void {
  object.metadata.uid ??= randomUUID();
  object.metadata.creationTimestamp ??= new Date().toISOString();
  initializeResourceGeneration(resource, object);
  initializeApiServiceStatus(resource, object);
  if (resource.group === "" && resource.kind === "PersistentVolume") initializePersistentVolumeStatus(object);
}

function defaultCreatedPod(resource: ResourceDefinition, object: KubernetesObject, qosOptions: PodQosOptions): void {
  if (resource.group !== "" || resource.kind !== "Pod" || resource.customResourceDefinition !== undefined) return;
  defaultWorkloadPodSpec(object, resource.schemaVersion ?? "1.37", resource.h2cContainerProbe === true, resource.imageVolume !== false);
  if (podLevelDefaultsEnabled(resource)) defaultPodLevelResources(object, fixedPodLevelDefaults(resource));
  initializePodStatus(object, qosOptions);
}

function storedObjectKey(resource: ResourceDefinition, object: KubernetesObject): string {
  const version = resource.storageVersion ?? resource.version;
  const namespace = resource.namespaced ? object.metadata.namespace ?? "" : "";
  return [resource.group, version, resource.plural, namespace, object.metadata.name ?? ""].join("\u0000");
}

export class AdmissionEnforcingObjectStore implements ObjectStore {
  constructor(
    private readonly inner: ObjectStore,
    private readonly resourceQuotaController: ResourceQuotaController,
    private readonly limitRangeAdmission: LimitRangeAdmission,
    private readonly priorityAdmission: PriorityAdmission,
    private readonly runtimeClassAdmission: RuntimeClassAdmission,
    private readonly podSecurityAdmission?: PodSecurityAdmission,
    private readonly serviceAccountAdmission?: ServiceAccountAdmission,
    private readonly namespaceResource?: ResourceDefinition,
    private readonly podQosOptions: PodQosOptions = {},
    private readonly defaultIngressClassAdmission?: DefaultIngressClassAdmission,
  ) {}

  private async validateNamespaceCreate(resource: ResourceDefinition, object: KubernetesObject): Promise<void> {
    if (!resource.namespaced || this.namespaceResource === undefined) return;
    const name = object.metadata.namespace;
    if (typeof name !== "string" || name === "") throw new ApiError("Invalid", "metadata.namespace is required");
    const namespace = await this.inner.get(this.namespaceResource, undefined, name);
    if (namespace === undefined) throw notFound("Namespace", name);
    if (namespace.metadata.deletionTimestamp !== undefined || namespace.status?.phase === "Terminating") {
      throw namespaceTerminating(name);
    }
  }

  async initialize(): Promise<void> {
    await this.inner.initialize?.();
  }

  async close(): Promise<void> {
    await this.inner.close?.();
  }

  currentRevision(signal?: AbortSignal): Promise<string> {
    return this.inner.currentRevision(signal);
  }

  get(resource: ResourceDefinition, namespace: string | undefined, name: string, options?: StoreGetOptions): Promise<KubernetesObject | undefined> {
    return this.inner.get(resource, namespace, name, options);
  }

  list(resource: ResourceDefinition, namespace?: string, projection?: StoreListProjection, options?: StoreListOptions): Promise<StoreList> {
    return this.inner.list(resource, namespace, projection, options);
  }

  listAtRevision(resource: ResourceDefinition, namespace: string | undefined, revision: string, options?: StoreListOptions): Promise<StoreList> {
    return this.inner.listAtRevision(resource, namespace, revision, options);
  }

  listPage(resource: ResourceDefinition, namespace: string | undefined, options: StoreListPageOptions): Promise<StoreListPage> {
    return this.inner.listPage(resource, namespace, options);
  }

  async count(resource: ResourceDefinition): Promise<number> {
    const count = this.inner.count;
    if (count === undefined) throw new Error("object store does not provide inexpensive resource counts");
    return count.call(this.inner, resource);
  }

  async estimatedAverageObjectSize(resource: ResourceDefinition): Promise<number> {
    return await this.inner.estimatedAverageObjectSize?.(resource) ?? 0;
  }

  async create(
    resource: ResourceDefinition, object: KubernetesObject, options?: { ingressClassAdmissionApplied?: boolean },
  ): Promise<KubernetesObject> {
    const namespace = resource.namespaced ? object.metadata.namespace : undefined;
    return this.resourceQuotaController.withNamespaceLock(namespace, async () => {
      await this.validateNamespaceCreate(resource, object);
      const prepared = clonePlainObject(object);
      initializeCreatedMetadata(resource, prepared);
      if (resource.group === "") addVolumeProtectionFinalizer(resource.kind, prepared.metadata);
      if (!options?.ingressClassAdmissionApplied) await this.defaultIngressClassAdmission?.mutateForCreate(resource, prepared);
      await this.serviceAccountAdmission?.mutateForCreate(resource, prepared);
      await this.runtimeClassAdmission.mutateForCreate(resource, prepared);
      addDefaultTolerations(resource, prepared);
      await this.limitRangeAdmission.mutateForCreate(resource, prepared);
      await this.priorityAdmission.mutateForCreate(resource, prepared);
      defaultCreatedPod(resource, prepared, this.podQosOptions);
      await this.serviceAccountAdmission?.validateCreate(resource, prepared);
      await this.runtimeClassAdmission.validateWrite(resource, prepared, undefined, "create");
      await this.limitRangeAdmission.validateWrite(resource, prepared, undefined, "create");
      await this.priorityAdmission.validateWrite(resource, prepared, undefined, "create");
      await this.podSecurityAdmission?.admit(resource, prepared);
      return (await this.transactWithQuotaReservations(
        [{ type: "create", resource, object: prepared }],
        [{ operation: "create", resource, object: prepared }],
      ))[0]!;
    });
  }

  async update(
    resource: ResourceDefinition,
    object: KubernetesObject,
    expectedResourceVersion?: string,
    options?: StoreUpdateOptions,
  ): Promise<KubernetesObject> {
    const namespace = resource.namespaced ? object.metadata.namespace : undefined;
    return this.resourceQuotaController.withNamespaceLock(namespace, async () => {
      const prepared = clonePlainObject(object);
      const name = prepared.metadata.name;
      const current = typeof name === "string"
        ? await this.inner.get(resource, namespace, name)
        : undefined;
      if (current === undefined) return this.inner.update(resource, prepared, expectedResourceVersion);
      const preservesGeneration = options?.subresource === "status" ||
        resource.group === "" && resource.kind === "Pod" && options?.subresource === "binding";
      updateResourceGeneration(resource, prepared, current, preservesGeneration);
      if (!isDeepStrictEqual(current.spec, prepared.spec)) addDefaultTolerations(resource, prepared);
      this.priorityAdmission.mutateForUpdate(resource, prepared, current);
      await this.runtimeClassAdmission.validateWrite(resource, prepared, current, "update");
      await this.priorityAdmission.validateWrite(resource, prepared, current, "update");
      await this.podSecurityAdmission?.admit(resource, prepared, current);
      if (resource.kind !== "PersistentVolumeClaim" || !isDeepStrictEqual(current.spec, prepared.spec)) {
        await this.limitRangeAdmission.validateWrite(resource, prepared, current, "update");
      }
      const expected = expectedResourceVersion ?? current.metadata.resourceVersion ?? "";
      return (await this.transactWithQuotaReservations(
        [{ type: "update", resource, object: prepared, expectedResourceVersion: expected }],
        [{
          operation: "update",
          resource,
          object: prepared,
          previous: current,
          ...(options?.subresource === undefined ? {} : { subresource: options.subresource }),
        }],
      ))[0]!;
    });
  }

  delete(
    resource: ResourceDefinition,
    namespace: string | undefined,
    name: string,
    expectedResourceVersion?: string,
  ): Promise<KubernetesObject> {
    return this.resourceQuotaController.withNamespaceLock(namespace, async () => {
      const previous = await this.inner.get(resource, namespace, name);
      if (previous === undefined) return this.inner.delete(resource, namespace, name, expectedResourceVersion);
      const expected = expectedResourceVersion ?? previous.metadata.resourceVersion;
      if (expected === undefined || expected === "") {
        throw new ApiError("Conflict", "cannot reserve ResourceQuota usage for delete without a resourceVersion", {
          name,
          kind: resource.kind,
        });
      }
      const deleteOperation: StoreTransactionOperation = {
        type: "delete",
        resource,
        object: previous,
        expectedResourceVersion: expected,
      };
      const [deleted] = await this.transactWithQuotaReservations(
        [deleteOperation],
        [{ operation: "delete", resource, object: previous, previous }],
      );
      if (deleted === undefined) throw new Error("quota-aware delete transaction returned no deleted object");
      return deleted;
    });
  }

  async transact(operations: StoreTransactionOperation[]): Promise<KubernetesObject[]> {
    const preparedOperations = operations.map((operation): StoreTransactionOperation => ({
      ...operation,
      object: clonePlainObject(operation.object),
    }));
    const namespaces = [...new Set(preparedOperations.flatMap((operation) => {
      const namespace = operation.resource.namespaced ? operation.object.metadata.namespace : undefined;
      return typeof namespace === "string" && namespace !== "" ? [namespace] : [];
    }))].sort();
    return this.withNamespaceLocks(namespaces, 0, async () => {
      const mutations: ResourceQuotaMutation[] = [];
      for (const operation of preparedOperations) {
        if (operation.type === "create") {
          await this.validateNamespaceCreate(operation.resource, operation.object);
          initializeCreatedMetadata(operation.resource, operation.object);
          if (operation.resource.group === "") addVolumeProtectionFinalizer(operation.resource.kind, operation.object.metadata);
          await this.defaultIngressClassAdmission?.mutateForCreate(operation.resource, operation.object);
          await this.serviceAccountAdmission?.mutateForCreate(operation.resource, operation.object);
          await this.runtimeClassAdmission.mutateForCreate(operation.resource, operation.object);
          addDefaultTolerations(operation.resource, operation.object);
          await this.limitRangeAdmission.mutateForCreate(operation.resource, operation.object);
          await this.priorityAdmission.mutateForCreate(operation.resource, operation.object);
          defaultCreatedPod(operation.resource, operation.object, this.podQosOptions);
          await this.serviceAccountAdmission?.validateCreate(operation.resource, operation.object);
          await this.runtimeClassAdmission.validateWrite(operation.resource, operation.object, undefined, "create");
          await this.limitRangeAdmission.validateWrite(operation.resource, operation.object, undefined, "create");
          await this.priorityAdmission.validateWrite(operation.resource, operation.object, undefined, "create");
          await this.podSecurityAdmission?.admit(operation.resource, operation.object);
          mutations.push({ operation: "create", resource: operation.resource, object: operation.object });
          continue;
        }
        const namespace = operation.resource.namespaced ? operation.object.metadata.namespace : undefined;
        const name = operation.object.metadata.name;
        const previous = typeof name === "string"
          ? await this.inner.get(operation.resource, namespace, name)
          : undefined;
        if (previous === undefined) continue;
        if (operation.type === "update") {
          updateResourceGeneration(operation.resource, operation.object, previous);
          if (!isDeepStrictEqual(previous.spec, operation.object.spec)) addDefaultTolerations(operation.resource, operation.object);
          this.priorityAdmission.mutateForUpdate(operation.resource, operation.object, previous);
          await this.runtimeClassAdmission.validateWrite(operation.resource, operation.object, previous, "update");
          await this.priorityAdmission.validateWrite(operation.resource, operation.object, previous, "update");
          await this.podSecurityAdmission?.admit(operation.resource, operation.object, previous);
          await this.limitRangeAdmission.validateWrite(operation.resource, operation.object, previous, "update");
        }
        mutations.push({
          operation: operation.type,
          resource: operation.resource,
          object: operation.object,
          previous,
        });
      }
      return this.transactWithQuotaReservations(preparedOperations, mutations);
    });
  }

  watch(options: WatchOptions): Promise<WatchSubscription> {
    return this.inner.watch(options);
  }

  private async withNamespaceLocks<T>(namespaces: string[], index: number, operation: () => Promise<T>): Promise<T> {
    const namespace = namespaces[index];
    if (namespace === undefined) return operation();
    return this.resourceQuotaController.withNamespaceLock(namespace, () =>
      this.withNamespaceLocks(namespaces, index + 1, operation));
  }

  private async transactWithQuotaReservations(
    operations: StoreTransactionOperation[],
    mutations: ResourceQuotaMutation[],
  ): Promise<KubernetesObject[]> {
    for (let attempt = 0; attempt < maxQuotaReservationAttempts; attempt += 1) {
      const reservations = await this.resourceQuotaController.reserveWrites(mutations);
      const transactionOperations = operations.map((operation): StoreTransactionOperation => ({
        ...operation,
        object: clonePlainObject(operation.object),
      }));
      const originalOperationsByKey = new Map(
        transactionOperations.map((operation) => [storedObjectKey(operation.resource, operation.object), operation]),
      );
      const quotaStatusOperations: StoreTransactionOperation[] = [];
      for (const reservation of reservations) {
        const existingOperation = originalOperationsByKey.get(storedObjectKey(reservation.resource, reservation.object));
        if (existingOperation !== undefined) {
          if (existingOperation.type !== "delete") {
            existingOperation.object.status = structuredClone(reservation.object.status);
          }
          continue;
        }
        const expectedResourceVersion = reservation.expectedResourceVersion;
        if (expectedResourceVersion === undefined || expectedResourceVersion === "") {
          throw new ApiError("Conflict", "a new ResourceQuota usage reservation must share its create transaction", {
            name: typeof reservation.object.metadata.name === "string" ? reservation.object.metadata.name : undefined,
            kind: "ResourceQuota",
          });
        }
        quotaStatusOperations.push({
          type: "update",
          resource: reservation.resource,
          object: reservation.object,
          expectedResourceVersion,
        });
      }

      try {
        const result = await this.inner.transact([...transactionOperations, ...quotaStatusOperations]);
        return result.slice(0, transactionOperations.length);
      } catch (error) {
        const retryableStorageConflict = error instanceof ApiError &&
          (error.reason === "Conflict" || error.reason === "NotFound");
        if (!retryableStorageConflict || attempt + 1 >= maxQuotaReservationAttempts ||
          !(await this.originalOperationsUnchanged(operations))) {
          throw error;
        }
      }
    }
    throw new ApiError("Conflict", "ResourceQuota usage changed repeatedly during admission; retry the request");
  }

  private async originalOperationsUnchanged(operations: StoreTransactionOperation[]): Promise<boolean> {
    for (const operation of operations) {
      const namespace = operation.resource.namespaced ? operation.object.metadata.namespace : undefined;
      const name = operation.object.metadata.name;
      if (typeof name !== "string") return false;
      const current = await this.inner.get(operation.resource, namespace, name);
      if (operation.type === "create") {
        if (current !== undefined) return false;
      } else if (current?.metadata.resourceVersion !== operation.expectedResourceVersion) {
        return false;
      }
    }
    return true;
  }
}
