import { record } from "../api/json.js";
import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore, StoreChange } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { controllerReference } from "./controller-object-index.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";

type RecordValue = Record<string, unknown>;

const podResourceClaimAnnotation = "resource.kubernetes.io/pod-claim-name";
const claimProtectionFinalizer = "resource.kubernetes.io/delete-protection";
const maximumReservations = 256;

interface ClaimOwner {
  resource: ResourceDefinition;
  namespace: string;
  name: string;
  uid: string;
  kind: "Pod" | "PodGroup";
}

interface ClaimResources {
  pods: ResourceDefinition;
  claims: ResourceDefinition;
  podGroups: ResourceDefinition | undefined;
}

interface ClaimConsumers {
  pods: ReadonlyMap<string, KubernetesObject>;
  podGroups: ReadonlyMap<string, KubernetesObject>;
}

export interface ResourceClaimControllerOptions {
  onError?: (error: unknown) => void;
}

function stringMap(value: unknown): Record<string, string> {
  const source = record(value) ?? {};
  return Object.fromEntries(Object.entries(source).filter((entry): entry is [string, string] =>
    typeof entry[1] === "string"));
}

function array(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function objectName(object: KubernetesObject): string | undefined {
  return typeof object.metadata.name === "string" ? object.metadata.name : undefined;
}

function objectNamespace(object: KubernetesObject): string {
  return typeof object.metadata.namespace === "string" ? object.metadata.namespace : "default";
}

function objectKey(namespace: string, name: string): string {
  return namespace + "/" + name;
}

function statusClaimStatuses(object: KubernetesObject): RecordValue[] {
  return array(record(object.status)?.resourceClaimStatuses)
    .map(record)
    .filter((status): status is RecordValue => status !== undefined);
}

function resourceClaimReferenceName(statuses: RecordValue[], name: string): string | undefined {
  const status = statuses.find((entry) => entry.name === name);
  return typeof status?.resourceClaimName === "string" ? status.resourceClaimName : undefined;
}

function matchingPodGroupClaim(podClaim: RecordValue, podGroup: KubernetesObject): RecordValue | undefined {
  const podGroupSpec = record(podGroup.spec) ?? {};
  return array(podGroupSpec.resourceClaims)
    .map(record)
    .find((claim) => claim !== undefined &&
      claim.name === podClaim.name &&
      claim.resourceClaimName === podClaim.resourceClaimName &&
      claim.resourceClaimTemplateName === podClaim.resourceClaimTemplateName);
}

function ownerReferenceMatches(claim: KubernetesObject, owner: ClaimOwner): boolean {
  const references = array(claim.metadata.ownerReferences).map(record);
  return references.some((reference) => reference?.controller === true &&
    reference.apiVersion === owner.resource.apiVersion &&
    reference.kind === owner.kind &&
    reference.name === owner.name &&
    reference.uid === owner.uid);
}

function generatedClaimNamePrefix(ownerName: string, claimName: string): string {
  let prefix = ownerName + "-" + claimName + "-";
  const maxBaseLength = 57;
  if (prefix.length > maxBaseLength) {
    const originalLength = prefix.length;
    prefix = ownerName.slice(0, Math.floor(ownerName.length * maxBaseLength / originalLength)) + "-" +
      claimName.slice(0, Math.floor(claimName.length * maxBaseLength / originalLength));
  }
  return prefix;
}

function resourceClaimNamePrefix(owner: ClaimOwner, claimName: string): string {
  return generatedClaimNamePrefix(owner.name, claimName);
}

function createOwnerReference(owner: ClaimOwner): OwnerReference {
  return {
    apiVersion: owner.resource.apiVersion,
    kind: owner.kind,
    name: owner.name,
    uid: owner.uid,
    controller: true,
  };
}

function keyedObjects(objects: readonly KubernetesObject[]): Map<string, KubernetesObject> {
  const result = new Map<string, KubernetesObject>();
  for (const object of objects) {
    const name = objectName(object);
    if (name !== undefined) result.set(objectKey(objectNamespace(object), name), object);
  }
  return result;
}

// None of the Pod's containers run and none will.
function podIsDone(pod: KubernetesObject): boolean {
  const phase = record(pod.status)?.phase;
  if (phase === "Succeeded" || phase === "Failed") return true;
  return pod.metadata.deletionTimestamp !== undefined && !podIsScheduled(pod);
}

function podIsScheduled(pod: KubernetesObject): boolean {
  const nodeName = record(pod.spec)?.nodeName;
  return typeof nodeName === "string" && nodeName !== "";
}

function podUsesClaims(pod: KubernetesObject): boolean {
  return array(record(pod.spec)?.resourceClaims).length > 0 || record(pod.status)?.extendedResourceClaimStatus !== undefined;
}

class GeneratedClaims {
  private readonly byOwner = new Map<string, KubernetesObject[]>();

  constructor(readonly items: KubernetesObject[]) {
    for (const claim of items) this.index(claim);
  }

  add(claim: KubernetesObject): void {
    this.items.push(claim);
    this.index(claim);
  }

  find(owner: ClaimOwner, podClaimName: string): KubernetesObject | undefined {
    return this.byOwner.get(objectKey(owner.namespace, owner.uid))?.find((claim) =>
      claim.metadata.deletionTimestamp === undefined &&
      stringMap(claim.metadata.annotations)[podResourceClaimAnnotation] === podClaimName &&
      ownerReferenceMatches(claim, owner));
  }

  private index(claim: KubernetesObject): void {
    const uid = controllerReference(claim)?.uid;
    if (typeof uid !== "string") return;
    const key = objectKey(objectNamespace(claim), uid);
    const owned = this.byOwner.get(key);
    if (owned === undefined) this.byOwner.set(key, [claim]);
    else owned.push(claim);
  }
}

export class ResourceClaimController {
  private readonly onError: (error: unknown) => void;
  private readonly objects: ObjectReconciler;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: ResourceClaimControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("ResourceClaim reconciliation failed", error));
    this.objects = new ObjectReconciler((error) => this.onError(error));
  }

  async run(signal: AbortSignal): Promise<void> {
    const pods = this.registry.getByPlural("pods");
    const claims = this.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1");
    const templates = this.registry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1");
    if (pods === undefined || claims === undefined || templates === undefined) return;
    const podGroups = this.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1");
    const resources = [pods, claims, templates, ...(podGroups === undefined ? [] : [podGroups])];
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcileOnce(namespace), this.onError);
    this.objects.queue = queue;
    const relevant = (change: StoreChange): boolean => change.object.kind !== "Pod" || podUsesClaims(change.object);
    await Promise.all(resources.map((resource) => runWatchLoop(
      this.store,
      { resource, includeInitialState: true },
      signal,
      {
        onInitial: (changes) => queue.requestInitial(changes.filter(relevant)),
        onChange: (change) => { if (relevant(change)) queue.requestChange(change); },
        onReconnect: () => { void queue.request(); },
        onError: (error) => {
          if (!signal.aborted) this.onError(error);
        },
      },
    )));
  }

  private async reconcileOnce(namespace?: string): Promise<void> {
    const podResource = this.registry.getByPlural("pods");
    const claimResource = this.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1");
    const templateResource = this.registry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1");
    if (podResource === undefined || claimResource === undefined || templateResource === undefined) return;
    const podGroupResource = this.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1");
    const [podsResult, claimsResult, templatesResult, podGroupsResult] = await Promise.all([
      this.store.list(podResource, namespace),
      this.store.list(claimResource, namespace),
      this.store.list(templateResource, namespace),
      podGroupResource === undefined ? Promise.resolve(undefined) : this.store.list(podGroupResource, namespace),
    ]);
    const claims = new GeneratedClaims(claimsResult.items);
    const templates = keyedObjects(templatesResult.items);
    const podGroups = keyedObjects(podGroupsResult?.items ?? []);
    const pods = keyedObjects(podsResult.items);
    const resources: ClaimResources = { pods: podResource, claims: claimResource, podGroups: podGroupResource };

    const steps: Array<{ object: KubernetesObject; run: () => Promise<void> }> = [];
    if (podGroupResource !== undefined) {
      for (const [key, podGroup] of podGroups) {
        if (podGroup.metadata.deletionTimestamp !== undefined) continue;
        steps.push({ object: podGroup, run: async () => {
          podGroups.set(key, await this.ensurePodGroupClaims(podGroupResource, claimResource, podGroup, templates, claims));
        } });
      }
    }
    for (const pod of podsResult.items) {
      if (pod.metadata.deletionTimestamp !== undefined || podIsDone(pod) || !podUsesClaims(pod)) continue;
      steps.push({ object: pod, run: () => this.ensurePodClaims(podResource, claimResource, pod, podGroups, templates, claims) });
    }
    // Generated claims are in this list as well, so their number is not known before the steps above ran.
    const releases = async (): Promise<void> => {
      const reservations = this.missingReservations(podsResult.items, claims.items);
      await this.objects.each(claims.items, (claim) => claim, (claim) =>
        this.syncClaim(resources, claim, { pods, podGroups }, reservations.get(claim) ?? []));
    };
    await this.objects.each(steps, (step) => step.object, (step) => step.run()).finally(releases);
  }

  // A Pod that was bound without the scheduler still needs its allocated claims reserved.
  private missingReservations(pods: readonly KubernetesObject[], claims: readonly KubernetesObject[]): Map<KubernetesObject, RecordValue[]> {
    const missing = new Map<KubernetesObject, RecordValue[]>();
    const claimsByName = keyedObjects(claims);
    for (const pod of pods) {
      const name = objectName(pod), uid = pod.metadata.uid;
      if (name === undefined || uid === undefined || pod.metadata.deletionTimestamp !== undefined || !podIsScheduled(pod) || podIsDone(pod)) continue;
      const statuses = statusClaimStatuses(pod);
      for (const rawClaim of array(record(pod.spec)?.resourceClaims)) {
        const podClaim = record(rawClaim);
        if (podClaim === undefined) continue;
        const generated = typeof podClaim.resourceClaimTemplateName === "string";
        const claimName = generated && typeof podClaim.name === "string"
          ? resourceClaimReferenceName(statuses, podClaim.name) : podClaim.resourceClaimName;
        const claim = typeof claimName === "string" ? claimsByName.get(objectKey(objectNamespace(pod), claimName)) : undefined;
        const status = record(claim?.status);
        if (claim === undefined || record(status?.allocation) === undefined) continue;
        const owner = controllerReference(claim);
        if (generated && owner?.uid !== uid) continue;
        if (array(status?.reservedFor).some((reservation) => record(reservation)?.uid === uid)) continue;
        const added = missing.get(claim) ?? [];
        if (added.some((reservation) => reservation.uid === uid)) continue;
        added.push({ resource: "pods", name, uid });
        missing.set(claim, added);
      }
    }
    return missing;
  }

  // Drops the reservations of consumers that are gone and frees the devices once nothing uses the claim.
  private async syncClaim(
    resources: ClaimResources, claim: KubernetesObject, consumers: ClaimConsumers, added: RecordValue[],
  ): Promise<void> {
    const status = record(claim.status) ?? {};
    const current = array(status.reservedFor);
    const kept: unknown[] = [];
    for (const reservation of current) {
      if (await this.reservationIsLive(resources, claim, record(reservation), consumers)) kept.push(reservation);
    }
    const reserved = [...kept, ...added].slice(0, Math.max(kept.length, maximumReservations));
    const deleting = claim.metadata.deletionTimestamp !== undefined;
    if (reserved.length === 0 && !deleting && await this.ownerPodIsDone(resources, claim, consumers.pods)) {
      await this.deleteClaim(resources.claims, claim);
      return;
    }
    const released = kept.length < current.length;
    // Without the finalizer a deleted claim would vanish and free its devices while a Pod still uses them.
    const unprotected = reserved.length > 0 && !deleting && record(status.allocation) !== undefined &&
      claim.metadata.finalizers?.includes(claimProtectionFinalizer) !== true;
    if (!released && !unprotected && reserved.length === current.length && !(deleting && reserved.length === 0)) return;
    const updated = structuredClone(claim);
    if (unprotected) updated.metadata.finalizers = [...claim.metadata.finalizers ?? [], claimProtectionFinalizer];
    const nextStatus: RecordValue = { ...status, reservedFor: reserved };
    if (reserved.length === 0) {
      delete nextStatus.reservedFor;
      delete nextStatus.allocation;
      delete nextStatus.devices;
      const finalizers = (updated.metadata.finalizers ?? []).filter((finalizer) => finalizer !== claimProtectionFinalizer);
      if (finalizers.length === 0) delete updated.metadata.finalizers;
      else updated.metadata.finalizers = finalizers;
    }
    updated.status = nextStatus;
    if (isDeepStrictEqual(updated, { ...claim, status: claim.status ?? {} })) return;
    if (deleting && updated.metadata.finalizers === undefined) await this.deleteClaim(resources.claims, updated);
    else await this.store.update(resources.claims, updated, claim.metadata.resourceVersion);
  }

  private async reservationIsLive(
    resources: ClaimResources, claim: KubernetesObject, reservation: RecordValue | undefined, consumers: ClaimConsumers,
  ): Promise<boolean> {
    if (reservation === undefined || typeof reservation.name !== "string") return true;
    const apiGroup = reservation.apiGroup ?? "";
    const pod = apiGroup === "" && reservation.resource === "pods";
    const resource = pod ? resources.pods
      : apiGroup === "scheduling.k8s.io" && reservation.resource === "podgroups" ? resources.podGroups : undefined;
    // Other kinds of consumers look after their own reservations.
    if (resource === undefined) return true;
    const namespace = objectNamespace(claim);
    let consumer = (pod ? consumers.pods : consumers.podGroups).get(objectKey(namespace, reservation.name));
    // The scheduler may have reserved the claim for a consumer that is newer than the listed ones.
    if (consumer?.metadata.uid !== reservation.uid) consumer = await this.store.get(resource, namespace, reservation.name);
    return consumer !== undefined && consumer.metadata.uid === reservation.uid && !(pod && podIsDone(consumer));
  }

  // The garbage collector deletes the claims of a missing Pod. A finished Pod can stay for long.
  private async ownerPodIsDone(
    resources: ClaimResources, claim: KubernetesObject, pods: ReadonlyMap<string, KubernetesObject>,
  ): Promise<boolean> {
    const owner = controllerReference(claim);
    if (owner?.apiVersion !== "v1" || owner.kind !== "Pod") return false;
    const namespace = objectNamespace(claim);
    let pod = pods.get(objectKey(namespace, owner.name));
    if (pod !== undefined && pod.metadata.uid !== owner.uid) pod = await this.store.get(resources.pods, namespace, owner.name);
    return pod !== undefined && (pod.metadata.uid !== owner.uid || podIsDone(pod));
  }

  private async deleteClaim(resource: ResourceDefinition, claim: KubernetesObject): Promise<void> {
    const name = objectName(claim);
    if (name === undefined) return;
    const finalizers = (claim.metadata.finalizers ?? []).filter((finalizer) => finalizer !== claimProtectionFinalizer);
    try {
      if (finalizers.length === 0) {
        await this.store.delete(resource, objectNamespace(claim), name, claim.metadata.resourceVersion);
        return;
      }
      const deleting = structuredClone(claim);
      deleting.metadata.finalizers = finalizers;
      deleting.metadata.deletionTimestamp = new Date().toISOString();
      deleting.metadata.deletionGracePeriodSeconds = 0;
      await this.store.update(resource, deleting, claim.metadata.resourceVersion);
    } catch (error) {
      if (!(error instanceof ApiError) || error.reason !== "NotFound") throw error;
    }
  }

  private async ensurePodGroupClaims(
    podGroupResource: ResourceDefinition,
    claimResource: ResourceDefinition,
    podGroup: KubernetesObject,
    templates: Map<string, KubernetesObject>,
    claims: GeneratedClaims,
  ): Promise<KubernetesObject> {
    const owner = this.claimOwner(podGroupResource, podGroup, "PodGroup");
    if (owner === undefined) return podGroup;
    const spec = record(podGroup.spec) ?? {};
    const updates = new Map<string, string>();
    for (const rawClaim of array(spec.resourceClaims)) {
      const podGroupClaim = record(rawClaim);
      if (podGroupClaim === undefined || typeof podGroupClaim.name !== "string" ||
        typeof podGroupClaim.resourceClaimTemplateName !== "string") continue;
      const template = templates.get(objectKey(owner.namespace, podGroupClaim.resourceClaimTemplateName));
      if (template === undefined) continue;
      const claim = await this.generatedClaim(claimResource, claims, template, owner, podGroupClaim.name);
      const claimName = objectName(claim);
      if (claimName !== undefined) updates.set(podGroupClaim.name, claimName);
    }
    return this.recordResourceClaimStatuses(podGroupResource, podGroup, updates);
  }

  private async ensurePodClaims(
    podResource: ResourceDefinition,
    claimResource: ResourceDefinition,
    pod: KubernetesObject,
    podGroups: ReadonlyMap<string, KubernetesObject>,
    templates: Map<string, KubernetesObject>,
    claims: GeneratedClaims,
  ): Promise<void> {
    const owner = this.claimOwner(podResource, pod, "Pod");
    if (owner === undefined) return;
    const podSpec = record(pod.spec) ?? {};
    const podGroupName = record(podSpec.schedulingGroup)?.podGroupName;
    const podGroup = typeof podGroupName === "string" ? podGroups.get(objectKey(owner.namespace, podGroupName)) : undefined;
    const updates = new Map<string, string>();
    for (const rawClaim of array(podSpec.resourceClaims)) {
      const podClaim = record(rawClaim);
      if (podClaim === undefined || typeof podClaim.name !== "string") continue;
      const groupStatuses = podGroup === undefined ? [] : statusClaimStatuses(podGroup);
      const sharedClaim = podGroup === undefined ? undefined : matchingPodGroupClaim(podClaim, podGroup);
      if (sharedClaim !== undefined) {
        if (typeof podClaim.resourceClaimTemplateName === "string") {
          const generatedName = resourceClaimReferenceName(groupStatuses, podClaim.name);
          if (generatedName !== undefined) updates.set(podClaim.name, generatedName);
        }
        continue;
      }
      if (typeof podClaim.resourceClaimTemplateName !== "string") continue;
      const template = templates.get(objectKey(owner.namespace, podClaim.resourceClaimTemplateName));
      if (template === undefined) continue;
      const claim = await this.generatedClaim(claimResource, claims, template, owner, podClaim.name);
      const claimName = objectName(claim);
      if (claimName !== undefined) updates.set(podClaim.name, claimName);
    }
    await this.recordResourceClaimStatuses(podResource, pod, updates);
  }

  private claimOwner(
    resource: ResourceDefinition,
    object: KubernetesObject,
    kind: ClaimOwner["kind"],
  ): ClaimOwner | undefined {
    const name = objectName(object);
    const uid = object.metadata.uid;
    if (name === undefined || typeof uid !== "string" || uid === "") return undefined;
    return {
      resource,
      namespace: objectNamespace(object),
      name,
      uid,
      kind,
    };
  }

  private async generatedClaim(
    resource: ResourceDefinition, claims: GeneratedClaims, template: KubernetesObject, owner: ClaimOwner, podClaimName: string,
  ): Promise<KubernetesObject> {
    const existing = claims.find(owner, podClaimName);
    if (existing !== undefined) return existing;
    const created = await this.createGeneratedClaim(resource, template, owner, podClaimName);
    claims.add(created);
    return created;
  }

  private async createGeneratedClaim(
    claimResource: ResourceDefinition,
    template: KubernetesObject,
    owner: ClaimOwner,
    podClaimName: string,
  ): Promise<KubernetesObject> {
    const templateSpec = record(template.spec) ?? {};
    const templateMetadata = record(templateSpec.metadata) ?? {};
    const annotations = stringMap(templateMetadata.annotations);
    annotations[podResourceClaimAnnotation] = podClaimName;
    const labels = stringMap(templateMetadata.labels);
    const spec = record(templateSpec.spec) ?? {};
    const prefix = resourceClaimNamePrefix(owner, podClaimName);
    for (let attempt = 0; attempt < 5; attempt++) {
      const claim: KubernetesObject = {
        apiVersion: claimResource.apiVersion,
        kind: "ResourceClaim",
        metadata: {
          name: prefix + randomUUID().replaceAll("-", "").slice(0, 5),
          namespace: owner.namespace,
          ...(Object.keys(labels).length === 0 ? {} : { labels }),
          annotations,
          ownerReferences: [createOwnerReference(owner)],
        },
        spec: structuredClone(spec),
      };
      try {
        return await this.store.create(claimResource, claim);
      } catch (error) {
        if (error instanceof ApiError && error.reason === "AlreadyExists") continue;
        throw error;
      }
    }
    throw new Error(`could not create a ResourceClaim for ${owner.kind} ${owner.namespace}/${owner.name}, claim ${podClaimName}`);
  }

  private async recordResourceClaimStatuses(
    ownerResource: ResourceDefinition,
    owner: KubernetesObject,
    updates: Map<string, string>,
  ): Promise<KubernetesObject> {
    if (updates.size === 0) return owner;
    const name = objectName(owner);
    if (name === undefined) return owner;
    const namespace = ownerResource.namespaced ? objectNamespace(owner) : undefined;
    const latest = await this.store.get(ownerResource, namespace, name);
    if (latest === undefined || latest.metadata.uid !== owner.metadata.uid) return owner;
    const latestStatuses = statusClaimStatuses(latest);
    const byName = new Map<string, RecordValue>();
    for (const status of latestStatuses) {
      if (typeof status.name === "string") byName.set(status.name, status);
    }
    for (const [claimName, resourceClaimName] of updates) {
      byName.set(claimName, { name: claimName, resourceClaimName });
    }
    const nextStatuses = [...byName.values()];
    if (isDeepStrictEqual(latestStatuses, nextStatuses)) return latest;
    const updated = structuredClone(latest);
    updated.status = {
      ...(record(updated.status) ?? {}),
      resourceClaimStatuses: nextStatuses,
    };
    return this.store.update(ownerResource, updated, latest.metadata.resourceVersion);
  }
}
