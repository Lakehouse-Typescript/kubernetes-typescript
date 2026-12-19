import { record } from "../api/json.js";
import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { ApiError } from "../api/errors.js";
import type { ResourceDefinition, ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject, OwnerReference } from "../api/types.js";
import type { ObjectStore } from "../storage/object-store.js";
import { runWatchLoop } from "../storage/watch-loop.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";

type RecordValue = Record<string, unknown>;

const podResourceClaimAnnotation = "resource.kubernetes.io/pod-claim-name";

interface ClaimOwner {
  resource: ResourceDefinition;
  namespace: string;
  name: string;
  uid: string;
  kind: "Pod" | "PodGroup";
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

export class ResourceClaimController {
  private readonly onError: (error: unknown) => void;

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: ResourceClaimControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("ResourceClaim reconciliation failed", error));
  }

  async run(signal: AbortSignal): Promise<void> {
    const pods = this.registry.getByPlural("pods");
    const claims = this.registry.getByPlural("resourceclaims", "resource.k8s.io", "v1");
    const templates = this.registry.getByPlural("resourceclaimtemplates", "resource.k8s.io", "v1");
    if (pods === undefined || claims === undefined || templates === undefined) return;
    const podGroups = this.registry.getByPlural("podgroups", "scheduling.k8s.io", "v1beta1");
    const resources = [pods, claims, templates, ...(podGroups === undefined ? [] : [podGroups])];
    const queue = new NamespacedReconcileQueue(signal, (namespace) => this.reconcileOnce(namespace), this.onError);
    await Promise.all(resources.map((resource) => runWatchLoop(
      this.store,
      { resource, includeInitialState: true },
      signal,
      {
        onInitial: (changes) => queue.requestInitial(changes),
        onChange: (change) => queue.requestChange(change),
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
    const claims = [...claimsResult.items];
    const templates = new Map<string, KubernetesObject>();
    for (const template of templatesResult.items) {
      const name = objectName(template);
      if (name !== undefined) templates.set(objectKey(objectNamespace(template), name), template);
    }
    const podGroups = podGroupsResult?.items ?? [];

    if (podGroupResource !== undefined) {
      for (let index = 0; index < podGroups.length; index++) {
        const podGroup = podGroups[index];
        if (podGroup === undefined || podGroup.metadata.deletionTimestamp !== undefined) continue;
        try {
          podGroups[index] = await this.ensurePodGroupClaims(
            podGroupResource,
            claimResource,
            podGroup,
            templates,
            claims,
          );
        } catch (error) {
          this.onError(error);
        }
      }
    }

    for (const pod of podsResult.items) {
      if (pod.metadata.deletionTimestamp !== undefined) continue;
      try {
        await this.ensurePodClaims(podResource, claimResource, pod, podGroups, templates, claims);
      } catch (error) {
        this.onError(error);
      }
    }
  }

  private async ensurePodGroupClaims(
    podGroupResource: ResourceDefinition,
    claimResource: ResourceDefinition,
    podGroup: KubernetesObject,
    templates: Map<string, KubernetesObject>,
    claims: KubernetesObject[],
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
      const claim = this.findGeneratedClaim(claims, owner, podGroupClaim.name) ??
        await this.createGeneratedClaim(claimResource, template, owner, podGroupClaim.name);
      if (!claims.includes(claim)) claims.push(claim);
      const claimName = objectName(claim);
      if (claimName !== undefined) updates.set(podGroupClaim.name, claimName);
    }
    return this.recordResourceClaimStatuses(podGroupResource, podGroup, updates);
  }

  private async ensurePodClaims(
    podResource: ResourceDefinition,
    claimResource: ResourceDefinition,
    pod: KubernetesObject,
    podGroups: KubernetesObject[],
    templates: Map<string, KubernetesObject>,
    claims: KubernetesObject[],
  ): Promise<void> {
    const owner = this.claimOwner(podResource, pod, "Pod");
    if (owner === undefined) return;
    const podSpec = record(pod.spec) ?? {};
    const podGroupName = record(podSpec.schedulingGroup)?.podGroupName;
    const podGroup = typeof podGroupName === "string"
      ? podGroups.find((candidate) => objectNamespace(candidate) === owner.namespace && objectName(candidate) === podGroupName)
      : undefined;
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
      const claim = this.findGeneratedClaim(claims, owner, podClaim.name) ??
        await this.createGeneratedClaim(claimResource, template, owner, podClaim.name);
      if (!claims.includes(claim)) claims.push(claim);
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

  private findGeneratedClaim(claims: KubernetesObject[], owner: ClaimOwner, podClaimName: string): KubernetesObject | undefined {
    return claims.find((claim) =>
      claim.kind === "ResourceClaim" && objectNamespace(claim) === owner.namespace &&
      stringMap(claim.metadata.annotations)[podResourceClaimAnnotation] === podClaimName &&
      ownerReferenceMatches(claim, owner));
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
    if (latest === undefined) return owner;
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
