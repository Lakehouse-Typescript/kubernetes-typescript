import { runWatchLoop } from "../storage/watch-loop.js";
import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { preparePersistentVolumeStatus } from "../api/persistent-volume-status.js";
import type { ObjectStore } from "../storage/object-store.js";
import {
  claimReferenceMatches,
  getDefaultStorageClassName,
  persistentVolumeClaimStorageClass,
  persistentVolumeClaimVolumeName,
  persistentVolumeMatchesClaim,
  persistentVolumeNodeAffinityMatches,
  persistentVolumeSatisfiesClaim,
  persistentVolumeStorageBytes,
  persistentVolumeSupportsAccessModes,
} from "../storage/persistent-volume-matching.js";
import { reclaimHostPath } from "../storage/host-path-reclaim.js";
import { csiDriverForProvisioner } from "../storage/csi-migration.js";
import { NamespacedReconcileQueue } from "./namespaced-reconcile-queue.js";
import { ObjectReconciler } from "./reconcile-each.js";

type RecordValue = Record<string, unknown>;


function stringValue(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function stringRecord(value: unknown): Record<string, string> {
  const source = record(value) ?? {};
  return Object.fromEntries(Object.entries(source).flatMap(([key, entry]) =>
    typeof entry === "string" ? [[key, entry]] : []));
}

function stringValues(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((entry): entry is string => typeof entry === "string") : [];
}

function claimName(claim: KubernetesObject): string | undefined {
  return stringValue(claim.metadata.name);
}

function claimNamespace(claim: KubernetesObject): string | undefined {
  return stringValue(claim.metadata.namespace);
}

function claimKey(claim: KubernetesObject): string | undefined {
  const name = claimName(claim);
  const namespace = claimNamespace(claim);
  return name === undefined || namespace === undefined ? undefined : `${namespace}/${name}`;
}

function volumeName(volume: KubernetesObject): string | undefined {
  return stringValue(volume.metadata.name);
}

const volumeAttributesClassProtectionFinalizer = "kubernetes.io/vac-protection";
const inTreeDeletionProtectionFinalizer = "kubernetes.io/pv-controller";
const externalDeletionProtectionFinalizer = "external-provisioner.volume.kubernetes.io/finalizer";
const bindCompletedAnnotation = "pv.kubernetes.io/bind-completed";
const boundByControllerAnnotation = "pv.kubernetes.io/bound-by-controller";
const migratedToAnnotation = "pv.kubernetes.io/migrated-to";
const selectedNodeAnnotation = "volume.kubernetes.io/selected-node";
const storageProvisionerAnnotation = "volume.kubernetes.io/storage-provisioner";
const betaStorageProvisionerAnnotation = "volume.beta.kubernetes.io/storage-provisioner";

function bindCompleted(claim: KubernetesObject): boolean {
  return Object.hasOwn(record(claim.metadata.annotations) ?? {}, bindCompletedAnnotation);
}

function claimHasStorageClass(claim: KubernetesObject): boolean {
  return record(claim.spec)?.storageClassName !== undefined ||
    record(claim.metadata.annotations)?.["volume.beta.kubernetes.io/storage-class"] !== undefined;
}

function volumeReservedForClaim(volume: KubernetesObject, claim: KubernetesObject): boolean {
  return claimReferenceMatches(record(volume.spec)?.claimRef, claim);
}

/** Decides if the pair may be bound. A pair that refers to each other is bound without checking it again. */
function canBind(volume: KubernetesObject, claim: KubernetesObject): boolean {
  const selected = persistentVolumeClaimVolumeName(claim);
  const reference = record(record(volume.spec)?.claimRef);
  if (bindCompleted(claim)) {
    return selected === volumeName(volume) &&
      (reference === undefined || (stringValue(reference.uid) ?? "") === (stringValue(claim.metadata.uid) ?? ""));
  }
  if (selected === undefined) {
    return persistentVolumeMatchesClaim(volume, claim) && persistentVolumeSupportsAccessModes(volume, claim);
  }
  return selected === volumeName(volume) &&
    (reference === undefined ? persistentVolumeSatisfiesClaim(volume, claim) : volumeReservedForClaim(volume, claim));
}

function compareCandidates(left: KubernetesObject, right: KubernetesObject, claim: KubernetesObject): number {
  const accessModes = (volume: KubernetesObject) => new Set(stringValues(record(volume.spec)?.accessModes)).size;
  const leftCapacity = persistentVolumeStorageBytes(left) ?? 0n, rightCapacity = persistentVolumeStorageBytes(right) ?? 0n;
  return accessModes(left) - accessModes(right) ||
    Number(volumeReservedForClaim(right, claim)) - Number(volumeReservedForClaim(left, claim)) ||
    (leftCapacity === rightCapacity ? 0 : leftCapacity < rightCapacity ? -1 : 1) ||
    (volumeName(left) ?? "").localeCompare(volumeName(right) ?? "");
}

function volumeStorageClass(volume: KubernetesObject): string {
  return stringValue(record(volume.spec)?.storageClassName) ??
    stringValue(record(volume.metadata.annotations)?.["volume.beta.kubernetes.io/storage-class"]) ?? "";
}

/** Maps each volume name to the only claim that selects it, or to null if several do. */
function indexClaimsByVolume(claims: KubernetesObject[]): Map<string, string | null> {
  const index = new Map<string, string | null>();
  for (const claim of claims) {
    if (claim.metadata.deletionTimestamp !== undefined) continue;
    const key = claimKey(claim), selected = persistentVolumeClaimVolumeName(claim);
    if (key === undefined || selected === undefined) continue;
    const previous = index.get(selected);
    index.set(selected, previous === undefined || previous === key ? key : null);
  }
  return index;
}

/**
 * The volumes that unbound claims may take. Each claim is compared only with the volumes that name it and
 * with the free ones of its storage class, and a volume that was offered to one claim is not offered again.
 */
class OpenVolumes {
  private readonly reserved = new Map<string, KubernetesObject[]>();
  private readonly free = new Map<string, KubernetesObject[]>();
  private readonly sorted = new Set<string>();

  constructor(volumes: KubernetesObject[]) {
    const add = (index: Map<string, KubernetesObject[]>, key: string, volume: KubernetesObject): void => {
      const entries = index.get(key);
      if (entries === undefined) index.set(key, [volume]);
      else entries.push(volume);
    };
    for (const volume of volumes) {
      const reference = record(volume.spec)?.claimRef, phase = record(volume.status)?.phase;
      if (reference !== undefined && reference !== null) {
        add(this.reserved, `${String(record(reference)?.namespace)}/${String(record(reference)?.name)}`, volume);
      } else if (phase === undefined || phase === "Available") {
        add(this.free, volumeStorageClass(volume), volume);
      }
    }
  }

  take(claim: KubernetesObject, reservedOnly: boolean, usable: (volume: KubernetesObject) => boolean): KubernetesObject | undefined {
    const candidates = (this.reserved.get(claimKey(claim) ?? "") ?? []).filter(usable);
    if (!reservedOnly) {
      const storageClass = persistentVolumeClaimStorageClass(claim), free = this.free.get(storageClass) ?? [];
      if (!this.sorted.has(storageClass)) {
        this.sorted.add(storageClass);
        free.sort((left, right) => compareCandidates(left, right, claim));
      }
      const index = free.findIndex(usable);
      if (index >= 0) {
        const [volume] = free.slice(index, index + 1);
        if (candidates.every((other) => compareCandidates(volume!, other, claim) < 0)) {
          free.splice(index, 1);
          return volume;
        }
      }
    }
    return candidates.sort((left, right) => compareCandidates(left, right, claim))[0];
  }
}

function bindingState(volume: KubernetesObject, claim: KubernetesObject, volumeName: string) {
  const volumeSpec = record(volume.spec) ?? {}, claimSpec = record(claim.spec) ?? {};
  const volumeStatus = record(volume.status) ?? {}, claimStatus = record(claim.status) ?? {};
  const reference = record(volumeSpec.claimRef), uid = stringValue(claim.metadata.uid);
  const referenceMatches = claimReferenceMatches(reference, claim);
  const volumeAnnotations = stringRecord(volume.metadata.annotations), claimAnnotations = stringRecord(claim.metadata.annotations);
  const existingVolumeName = persistentVolumeClaimVolumeName(claim);
  const claimNamesVolume = existingVolumeName === volumeName;
  const volumeNeedsUpdate = !referenceMatches || uid !== undefined && stringValue(reference?.uid) !== uid || volumeStatus.phase !== "Bound";
  const desiredAccessModes = stringValues(volumeSpec.accessModes);
  const currentAccessModes = stringValues(claimStatus.accessModes);
  const desiredCapacity = record(volumeSpec.capacity) ?? {};
  const currentCapacity = record(claimStatus.capacity) ?? {};
  const desiredAttributesClassName = stringValue(volumeSpec.volumeAttributesClassName);
  const currentAttributesClassName = stringValue(claimStatus.currentVolumeAttributesClassName);
  const claimIsAlreadyBound = claimStatus.phase === "Bound";
  const claimNeedsUpdate = !claimNamesVolume || !claimIsAlreadyBound || !bindCompleted(claim) ||
    !isDeepStrictEqual([...currentAccessModes].sort(), [...desiredAccessModes].sort()) ||
    currentAttributesClassName !== desiredAttributesClassName ||
    !claimIsAlreadyBound && !isDeepStrictEqual(currentCapacity, desiredCapacity);
  return { volumeSpec, claimSpec, volumeStatus, claimStatus, reference, uid, volumeAnnotations, claimAnnotations,
    referenceMatches, claimNamesVolume, volumeNeedsUpdate, claimNeedsUpdate, desiredAccessModes, desiredCapacity,
    desiredAttributesClassName, claimIsAlreadyBound };
}

export interface PersistentVolumeControllerOptions {
  onError?: (error: unknown) => void;
}

export class PersistentVolumeController {
  private readonly onError: (error: unknown) => void;
  private readonly objects = new ObjectReconciler((error) => this.onError(error));

  constructor(
    private readonly store: ObjectStore,
    private readonly registry: ResourceRegistry,
    options: PersistentVolumeControllerOptions = {},
  ) {
    this.onError = options.onError ?? ((error) => console.error("persistent volume reconciliation failed", error));
  }

  async run(signal: AbortSignal): Promise<void> {
    const volumes = this.registry.getByPlural("persistentvolumes", "", "v1");
    const claims = this.registry.getByPlural("persistentvolumeclaims", "", "v1");
    const classes = this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1");
    if (volumes === undefined || claims === undefined || classes === undefined) return;
    const volumeAttributesClasses = this.registry.getByPlural("volumeattributesclasses", "storage.k8s.io", "v1");

    const queue = new NamespacedReconcileQueue(signal, () => this.reconcile(signal), this.onError);
    this.objects.queue = queue;
    const resync = setInterval(() => { void queue.request(); }, 30_000);
    resync.unref();
    try {
      await this.requestReconcile(signal);
      await Promise.all([
        this.watchResource(volumes, signal),
        this.watchResource(claims, signal),
        this.watchResource(classes, signal),
        ...(volumeAttributesClasses === undefined ? [] : [this.watchResource(volumeAttributesClasses, signal)]),
      ]);
    } finally {
      clearInterval(resync);
      await queue.settled();
    }
  }

  private async watchResource(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    signal: AbortSignal,
  ): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      // The watch does not wait for the pass, so a burst of changes needs one pass instead of one for each change.
      onInitial: (changes) => { if (changes.length > 0) void this.requestReconcile(signal); },
      onChange: () => { void this.requestReconcile(signal); },
      onReconnect: () => { void this.requestReconcile(signal); },
      onError: this.onError,
    });
  }

  private requestReconcile(signal: AbortSignal): Promise<void> {
    this.objects.queue ??= new NamespacedReconcileQueue(signal, () => this.reconcile(signal), this.onError);
    return this.objects.queue.request();
  }

  private async reconcile(signal: AbortSignal): Promise<void> {
    const volumeResource = this.registry.getByPlural("persistentvolumes", "", "v1");
    const claimResource = this.registry.getByPlural("persistentvolumeclaims", "", "v1");
    const classResource = this.registry.getByPlural("storageclasses", "storage.k8s.io", "v1");
    if (volumeResource === undefined || claimResource === undefined || classResource === undefined) return;
    const volumeAttributesClassResource = this.registry.getByPlural("volumeattributesclasses", "storage.k8s.io", "v1");
    const [volumeSnapshot, claimSnapshot, classSnapshot, volumeAttributesClassSnapshot] = await Promise.all([
      this.store.list(volumeResource),
      this.store.list(claimResource),
      this.store.list(classResource),
      volumeAttributesClassResource === undefined
        ? Promise.resolve(undefined)
        : this.store.list(volumeAttributesClassResource),
    ]);
    const volumes = volumeSnapshot.items;
    const nodeResource = this.registry.getByPlural("nodes", "", "v1");
    const classes = new Map(classSnapshot.items.flatMap((storageClass) => {
      const name = volumeName(storageClass);
      return name === undefined ? [] : [[name, storageClass] as const];
    }));
    const defaultClassName = getDefaultStorageClassName(classSnapshot.items);
    const claims = claimSnapshot.items.sort((left, right) =>
      `${claimNamespace(left) ?? ""}/${claimName(left) ?? ""}`.localeCompare(`${claimNamespace(right) ?? ""}/${claimName(right) ?? ""}`),
    );
    let volumesByName: Map<string, KubernetesObject> | undefined;
    let openVolumes: OpenVolumes | undefined;
    let claimsByVolume: Map<string, string | null> | undefined;
    let refreshReclaimSnapshot = false;

    await this.objects.each(claims, (claim) => claim, async (claim) => {
      if (signal.aborted) return;
      if (claim.metadata.deletionTimestamp !== undefined) return;
      const claimStatus = record(claim.status) ?? {};
      if (claimStatus.phase === undefined || claimStatus.phase === "") {
        refreshReclaimSnapshot = true;
        const updated = structuredClone(claim);
        updated.status = { ...claimStatus, phase: "Pending" };
        await this.store.update(claimResource, updated, claim.metadata.resourceVersion);
        return;
      }
      const selectedVolumeName = persistentVolumeClaimVolumeName(claim);
      if (selectedVolumeName !== undefined || bindCompleted(claim)) {
        if (volumesByName === undefined) {
          volumesByName = new Map();
          for (const volume of volumes) {
            const name = volumeName(volume);
            if (name !== undefined) volumesByName.set(name, volume);
          }
        }
        const volume = selectedVolumeName === undefined ? undefined : volumesByName.get(selectedVolumeName);
        if (volume !== undefined && selectedVolumeName !== undefined && canBind(volume, claim)) {
          if (record(volume.status)?.phase === "Bound" && claimStatus.phase === "Bound") {
            const state = bindingState(volume, claim, selectedVolumeName);
            if (!state.volumeNeedsUpdate && !state.claimNeedsUpdate) return;
          }
          refreshReclaimSnapshot = true;
          await this.bindPair(volumeResource, claimResource, volume, claim);
        } else if (await this.markUnbound(volumeResource, claimResource, claim)) {
          refreshReclaimSnapshot = true;
        }
        return;
      }

      const storageClass = classes.get(persistentVolumeClaimStorageClass(claim));
      const waitForFirstConsumer = stringValue(record(storageClass)?.volumeBindingMode) === "WaitForFirstConsumer";
      const selectedNodeName = stringValue(record(claim.metadata.annotations)?.[selectedNodeAnnotation]);
      const selectedNode = waitForFirstConsumer && selectedNodeName !== undefined && nodeResource !== undefined
        ? await this.store.get(nodeResource, undefined, selectedNodeName)
        : undefined;
      const currentClaimKey = claimKey(claim);
      openVolumes ??= new OpenVolumes(volumes);
      // Without a selected node, only a volume that already names this claim can be bound.
      const selected = openVolumes.take(claim, waitForFirstConsumer && selectedNode === undefined, (volume) => {
        const candidateName = volumeName(volume);
        if (candidateName === undefined || !canBind(volume, claim) || selectedNode !== undefined &&
          !volumeReservedForClaim(volume, claim) && !persistentVolumeNodeAffinityMatches(volume, selectedNode)) return false;
        claimsByVolume ??= indexClaimsByVolume(claims);
        const reservedBy = claimsByVolume.get(candidateName);
        return reservedBy === undefined || reservedBy === currentClaimKey;
      });
      if (selected !== undefined) {
        refreshReclaimSnapshot = true;
        await this.bindPair(volumeResource, claimResource, selected, claim);
        return;
      }
      if (defaultClassName !== undefined && !claimHasStorageClass(claim)) {
        refreshReclaimSnapshot = true;
        await this.assignDefaultStorageClass(claimResource, claim, defaultClassName);
        return;
      }
      const provisioner = waitForFirstConsumer && selectedNodeName === undefined
        ? undefined : stringValue(record(storageClass)?.provisioner);
      if (provisioner !== undefined) {
        await this.requestProvisioning(claimResource, claim, provisioner);
      } else if (await this.markUnbound(volumeResource, claimResource, claim)) {
        refreshReclaimSnapshot = true;
      }
    });
    if (volumeAttributesClassResource !== undefined) {
      await this.reconcileVolumeAttributesClassProtection(
        volumeAttributesClassResource,
        volumeAttributesClassSnapshot?.items ?? [],
        volumes,
        claimSnapshot.items,
        signal,
      );
    }
    await this.reconcileReclaim(volumeResource, claimResource, signal,
      refreshReclaimSnapshot ? undefined : { volumes, claims: claimSnapshot.items });
  }

  private async reconcileVolumeAttributesClassProtection(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    classes: KubernetesObject[],
    volumes: KubernetesObject[],
    claims: KubernetesObject[],
    signal: AbortSignal,
  ): Promise<void> {
    const referenced = new Set<string>();
    for (const volume of volumes) {
      const name = stringValue(record(volume.spec)?.volumeAttributesClassName);
      if (name !== undefined && name !== "") referenced.add(name);
    }
    for (const claim of claims) {
      const spec = record(claim.spec) ?? {};
      const status = record(claim.status) ?? {};
      const modifyStatus = record(status.modifyVolumeStatus) ?? {};
      for (const candidate of [
        stringValue(spec.volumeAttributesClassName),
        stringValue(status.currentVolumeAttributesClassName),
        stringValue(modifyStatus.targetVolumeAttributesClassName),
      ]) {
        if (candidate !== undefined && candidate !== "") referenced.add(candidate);
      }
    }

    await this.objects.each(classes, (item) => item, async (volumeAttributesClass) => {
      if (signal.aborted) return;
      const name = volumeName(volumeAttributesClass);
      if (name === undefined) return;
      const current = await this.store.get(resource, undefined, name);
      if (current === undefined || stringValue(current.metadata.uid) !== stringValue(volumeAttributesClass.metadata.uid)) return;
      const finalizers = stringValues(current.metadata.finalizers);
      const protectedClass = referenced.has(name);
      const hasFinalizer = finalizers.includes(volumeAttributesClassProtectionFinalizer);
      if (protectedClass === hasFinalizer) return;
      const nextFinalizers = protectedClass
        ? [...finalizers, volumeAttributesClassProtectionFinalizer]
        : finalizers.filter((finalizer) => finalizer !== volumeAttributesClassProtectionFinalizer);
      const updated = structuredClone(current);
      if (nextFinalizers.length === 0) delete updated.metadata.finalizers;
      else updated.metadata.finalizers = nextFinalizers;
      const saved = await this.store.update(resource, updated, current.metadata.resourceVersion);
      if (saved.metadata.deletionTimestamp !== undefined && nextFinalizers.length === 0) {
        await this.store.delete(resource, undefined, name, saved.metadata.resourceVersion);
      }
    });
  }

  private async reconcileReclaim(
    volumeResource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    claimResource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    signal: AbortSignal,
    snapshot?: { volumes: KubernetesObject[]; claims: KubernetesObject[] },
  ): Promise<void> {
    if (snapshot === undefined) {
      const [volumeList, claimList] = await Promise.all([
        this.store.list(volumeResource), this.store.list(claimResource),
      ]);
      snapshot = { volumes: volumeList.items, claims: claimList.items };
    }
    const { volumes, claims: claimItems } = snapshot;
    const claims = new Map(claimItems.flatMap((claim) => {
      const key = claimKey(claim);
      return key === undefined ? [] : [[key, claim] as const];
    }));

    await this.objects.each(volumes, (volume) => volume, async (volume) => {
      if (signal.aborted) return;
      const name = volumeName(volume);
      if (name === undefined) return;
      if (await this.reconcileDeletionProtection(volumeResource, volume)) return;
      const spec = record(volume.spec) ?? {};
      const status = record(volume.status) ?? {};
      const phase = stringValue(status.phase);
      const claimRef = record(spec.claimRef);
      const reclaimPolicy = stringValue(spec.persistentVolumeReclaimPolicy) ?? "Retain";

      const referencedUID = stringValue(claimRef?.uid);
      if (!referencedUID) {
        if (phase !== "Available") await this.updateVolumePhase(volumeResource, volume, "Available");
        return;
      }

      const claimNamespace = stringValue(claimRef?.namespace);
      const claimName = stringValue(claimRef?.name);
      const claim = claimNamespace === undefined || claimName === undefined
        ? undefined
        : claims.get(`${claimNamespace}/${claimName}`);
      const claimUID = stringValue(claim?.metadata.uid);
      if (claim !== undefined && (referencedUID === undefined || referencedUID === claimUID)) {
        const selectedVolume = persistentVolumeClaimVolumeName(claim);
        if (referencedUID === undefined || selectedVolume === undefined || selectedVolume === "") return;
        if (selectedVolume === name) {
          if (phase !== "Bound") await this.updateVolumePhase(volumeResource, volume, "Bound");
          return;
        }
        const annotations = record(volume.metadata.annotations) ?? {};
        if (!Object.hasOwn(annotations, "pv.kubernetes.io/provisioned-by") || reclaimPolicy !== "Delete") {
          await this.unbindDisplacedVolume(volumeResource, claimResource, volume, claim);
          return;
        }
      }
      if (phase === "Released") {
        if (reclaimPolicy === "Delete") await this.reclaimVolume(volumeResource, volume);
        return;
      }

      const released = phase === "Failed" ? volume : await this.updateVolumePhase(volumeResource, volume, "Released");
      if (reclaimPolicy === "Delete") {
        await this.reclaimVolume(volumeResource, released);
      }
    });
  }

  private async reconcileDeletionProtection(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    volume: KubernetesObject,
  ): Promise<boolean> {
    const name = volumeName(volume);
    const annotations = record(volume.metadata.annotations) ?? {};
    const provisioner = stringValue(annotations["pv.kubernetes.io/provisioned-by"]);
    if (name === undefined || provisioner === undefined || !provisioner.startsWith("kubernetes.io/")) return false;
    const finalizers = stringValues(volume.metadata.finalizers);
    const driver = csiDriverForProvisioner(provisioner);
    const migrated = driver !== provisioner;
    const annotationChanged = migrated ? annotations[migratedToAnnotation] !== driver : Object.hasOwn(annotations, migratedToAnnotation);
    const policy = stringValue(record(volume.spec)?.persistentVolumeReclaimPolicy);
    let next = [...finalizers];
    if (migrated) {
      next = next.filter((entry) => entry !== inTreeDeletionProtectionFinalizer);
    } else {
      next = next.filter((entry) => entry !== externalDeletionProtectionFinalizer);
      if (policy === "Delete" && volume.metadata.deletionTimestamp === undefined && !next.includes(inTreeDeletionProtectionFinalizer)) {
        next.push(inTreeDeletionProtectionFinalizer);
      } else if (policy === "Retain" || policy === "Recycle") {
        next = next.filter((entry) => entry !== inTreeDeletionProtectionFinalizer);
      }
    }
    if (isDeepStrictEqual(next, finalizers) && !annotationChanged) return false;
    const updated = structuredClone(volume);
    if (annotationChanged) {
      const nextAnnotations = stringRecord(updated.metadata.annotations);
      if (migrated) nextAnnotations[migratedToAnnotation] = driver;
      else delete nextAnnotations[migratedToAnnotation];
      updated.metadata.annotations = nextAnnotations;
    }
    if (next.length === 0) delete updated.metadata.finalizers;
    else updated.metadata.finalizers = next;
    const saved = await this.store.update(resource, updated, volume.metadata.resourceVersion);
    if (saved.metadata.deletionTimestamp !== undefined && next.length === 0) {
      await this.deleteVolumeIfPresent(resource, name, saved.metadata.resourceVersion);
    }
    return true;
  }

  private async unbindDisplacedVolume(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    claims: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    volume: KubernetesObject,
    claim: KubernetesObject,
  ): Promise<void> {
    const name = volumeName(volume), namespace = claimNamespace(claim), pvcName = claimName(claim);
    if (name === undefined || namespace === undefined || pvcName === undefined) return;
    const [current, currentClaim] = await Promise.all([
      this.store.get(resource, undefined, name), this.store.get(claims, namespace, pvcName),
    ]);
    if (current === undefined || current.metadata.uid !== volume.metadata.uid || currentClaim === undefined ||
      currentClaim.metadata.uid !== claim.metadata.uid) return;
    const spec = record(current.spec) ?? {}, reference = record(spec.claimRef);
    const selected = persistentVolumeClaimVolumeName(currentClaim);
    if (reference?.uid !== currentClaim.metadata.uid || selected === undefined || selected === "" || selected === name) return;
    const updated = structuredClone(current);
    const annotations = stringRecord(updated.metadata.annotations);
    if (Object.hasOwn(annotations, boundByControllerAnnotation)) {
      const nextSpec = { ...spec };
      delete nextSpec.claimRef;
      updated.spec = nextSpec;
      delete annotations[boundByControllerAnnotation];
      if (Object.keys(annotations).length === 0) delete updated.metadata.annotations;
      else updated.metadata.annotations = annotations;
    } else {
      const nextReference = { ...reference };
      delete nextReference.uid;
      updated.spec = { ...spec, claimRef: nextReference };
    }
    const status: RecordValue = { ...(record(updated.status) ?? {}), phase: "Available" };
    delete status.message;
    updated.status = status;
    preparePersistentVolumeStatus(updated, current);
    await this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async reclaimVolume(resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>, volume: KubernetesObject): Promise<void> {
    const name = volumeName(volume);
    const claims = this.registry.getByPlural("persistentvolumeclaims", "", "v1");
    if (name === undefined || claims === undefined || volume.metadata.uid === undefined) return;
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined || current.metadata.uid !== volume.metadata.uid ||
      stringValue(record(current.spec)?.persistentVolumeReclaimPolicy) !== "Delete") return;
    const spec = record(current.spec) ?? {};
    if (!["Released", "Failed"].includes(stringValue(record(current.status)?.phase) ?? "")) return;
    const reference = record(spec.claimRef);
    const claimName = stringValue(reference?.name), namespace = stringValue(reference?.namespace), uid = stringValue(reference?.uid);
    if (claimName === undefined || namespace === undefined || uid === undefined || uid === "") return;
    const claim = await this.store.get(claims, namespace, claimName);
    const claimVolume = claim === undefined ? undefined : persistentVolumeClaimVolumeName(claim);
    if (claim?.metadata.uid === uid && (claimVolume === undefined || claimVolume === "" || claimVolume === name)) return;
    const annotations = record(current.metadata.annotations) ?? {};
    const provisioner = stringValue(annotations["pv.kubernetes.io/provisioned-by"]);
    if (stringValue(annotations[migratedToAnnotation]) ||
      (provisioner !== undefined && provisioner !== "" && !provisioner.startsWith("kubernetes.io/")) || spec.csi !== undefined) return;
    try {
      if (provisioner !== undefined && provisioner !== "" && provisioner !== "kubernetes.io/host-path") {
        throw new Error("No volume deleter is available for provisioner " + provisioner);
      }
      const path = stringValue(record(spec.hostPath)?.path);
      if (path === undefined) throw new Error("No volume deleter is available for this PersistentVolume source");
      await reclaimHostPath(path);
    } catch (error) {
      if (record(current.status)?.phase !== "Failed") {
        const updated = structuredClone(current);
        updated.status = { ...(record(current.status) ?? {}), phase: "Failed", message: error instanceof Error ? error.message : String(error) };
        preparePersistentVolumeStatus(updated, current);
        await this.store.update(resource, updated, current.metadata.resourceVersion);
        this.onError(error);
      }
      return;
    }
    const finalizers = stringValues(current.metadata.finalizers);
    if (finalizers.includes(inTreeDeletionProtectionFinalizer)) {
      const updated = structuredClone(current);
      const remaining = finalizers.filter((entry) => entry !== inTreeDeletionProtectionFinalizer);
      if (remaining.length === 0) delete updated.metadata.finalizers;
      else updated.metadata.finalizers = remaining;
      const saved = await this.store.update(resource, updated, current.metadata.resourceVersion);
      await this.requestVolumeDeletion(resource, saved);
    } else {
      await this.requestVolumeDeletion(resource, current);
    }
  }

  private async updateVolumePhase(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    volume: KubernetesObject,
    phase: string,
  ): Promise<KubernetesObject> {
    const name = volumeName(volume);
    if (name === undefined) return volume;
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined || current.metadata.uid !== volume.metadata.uid) return volume;
    const status = record(current.status) ?? {};
    if (status.phase === phase) return current;
    const updated = structuredClone(current);
    const updatedStatus: RecordValue = { ...status, phase };
    delete updatedStatus.message;
    updated.status = updatedStatus;
    preparePersistentVolumeStatus(updated, current);
    return this.store.update(resource, updated, current.metadata.resourceVersion);
  }

  private async requestVolumeDeletion(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    volume: KubernetesObject,
  ): Promise<void> {
    const name = volumeName(volume);
    if (name === undefined) return;
    const current = await this.store.get(resource, undefined, name);
    if (current === undefined || current.metadata.uid !== volume.metadata.uid) return;
    const finalizers = stringValues(current.metadata.finalizers);
    if (current.metadata.deletionTimestamp !== undefined) {
      if (finalizers.length === 0) {
        await this.deleteVolumeIfPresent(resource, name, current.metadata.resourceVersion);
      }
      return;
    }
    if (finalizers.length === 0) {
      await this.deleteVolumeIfPresent(resource, name, current.metadata.resourceVersion);
      return;
    }
    const deleting = structuredClone(current);
    deleting.metadata.deletionTimestamp = new Date().toISOString();
    await this.store.update(resource, deleting, current.metadata.resourceVersion);
  }

  private async deleteVolumeIfPresent(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    name: string,
    resourceVersion: string | undefined,
  ): Promise<void> {
    try {
      await this.store.delete(resource, undefined, name, resourceVersion);
    } catch (error) {
      if (record(error)?.reason !== "NotFound") throw error;
    }
  }

  private async assignDefaultStorageClass(
    claimResource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    claim: KubernetesObject,
    storageClassName: string,
  ): Promise<void> {
    const name = claimName(claim);
    const namespace = claimNamespace(claim);
    if (name === undefined || namespace === undefined) return;
    const current = await this.store.get(claimResource, namespace, name);
    if (current === undefined || claimHasStorageClass(current)) return;
    const updated = structuredClone(current);
    updated.spec = { ...(record(current.spec) ?? {}), storageClassName };
    await this.store.update(claimResource, updated, current.metadata.resourceVersion);
  }

  /** Marks the claim for an external provisioner, which starts only when it finds its name here. */
  private async requestProvisioning(
    claimResource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    claim: KubernetesObject,
    provisioner: string,
  ): Promise<void> {
    const driver = csiDriverForProvisioner(provisioner);
    const requested = (candidate: KubernetesObject) =>
      record(candidate.metadata.annotations)?.[storageProvisionerAnnotation] === driver;
    const name = claimName(claim), namespace = claimNamespace(claim);
    if (driver === provisioner && provisioner.startsWith("kubernetes.io/") || requested(claim) ||
      name === undefined || namespace === undefined) return;
    const current = await this.store.get(claimResource, namespace, name);
    if (current === undefined || current.metadata.uid !== claim.metadata.uid || requested(current) ||
      persistentVolumeClaimVolumeName(current) !== undefined) return;
    const updated = structuredClone(current);
    const annotations = stringRecord(updated.metadata.annotations);
    delete annotations[migratedToAnnotation];
    updated.metadata.annotations = { ...annotations,
      [storageProvisionerAnnotation]: driver, [betaStorageProvisionerAnnotation]: driver };
    await this.store.update(claimResource, updated, current.metadata.resourceVersion);
  }

  /** Resets the status of a claim without a usable volume. A claim that was bound before is Lost, any other is Pending. */
  private async markUnbound(
    volumeResource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    claimResource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    claim: KubernetesObject,
  ): Promise<boolean> {
    const phase = bindCompleted(claim) ? "Lost" : "Pending";
    const stale = (candidate: KubernetesObject) => {
      const status = record(candidate.status) ?? {};
      return status.phase !== phase || status.accessModes !== undefined || status.capacity !== undefined ||
        status.currentVolumeAttributesClassName !== undefined;
    };
    const name = claimName(claim), namespace = claimNamespace(claim);
    if (!stale(claim) || name === undefined || namespace === undefined) return false;
    // The claims and volumes were listed separately, so check that the volume is still unusable.
    const current = await this.store.get(claimResource, namespace, name);
    if (current === undefined || current.metadata.uid !== claim.metadata.uid ||
      bindCompleted(current) !== bindCompleted(claim) || !stale(current)) return false;
    const selected = persistentVolumeClaimVolumeName(current);
    const volume = selected === undefined ? undefined : await this.store.get(volumeResource, undefined, selected);
    if (volume !== undefined && canBind(volume, current)) return false;
    const updated = structuredClone(current);
    const status: RecordValue = { ...(record(current.status) ?? {}), phase };
    delete status.accessModes;
    delete status.capacity;
    delete status.currentVolumeAttributesClassName;
    updated.status = status;
    await this.store.update(claimResource, updated, current.metadata.resourceVersion);
    return true;
  }

  private async bindPair(
    volumeResource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    claimResource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    volume: KubernetesObject,
    claim: KubernetesObject,
  ): Promise<void> {
    const volumeObjectName = volumeName(volume);
    const pvcName = claimName(claim);
    const namespace = claimNamespace(claim);
    if (volumeObjectName === undefined || pvcName === undefined || namespace === undefined) return;
    const [currentVolume, currentClaim] = await Promise.all([
      this.store.get(volumeResource, undefined, volumeObjectName),
      this.store.get(claimResource, namespace, pvcName),
    ]);
    if (currentVolume === undefined || currentClaim === undefined || !canBind(currentVolume, currentClaim)) return;
    const selectedNodeName = stringValue(record(currentClaim.metadata.annotations)?.[selectedNodeAnnotation]);
    if (selectedNodeName !== undefined && persistentVolumeClaimVolumeName(currentClaim) === undefined &&
      !volumeReservedForClaim(currentVolume, currentClaim)) {
      const nodeResource = this.registry.getByPlural("nodes", "", "v1");
      const selectedNode = nodeResource === undefined ? undefined : await this.store.get(nodeResource, undefined, selectedNodeName);
      if (selectedNode === undefined || !persistentVolumeNodeAffinityMatches(currentVolume, selectedNode)) return;
    }

    const { volumeSpec: currentVolumeSpec, claimSpec: currentClaimSpec, volumeStatus, claimStatus, reference: volumeClaimReference,
      uid, volumeAnnotations, claimAnnotations, referenceMatches, claimNamesVolume, volumeNeedsUpdate, claimNeedsUpdate,
      desiredAccessModes, desiredCapacity, desiredAttributesClassName, claimIsAlreadyBound } = bindingState(currentVolume, currentClaim, volumeObjectName);
    if (volumeNeedsUpdate) {
      const claimRef: RecordValue = {
        ...(volumeClaimReference ?? {}), apiVersion: "v1", kind: "PersistentVolumeClaim", name: pvcName, namespace,
        ...(uid === undefined ? {} : { uid }),
      };
      const updatedVolume = structuredClone(currentVolume);
      const updatedVolumeAnnotations = { ...volumeAnnotations };
      if (!referenceMatches) updatedVolumeAnnotations[boundByControllerAnnotation] = "yes";
      updatedVolume.metadata.annotations = updatedVolumeAnnotations;
      updatedVolume.spec = { ...currentVolumeSpec, claimRef };
      updatedVolume.status = { ...volumeStatus, phase: "Bound" };
      preparePersistentVolumeStatus(updatedVolume, currentVolume);
      await this.store.update(volumeResource, updatedVolume, currentVolume.metadata.resourceVersion);
    }

    if (claimNeedsUpdate) {
      const updatedClaim = structuredClone(currentClaim);
      const updatedClaimAnnotations: Record<string, string> = {
        ...claimAnnotations,
        [bindCompletedAnnotation]: "yes",
      };
      if (!claimNamesVolume) updatedClaimAnnotations[boundByControllerAnnotation] = "yes";
      updatedClaim.metadata.annotations = updatedClaimAnnotations;
      updatedClaim.spec = { ...currentClaimSpec, volumeName: volumeObjectName };
      const updatedClaimStatus: RecordValue = {
        ...claimStatus,
        phase: "Bound",
        accessModes: desiredAccessModes,
        ...(claimIsAlreadyBound ? {} : { capacity: desiredCapacity }),
      };
      if (desiredAttributesClassName === undefined || desiredAttributesClassName === "") {
        delete updatedClaimStatus.currentVolumeAttributesClassName;
      } else {
        updatedClaimStatus.currentVolumeAttributesClassName = desiredAttributesClassName;
      }
      updatedClaim.status = updatedClaimStatus;
      await this.store.update(claimResource, updatedClaim, currentClaim.metadata.resourceVersion);
    }
  }
}
