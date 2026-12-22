import { runWatchLoop, waitForAbort } from "../storage/watch-loop.js";
import { record } from "../api/json.js";
import { isDeepStrictEqual } from "node:util";
import type { ResourceRegistry } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { preparePersistentVolumeStatus } from "../api/persistent-volume-status.js";
import type { ObjectStore } from "../storage/object-store.js";
import {
  getDefaultStorageClassName,
  persistentVolumeClaimStorageClass,
  persistentVolumeClaimVolumeName,
  persistentVolumeMatchesClaim,
  persistentVolumeNodeAffinityMatches,
  persistentVolumeStorageBytes,
} from "../storage/persistent-volume-matching.js";
import { reclaimHostPath } from "../storage/host-path-reclaim.js";
import { csiDriverForProvisioner } from "../storage/csi-migration.js";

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

function claimReferenceMatches(reference: unknown, claim: KubernetesObject): boolean {
  const candidate = record(reference);
  const name = claimName(claim);
  const namespace = claimNamespace(claim);
  if (candidate === undefined || name === undefined || namespace === undefined) return false;
  if (candidate.name !== name || candidate.namespace !== namespace) return false;
  const referenceUid = stringValue(candidate.uid);
  const uid = stringValue(claim.metadata.uid);
  return referenceUid === undefined || uid === undefined || referenceUid === uid;
}

function bindingState(volume: KubernetesObject, claim: KubernetesObject, volumeName: string) {
  const volumeSpec = record(volume.spec) ?? {}, claimSpec = record(claim.spec) ?? {};
  const volumeStatus = record(volume.status) ?? {}, claimStatus = record(claim.status) ?? {};
  const reference = record(volumeSpec.claimRef), uid = stringValue(claim.metadata.uid);
  const referenceMatches = claimReferenceMatches(reference, claim);
  const volumeAnnotations = stringRecord(volume.metadata.annotations), claimAnnotations = stringRecord(claim.metadata.annotations);
  const existingVolumeName = persistentVolumeClaimVolumeName(claim);
  const bindingInstalledByController = volumeAnnotations["pv.kubernetes.io/bound-by-controller"] === "yes" ||
    reference === undefined && existingVolumeName === undefined;
  const volumeNeedsUpdate = !referenceMatches || uid !== undefined && stringValue(reference?.uid) !== uid || volumeStatus.phase !== "Bound";
  const desiredAccessModes = stringValues(volumeSpec.accessModes);
  const currentAccessModes = stringValues(claimStatus.accessModes);
  const desiredCapacity = record(volumeSpec.capacity) ?? {};
  const currentCapacity = record(claimStatus.capacity) ?? {};
  const desiredAttributesClassName = stringValue(volumeSpec.volumeAttributesClassName);
  const currentAttributesClassName = stringValue(claimStatus.currentVolumeAttributesClassName);
  const claimIsAlreadyBound = claimStatus.phase === "Bound";
  const claimNeedsUpdate = existingVolumeName !== volumeName || !claimIsAlreadyBound ||
    claimAnnotations["pv.kubernetes.io/bind-completed"] !== "yes" ||
    bindingInstalledByController && claimAnnotations["pv.kubernetes.io/bound-by-controller"] !== "yes" ||
    !isDeepStrictEqual([...currentAccessModes].sort(), [...desiredAccessModes].sort()) ||
    currentAttributesClassName !== desiredAttributesClassName ||
    !claimIsAlreadyBound && !isDeepStrictEqual(currentCapacity, desiredCapacity);
  return { volumeSpec, claimSpec, volumeStatus, claimStatus, reference, uid, volumeAnnotations, claimAnnotations,
    bindingInstalledByController, volumeNeedsUpdate, claimNeedsUpdate, desiredAccessModes, desiredCapacity,
    desiredAttributesClassName, claimIsAlreadyBound };
}

export interface PersistentVolumeControllerOptions {
  onError?: (error: unknown) => void;
}

export class PersistentVolumeController {
  private readonly onError: (error: unknown) => void;
  private reconcilePromise?: Promise<void>;
  private dirty = false;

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

    const resync = setInterval(() => { void this.requestReconcile(signal); }, 30_000);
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
    }
  }

  private async watchResource(
    resource: NonNullable<ReturnType<ResourceRegistry["getByPlural"]>>,
    signal: AbortSignal,
  ): Promise<void> {
    await runWatchLoop(this.store, { resource, includeInitialState: true }, signal, {
      onInitial: (changes) => changes.length > 0 ? this.requestReconcile(signal) : undefined,
      onChange: () => this.requestReconcile(signal),
      onReconnect: () => this.requestReconcile(signal),
      onError: this.onError,
    });
  }

  private requestReconcile(signal: AbortSignal): Promise<void> {
    this.dirty = true;
    if (this.reconcilePromise !== undefined) return this.reconcilePromise;
    this.reconcilePromise = (async () => {
      let retryDelayMs = 250;
      while (this.dirty && !signal.aborted) {
        this.dirty = false;
        try {
          await this.reconcile(signal);
          retryDelayMs = 250;
        } catch (error) {
          this.dirty = true;
          this.onError(error);
          await waitForAbort(signal, retryDelayMs);
          retryDelayMs = Math.min(retryDelayMs * 2, 5_000);
        }
      }
    })().finally(() => {
      this.reconcilePromise = undefined;
    });
    return this.reconcilePromise;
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
    let volumesByName: Map<string, KubernetesObject | null> | undefined;
    let claimsByVolume: Map<string, string | null> | undefined;
    let refreshReclaimSnapshot = false;

    for (const claim of claims) {
      if (signal.aborted) return;
      if (claim.metadata.deletionTimestamp !== undefined) continue;
      const claimStatus = record(claim.status) ?? {};
      if (claimStatus.phase === undefined || claimStatus.phase === "") {
        refreshReclaimSnapshot = true;
        const updated = structuredClone(claim);
        updated.status = { ...claimStatus, phase: "Pending" };
        await this.store.update(claimResource, updated, claim.metadata.resourceVersion);
        continue;
      }
      const claimSpec = record(claim.spec) ?? {};
      const selectedVolumeName = persistentVolumeClaimVolumeName(claim);
      const claimAnnotations = record(claim.metadata.annotations) ?? {};
      if (claimSpec.storageClassName === undefined &&
        claimAnnotations["volume.beta.kubernetes.io/storage-class"] === undefined && defaultClassName !== undefined &&
        selectedVolumeName === undefined && stringValue(record(claim.status)?.phase) !== "Bound") {
        refreshReclaimSnapshot = true;
        await this.assignDefaultStorageClass(claimResource, claim, defaultClassName);
        continue;
      }
      const className = persistentVolumeClaimStorageClass(claim);
      const bindingMode = stringValue(record(classes.get(className))?.volumeBindingMode);
      const selectedNodeName = stringValue(claimAnnotations["volume.kubernetes.io/selected-node"]);
      let selectedNode: KubernetesObject | undefined;
      if (bindingMode === "WaitForFirstConsumer" && selectedVolumeName === undefined) {
        if (selectedNodeName === undefined || nodeResource === undefined) continue;
        selectedNode = await this.store.get(nodeResource, undefined, selectedNodeName);
        if (selectedNode === undefined) continue;
      }

      let candidates: KubernetesObject[];
      if (selectedVolumeName !== undefined) {
        if (volumesByName === undefined) {
          volumesByName = new Map();
          for (const volume of volumes) {
            const name = volumeName(volume);
            if (name !== undefined) volumesByName.set(name, volumesByName.has(name) ? null : volume);
          }
        }
        const volume = volumesByName.get(selectedVolumeName);
        if (volume === undefined) continue;
        if (volume !== null && record(volume.status)?.phase === "Bound" && claimStatus.phase === "Bound") {
          const state = bindingState(volume, claim, selectedVolumeName);
          if (!state.volumeNeedsUpdate && !state.claimNeedsUpdate) continue;
        }
        candidates = volume === null ? volumes.filter((item) => volumeName(item) === selectedVolumeName) : [volume];
      } else {
        candidates = volumes.filter((volume) => persistentVolumeMatchesClaim(volume, claim));
        const currentClaimKey = claimKey(claim);
        if (candidates.length > 0 && claimsByVolume === undefined) {
          claimsByVolume = new Map();
          for (const other of claims) {
            if (other.metadata.deletionTimestamp !== undefined) continue;
            const key = claimKey(other), selected = persistentVolumeClaimVolumeName(other);
            if (key === undefined || selected === undefined) continue;
            const previous = claimsByVolume.get(selected);
            claimsByVolume.set(selected, previous === undefined || previous === key ? key : null);
          }
        }
        candidates = candidates.filter((volume) => {
          const candidateName = volumeName(volume);
          if (candidateName === undefined) return false;
          const reservedBy = claimsByVolume?.get(candidateName);
          return reservedBy === undefined || reservedBy === currentClaimKey;
        });
        const reserved = candidates.filter((volume) => claimReferenceMatches(record(volume.spec)?.claimRef, claim));
        if (reserved.length > 0) candidates = reserved;
      }
      candidates = candidates.filter((volume) => persistentVolumeMatchesClaim(volume, claim));
      if (selectedNode !== undefined) {
        candidates = candidates.filter((volume) => persistentVolumeNodeAffinityMatches(volume, selectedNode));
      }
      candidates.sort((left, right) => {
        const leftCapacity = persistentVolumeStorageBytes(left) ?? 0n;
        const rightCapacity = persistentVolumeStorageBytes(right) ?? 0n;
        return leftCapacity === rightCapacity
          ? (volumeName(left) ?? "").localeCompare(volumeName(right) ?? "")
          : leftCapacity < rightCapacity ? -1 : 1;
      });
      const selected = candidates[0];
      if (selected !== undefined) {
        refreshReclaimSnapshot = true;
        await this.bindPair(volumeResource, claimResource, selected, claim);
      }
    }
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

    for (const volumeAttributesClass of classes) {
      if (signal.aborted) return;
      const name = volumeName(volumeAttributesClass);
      if (name === undefined) continue;
      const current = await this.store.get(resource, undefined, name);
      if (current === undefined || stringValue(current.metadata.uid) !== stringValue(volumeAttributesClass.metadata.uid)) continue;
      const finalizers = stringValues(current.metadata.finalizers);
      const protectedClass = referenced.has(name);
      const hasFinalizer = finalizers.includes(volumeAttributesClassProtectionFinalizer);
      if (protectedClass === hasFinalizer) continue;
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
    }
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

    for (const volume of volumes) {
      if (signal.aborted) return;
      const name = volumeName(volume);
      if (name === undefined) continue;
      if (await this.reconcileDeletionProtection(volumeResource, volume)) continue;
      const spec = record(volume.spec) ?? {};
      const status = record(volume.status) ?? {};
      const phase = stringValue(status.phase);
      const claimRef = record(spec.claimRef);
      const reclaimPolicy = stringValue(spec.persistentVolumeReclaimPolicy) ?? "Retain";

      const referencedUID = stringValue(claimRef?.uid);
      if (!referencedUID) {
        if (phase !== "Available") await this.updateVolumePhase(volumeResource, volume, "Available");
        continue;
      }

      const claimNamespace = stringValue(claimRef?.namespace);
      const claimName = stringValue(claimRef?.name);
      const claim = claimNamespace === undefined || claimName === undefined
        ? undefined
        : claims.get(`${claimNamespace}/${claimName}`);
      const claimUID = stringValue(claim?.metadata.uid);
      if (claim !== undefined && (referencedUID === undefined || referencedUID === claimUID)) {
        const selectedVolume = persistentVolumeClaimVolumeName(claim);
        if (referencedUID === undefined || selectedVolume === undefined || selectedVolume === "") continue;
        if (selectedVolume === name) {
          if (phase !== "Bound") await this.updateVolumePhase(volumeResource, volume, "Bound");
          continue;
        }
        const annotations = record(volume.metadata.annotations) ?? {};
        if (!Object.hasOwn(annotations, "pv.kubernetes.io/provisioned-by") || reclaimPolicy !== "Delete") {
          await this.unbindDisplacedVolume(volumeResource, claimResource, volume, claim);
          continue;
        }
      }
      if (phase === "Released") {
        if (reclaimPolicy === "Delete") await this.reclaimVolume(volumeResource, volume);
        continue;
      }

      const released = phase === "Failed" ? volume : await this.updateVolumePhase(volumeResource, volume, "Released");
      if (reclaimPolicy === "Delete") {
        await this.reclaimVolume(volumeResource, released);
      }
    }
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
    const migrationAnnotation = "pv.kubernetes.io/migrated-to";
    const annotationChanged = migrated ? annotations[migrationAnnotation] !== driver : Object.hasOwn(annotations, migrationAnnotation);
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
      if (migrated) nextAnnotations[migrationAnnotation] = driver;
      else delete nextAnnotations[migrationAnnotation];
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
    if (Object.hasOwn(annotations, "pv.kubernetes.io/bound-by-controller")) {
      const nextSpec = { ...spec };
      delete nextSpec.claimRef;
      updated.spec = nextSpec;
      delete annotations["pv.kubernetes.io/bound-by-controller"];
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
    if (stringValue(annotations["pv.kubernetes.io/migrated-to"]) ||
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
    const currentAnnotations = record(current?.metadata.annotations) ?? {};
    if (current === undefined || record(current.spec)?.storageClassName !== undefined ||
      currentAnnotations["volume.beta.kubernetes.io/storage-class"] !== undefined) return;
    const updated = structuredClone(current);
    updated.spec = { ...(record(current.spec) ?? {}), storageClassName };
    await this.store.update(claimResource, updated, current.metadata.resourceVersion);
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
    if (currentVolume === undefined || currentClaim === undefined || !persistentVolumeMatchesClaim(currentVolume, currentClaim)) return;
    const existingVolumeName = persistentVolumeClaimVolumeName(currentClaim);
    if (existingVolumeName !== undefined && existingVolumeName !== volumeObjectName) return;
    const selectedNodeName = stringValue(record(currentClaim.metadata.annotations)?.["volume.kubernetes.io/selected-node"]);
    if (selectedNodeName !== undefined) {
      const nodeResource = this.registry.getByPlural("nodes", "", "v1");
      const selectedNode = nodeResource === undefined ? undefined : await this.store.get(nodeResource, undefined, selectedNodeName);
      if (selectedNode === undefined || !persistentVolumeNodeAffinityMatches(currentVolume, selectedNode)) return;
    }

    const { volumeSpec: currentVolumeSpec, claimSpec: currentClaimSpec, volumeStatus, claimStatus, reference: volumeClaimReference,
      uid, volumeAnnotations, claimAnnotations, bindingInstalledByController, volumeNeedsUpdate, claimNeedsUpdate,
      desiredAccessModes, desiredCapacity, desiredAttributesClassName, claimIsAlreadyBound } = bindingState(currentVolume, currentClaim, volumeObjectName);
    if (volumeNeedsUpdate) {
      const claimRef: RecordValue = {
        ...(volumeClaimReference ?? {}), apiVersion: "v1", kind: "PersistentVolumeClaim", name: pvcName, namespace,
        ...(uid === undefined ? {} : { uid }),
      };
      const updatedVolume = structuredClone(currentVolume);
      const updatedVolumeAnnotations = { ...volumeAnnotations };
      if (bindingInstalledByController) {
        updatedVolumeAnnotations["pv.kubernetes.io/bound-by-controller"] = "yes";
      }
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
        "pv.kubernetes.io/bind-completed": "yes",
      };
      if (bindingInstalledByController) {
        updatedClaimAnnotations["pv.kubernetes.io/bound-by-controller"] = "yes";
      }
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
