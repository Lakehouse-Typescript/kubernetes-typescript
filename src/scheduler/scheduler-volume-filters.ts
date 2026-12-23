import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { ephemeralClaimIsForPod, podVolumeClaimName } from "../storage/ephemeral-volume.js";
import { getDefaultStorageClassName, persistentVolumeClaimStorageClass } from "../storage/persistent-volume-matching.js";
import { csiDriverForProvisioner, isMigratableInTreeVolume, translateInTreeVolume, translatedPersistentVolume } from "../storage/csi-migration.js";

export interface VolumeSchedulingState {
  claimsByKey: Map<string, KubernetesObject>;
  volumesByName: Map<string, KubernetesObject>;
  storageClassesByName: Map<string, KubernetesObject>;
  csiDriversByName: Map<string, KubernetesObject>;
  csiNodesByName: Map<string, KubernetesObject>;
  volumeAttachments: KubernetesObject[];
}

export interface PodVolumeRestrictions {
  requested: Array<Record<string, unknown>>;
  hasInlineVolumes: boolean;
  exclusiveConflict: boolean;
}

export interface NodeVolumeRequest {
  volumes: ReadonlyMap<string, string>;
  drivers: ReadonlySet<string>;
}

const storageVersions = new WeakMap<VolumeSchedulingState, number>();

// Cached handles depend on the current claims, volumes and attachments.
export function volumeStorageChanged(state: VolumeSchedulingState): void {
  storageVersions.set(state, (storageVersions.get(state) ?? 0) + 1);
}

function countAttachedVolumes(volumes: ReadonlyMap<string, string>): ReadonlyMap<string, number> {
  const counts = new Map<string, number>();
  for (const driver of volumes.values()) counts.set(driver, (counts.get(driver) ?? 0) + 1);
  return counts;
}

const topologyLabels = [
  "failure-domain.beta.kubernetes.io/zone", "failure-domain.beta.kubernetes.io/region",
  "topology.kubernetes.io/zone", "topology.kubernetes.io/region",
];

function string(value: unknown): string | undefined {
  return typeof value === "string" && value !== "" ? value : undefined;
}

function volumes(pod: KubernetesObject): Array<Record<string, unknown>> {
  const raw = record(pod.spec)?.volumes;
  return (Array.isArray(raw) ? raw : []).map(record).filter((volume): volume is Record<string, unknown> => volume !== undefined);
}

function claimFor(pod: KubernetesObject, volume: Record<string, unknown>, state: VolumeSchedulingState): KubernetesObject | undefined {
  const name = podVolumeClaimName(pod, volume);
  if (name === undefined) return undefined;
  const claim = state.claimsByKey.get((string(pod.metadata.namespace) ?? "default") + "/" + name);
  if (claim !== undefined && record(volume.ephemeral) !== undefined && !ephemeralClaimIsForPod(claim, pod)) return undefined;
  return claim;
}

function directClaimName(volume: Record<string, unknown>): string | undefined {
  return string(record(volume.persistentVolumeClaim)?.claimName);
}

export class VolumePodIndex {
  private byNode: Map<string, KubernetesObject[]> | undefined;
  private byClaim: Map<string, Map<string, KubernetesObject[]>> | undefined;
  private positions = new WeakMap<KubernetesObject, number>();
  private claimChecks = 0;
  private nodeVersions = new Map<string, number>();
  private countsByVolumes = new WeakMap<ReadonlyMap<string, string>, ReadonlyMap<string, number>>();
  private attachedByState: WeakMap<VolumeSchedulingState, {
    version: number; nodes: Map<string, { version: number; volumes: Map<string, string> }>;
  }> | undefined;

  constructor(private readonly pods: KubernetesObject[]) {}

  shouldIndexClaims(): boolean {
    // Short scheduling runs can scan once without building a claim index.
    return this.byClaim !== undefined || ++this.claimChecks >= 4;
  }

  forNode(name: string): readonly KubernetesObject[] {
    if (this.byNode === undefined) {
      this.byNode = new Map();
      this.positions = new WeakMap();
      for (let position = 0; position < this.pods.length; position++) {
        const pod = this.pods[position];
        if (pod === undefined) continue;
        const node = record(pod.spec)?.nodeName;
        if (typeof node !== "string") continue;
        const group = this.byNode.get(node);
        if (group === undefined) this.byNode.set(node, [pod]);
        else group.push(pod);
        this.positions.set(pod, position);
      }
    }
    return this.byNode.get(name) ?? [];
  }

  forClaim(namespace: string, name: string): Iterable<KubernetesObject> {
    if (this.byClaim === undefined) {
      this.byClaim = new Map();
      for (const pod of this.pods) this.changeClaims(pod, true);
    }
    return this.byClaim.get(namespace)?.get(name) ?? [];
  }

  attachedForNode(name: string, state: VolumeSchedulingState): ReadonlyMap<string, string> {
    this.attachedByState ??= new WeakMap();
    const version = storageVersions.get(state) ?? 0;
    let cache = this.attachedByState.get(state);
    if (cache === undefined || cache.version !== version) {
      cache = { version, nodes: new Map() };
      this.attachedByState.set(state, cache);
    }
    const nodeVersion = this.nodeVersions.get(name) ?? 0;
    let entry = cache.nodes.get(name);
    if (entry === undefined || entry.version !== nodeVersion) {
      entry = { version: nodeVersion, volumes: attachedVolumesForNode(name, this.forNode(name), state) };
      cache.nodes.set(name, entry);
    }
    return entry.volumes;
  }

  countsForAttachments(volumes: ReadonlyMap<string, string>): ReadonlyMap<string, number> {
    let counts = this.countsByVolumes.get(volumes);
    if (counts === undefined) {
      counts = countAttachedVolumes(volumes);
      this.countsByVolumes.set(volumes, counts);
    }
    return counts;
  }

  private clearNodeIndex(): void {
    this.byNode = undefined;
    this.attachedByState = undefined;
    this.nodeVersions.clear();
  }

  /** Takes a new version of a Pod whose node and volumes are the same. */
  replace(previous: KubernetesObject, next: KubernetesObject): void {
    const node = string(record(previous.spec)?.nodeName);
    if (node === undefined) return;
    const swap = (group: KubernetesObject[] | undefined): void => {
      const index = group?.indexOf(previous) ?? -1;
      if (group !== undefined && index >= 0) group[index] = next;
    };
    if (this.byNode !== undefined) {
      swap(this.byNode.get(node));
      const position = this.positions.get(previous);
      if (position !== undefined) this.positions.set(next, position);
    }
    const claims = this.byClaim?.get(string(previous.metadata.namespace) ?? "default");
    if (claims === undefined) return;
    for (const volume of volumes(previous)) swap(claims.get(directClaimName(volume) ?? ""));
  }

  update(previous: KubernetesObject | undefined, next: KubernetesObject | undefined, position?: number): void {
    if (previous !== undefined && position !== undefined && this.pods[position] !== previous) {
      this.clearNodeIndex();
      this.byClaim = undefined;
      return;
    }
    if (this.byClaim !== undefined) {
      if (previous !== undefined) this.changeClaims(previous, false);
      if (next !== undefined) this.changeClaims(next, true);
    }
    const oldNode = record(previous?.spec)?.nodeName, newNode = record(next?.spec)?.nodeName;
    if (this.attachedByState !== undefined) {
      if (typeof oldNode === "string") this.nodeVersions.set(oldNode, (this.nodeVersions.get(oldNode) ?? 0) + 1);
      if (typeof newNode === "string" && newNode !== oldNode) this.nodeVersions.set(newNode, (this.nodeVersions.get(newNode) ?? 0) + 1);
    }
    if (this.byNode === undefined) return;
    if (typeof oldNode !== "string" && typeof newNode !== "string") return;
    const slot = previous === undefined ? this.pods.length : position ?? this.positions.get(previous);
    if (slot === undefined) { this.clearNodeIndex(); return; }
    if (previous !== undefined && typeof oldNode === "string") {
      const group = this.byNode.get(oldNode), index = group?.indexOf(previous) ?? -1;
      if (group === undefined || index < 0) { this.clearNodeIndex(); return; }
      group.splice(index, 1);
      if (group.length === 0) this.byNode.delete(oldNode);
      this.positions.delete(previous);
    }
    if (next === undefined || typeof newNode !== "string") return;
    this.positions.set(next, slot);
    const group = this.byNode.get(newNode);
    if (group === undefined) { this.byNode.set(newNode, [next]); return; }
    let low = 0, high = group.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if ((this.positions.get(group[middle]!) ?? Number.POSITIVE_INFINITY) < slot) low = middle + 1;
      else high = middle;
    }
    group.splice(low, 0, next);
  }

  private changeClaims(pod: KubernetesObject, add: boolean): void {
    if (this.byClaim === undefined || string(record(pod.spec)?.nodeName) === undefined) return;
    const raw = record(pod.spec)?.volumes;
    if (!Array.isArray(raw) || raw.length === 0) return;
    const namespace = string(pod.metadata.namespace) ?? "default";
    let claims = this.byClaim.get(namespace);
    for (const volume of volumes(pod)) {
      const name = directClaimName(volume);
      if (name === undefined) continue;
      if (claims === undefined) {
        if (!add) return;
        claims = new Map();
        this.byClaim.set(namespace, claims);
      }
      const group = claims.get(name);
      if (add) {
        if (group === undefined) claims.set(name, [pod]);
        else if (group.at(-1) !== pod) group.push(pod);
      } else if (group !== undefined) {
        const index = group.indexOf(pod);
        if (index >= 0) group.splice(index, 1);
        if (group.length === 0) claims.delete(name);
      }
    }
    if (claims?.size === 0) this.byClaim.delete(namespace);
  }
}

function boundVolume(claim: KubernetesObject, state: VolumeSchedulingState): KubernetesObject | undefined {
  const name = string(record(claim.spec)?.volumeName);
  return name === undefined ? undefined : state.volumesByName.get(name);
}

function delayedBinding(claim: KubernetesObject, state: VolumeSchedulingState): boolean {
  const claimSpec = record(claim.spec) ?? {};
  const annotations = record(claim.metadata.annotations) ?? {};
  const hasStorageClass = claimSpec.storageClassName !== undefined ||
    annotations["volume.beta.kubernetes.io/storage-class"] !== undefined;
  if (!hasStorageClass && getDefaultStorageClassName([...state.storageClassesByName.values()]) !== undefined) return true;
  const storageClass = state.storageClassesByName.get(persistentVolumeClaimStorageClass(claim));
  return record(storageClass)?.volumeBindingMode === "WaitForFirstConsumer";
}

export function volumeClaimFullyBound(claim: KubernetesObject): boolean {
  return string(record(claim.spec)?.volumeName) !== undefined &&
    Object.hasOwn(record(claim.metadata.annotations) ?? {}, "pv.kubernetes.io/bind-completed");
}

export function volumePreFilterAllows(
  pod: KubernetesObject,
  state: VolumeSchedulingState,
  plugins: { binding: boolean; restrictions: boolean; zone: boolean },
): boolean {
  for (const volume of volumes(pod)) {
    const direct = record(volume.persistentVolumeClaim) !== undefined;
    const ephemeral = record(volume.ephemeral) !== undefined;
    if (!(direct && (plugins.binding || plugins.restrictions || plugins.zone) || ephemeral && plugins.binding)) continue;
    const claim = claimFor(pod, volume, state);
    if (claim === undefined) return false;
    const name = string(record(claim.spec)?.volumeName);
    if (plugins.binding && (claim.metadata.deletionTimestamp !== undefined || record(claim.status)?.phase === "Lost" ||
      !volumeClaimFullyBound(claim) && (name !== undefined || !delayedBinding(claim, state)))) return false;
    if (plugins.zone && direct) {
      if (name === undefined && !delayedBinding(claim, state)) return false;
      if (name !== undefined && !state.volumesByName.has(name)) return false;
    }
  }
  return true;
}

function inlineConflict(left: Record<string, unknown>, right: Record<string, unknown>): boolean {
  const gce = record(left.gcePersistentDisk), otherGce = record(right.gcePersistentDisk);
  if (gce !== undefined && otherGce !== undefined && string(gce.pdName) !== undefined &&
    gce.pdName === otherGce.pdName && !(gce.readOnly === true && otherGce.readOnly === true)) return true;
  const aws = record(left.awsElasticBlockStore), otherAws = record(right.awsElasticBlockStore);
  if (aws !== undefined && otherAws !== undefined && string(aws.volumeID) !== undefined && aws.volumeID === otherAws.volumeID) return true;
  const iscsi = record(left.iscsi), otherIscsi = record(right.iscsi);
  if (iscsi !== undefined && otherIscsi !== undefined && string(iscsi.iqn) !== undefined &&
    iscsi.iqn === otherIscsi.iqn && !(iscsi.readOnly === true && otherIscsi.readOnly === true)) return true;
  const rbd = record(left.rbd), otherRbd = record(right.rbd);
  if (rbd === undefined || otherRbd === undefined || rbd.pool !== otherRbd.pool || rbd.image !== otherRbd.image ||
    string(rbd.image) === undefined || rbd.readOnly === true && otherRbd.readOnly === true) return false;
  const monitors = Array.isArray(rbd.monitors) ? rbd.monitors : [];
  const otherMonitors = Array.isArray(otherRbd.monitors) ? otherRbd.monitors : [];
  return monitors.some((monitor) => otherMonitors.includes(monitor));
}

function hasInlineConflictSource(volume: Record<string, unknown>): boolean {
  return string(record(volume.gcePersistentDisk)?.pdName) !== undefined ||
    string(record(volume.awsElasticBlockStore)?.volumeID) !== undefined ||
    string(record(volume.iscsi)?.iqn) !== undefined ||
    string(record(volume.rbd)?.image) !== undefined;
}

export function volumeChecksForPod(pod: KubernetesObject): { restrictions: boolean; nodeLimits: boolean; zone: boolean } {
  const raw = record(pod.spec)?.volumes;
  let restrictions = false, nodeLimits = false, zone = false;
  for (const item of Array.isArray(raw) ? raw : []) {
    const volume = record(item);
    if (volume === undefined) continue;
    const direct = record(volume.persistentVolumeClaim) !== undefined;
    restrictions ||= direct || hasInlineConflictSource(volume);
    nodeLimits ||= direct || record(volume.ephemeral) !== undefined ||
      isMigratableInTreeVolume(volume) || record(volume.csi) !== undefined;
    zone ||= direct;
    if (restrictions && nodeLimits && zone) break;
  }
  return { restrictions, nodeLimits, zone };
}

export function volumeRestrictionsForPod(
  pod: KubernetesObject, pods: readonly KubernetesObject[], state: VolumeSchedulingState,
  indexForVolumes?: () => VolumePodIndex,
): PodVolumeRestrictions {
  const requested = volumes(pod);
  const exclusive = new Set<string>();
  for (const volume of requested) {
    const name = directClaimName(volume);
    if (name === undefined) continue;
    const modes = record(claimFor(pod, volume, state)?.spec)?.accessModes;
    if (Array.isArray(modes) && modes.includes("ReadWriteOncePod")) exclusive.add(name);
  }
  const hasInlineVolumes = requested.some(hasInlineConflictSource);
  const result = { requested, hasInlineVolumes, exclusiveConflict: false };
  if (exclusive.size === 0) return result;
  const namespace = string(pod.metadata.namespace) ?? "default";
  const index = indexForVolumes?.();
  if (index?.shouldIndexClaims()) {
    for (const name of exclusive) {
      for (const existing of index.forClaim(namespace, name)) {
        if (existing.metadata.uid !== pod.metadata.uid) {
          result.exclusiveConflict = true;
          return result;
        }
      }
    }
    return result;
  }
  for (const existing of pods) {
    const assigned = string(record(existing.spec)?.nodeName);
    if (assigned === undefined || existing.metadata.uid === pod.metadata.uid ||
      (string(existing.metadata.namespace) ?? "default") !== namespace) continue;
    if (volumes(existing).some((volume) => {
      const name = directClaimName(volume);
      return name !== undefined && exclusive.has(name);
    })) {
      result.exclusiveConflict = true;
      break;
    }
  }
  return result;
}

export function volumeRestrictionsAllow(
  pod: KubernetesObject, nodeName: string, pods: readonly KubernetesObject[], state: VolumeSchedulingState,
  restrictions: PodVolumeRestrictions = volumeRestrictionsForPod(pod, pods, state),
): boolean {
  if (restrictions.exclusiveConflict) return false;
  if (!restrictions.hasInlineVolumes) return true;
  for (const existing of pods) {
    if (string(record(existing.spec)?.nodeName) !== nodeName || existing.metadata.uid === pod.metadata.uid) continue;
    const existingVolumes = volumes(existing);
    if (restrictions.requested.some((volume) => existingVolumes.some((other) => inlineConflict(volume, other)))) return false;
  }
  return true;
}

export function volumeZoneAllows(pod: KubernetesObject, node: KubernetesObject, state: VolumeSchedulingState): boolean {
  const nodeLabels = record(node.metadata.labels) ?? {};
  if (!topologyLabels.some((key) => Object.hasOwn(nodeLabels, key))) return true;
  for (const volume of volumes(pod)) {
    if (directClaimName(volume) === undefined) continue;
    const claim = claimFor(pod, volume, state);
    if (claim === undefined) return false;
    const pv = boundVolume(claim, state);
    if (pv === undefined) {
      if (delayedBinding(claim, state)) continue;
      return false;
    }
    const labels = record(pv.metadata.labels) ?? {};
    for (const key of topologyLabels) {
      const value = string(labels[key]);
      if (value === undefined) continue;
      const translated = key.replace("failure-domain.beta.kubernetes.io/", "topology.kubernetes.io/");
      const nodeValue = string(nodeLabels[key]) ?? string(nodeLabels[translated]);
      if (nodeValue === undefined || !value.split("__").includes(nodeValue)) return false;
    }
  }
  return true;
}

function csiVolume(
  pod: KubernetesObject, volume: Record<string, unknown>, state: VolumeSchedulingState,
): { driver: string; handle: string } | undefined {
  const claim = claimFor(pod, volume, state);
  if (claim === undefined) {
    const name = string(volume.name);
    if (name === undefined) return undefined;
    try {
      const csi = translateInTreeVolume(volume, undefined, { name, namespace: string(pod.metadata.namespace) ?? "default" })?.csi;
      const driver = string(csi?.driver), handle = string(csi?.volumeHandle);
      return driver === undefined || handle === undefined ? undefined : { driver, handle };
    } catch {
      return undefined;
    }
  }
  const pv = boundVolume(claim, state);
  if (pv !== undefined) {
    let csi: Record<string, unknown> | undefined;
    try {
      csi = record(translatedPersistentVolume(pv)?.spec?.csi);
    } catch {
      return undefined;
    }
    const driver = string(csi?.driver), handle = string(csi?.volumeHandle);
    return driver === undefined || handle === undefined ? undefined : { driver, handle };
  }
  const storageClass = state.storageClassesByName.get(persistentVolumeClaimStorageClass(claim));
  const provisioner = string(record(storageClass)?.provisioner);
  const driver = provisioner === undefined ? undefined : csiDriverForProvisioner(provisioner);
  const name = string(claim.metadata.name);
  if (driver === undefined || name === undefined || driver === "kubernetes.io/no-provisioner") return undefined;
  return { driver, handle: "claim:" + (string(claim.metadata.namespace) ?? "default") + "/" + name };
}

function volumeKey(driver: string, handle: string): string {
  return driver + "/" + handle;
}

function attachedVolumesForNode(
  nodeName: string, pods: readonly KubernetesObject[], state: VolumeSchedulingState,
): Map<string, string> {
  const attached = new Map<string, string>();
  for (const existing of pods) {
    if (record(existing.spec)?.nodeName !== nodeName) continue;
    for (const volume of volumes(existing)) {
      const csi = csiVolume(existing, volume, state);
      if (csi !== undefined) attached.set(volumeKey(csi.driver, csi.handle), csi.driver);
    }
  }
  for (const attachment of state.volumeAttachments) {
    const spec = record(attachment.spec) ?? {};
    if (spec.nodeName !== nodeName) continue;
    const driver = string(spec.attacher);
    const volumeName = string(record(spec.source)?.persistentVolumeName);
    let csi = record(record(record(spec.source)?.inlineVolumeSpec)?.csi);
    if (volumeName !== undefined) {
      const volume = state.volumesByName.get(volumeName);
      try {
        csi = record(volume === undefined ? undefined : translatedPersistentVolume(volume)?.spec?.csi);
      } catch {
        continue;
      }
    }
    const handle = string(csi?.volumeHandle);
    if (driver !== undefined && handle !== undefined) attached.set(volumeKey(driver, handle), driver);
  }
  return attached;
}

export function nodeVolumeRequestForPod(pod: KubernetesObject, state: VolumeSchedulingState): NodeVolumeRequest | null {
  const newVolumes = new Map<string, string>();
  for (const volume of volumes(pod)) {
    if ((record(volume.persistentVolumeClaim) !== undefined || record(volume.ephemeral) !== undefined) &&
      claimFor(pod, volume, state) === undefined) return null;
    const csi = csiVolume(pod, volume, state);
    if (csi !== undefined) newVolumes.set(volumeKey(csi.driver, csi.handle), csi.driver);
  }
  return { volumes: newVolumes, drivers: new Set(newVolumes.values()) };
}

export function nodeVolumeLimitsAllow(
  pod: KubernetesObject, nodeName: string, pods: KubernetesObject[], state: VolumeSchedulingState, checkMissingDriver: boolean,
  indexForVolumes?: () => VolumePodIndex, requestForPod?: () => NodeVolumeRequest | null,
): boolean {
  const csiNode = state.csiNodesByName.get(nodeName);
  if (csiNode === undefined && (!checkMissingDriver || state.csiDriversByName.size === 0)) {
    for (const volume of volumes(pod)) {
      if ((record(volume.persistentVolumeClaim) !== undefined || record(volume.ephemeral) !== undefined) &&
        claimFor(pod, volume, state) === undefined) return false;
    }
    return true;
  }
  const request = requestForPod === undefined ? nodeVolumeRequestForPod(pod, state) : requestForPod();
  if (request === null) return false;
  if (request.volumes.size === 0) return true;
  const rawDrivers = record(csiNode?.spec)?.drivers;
  const drivers = (Array.isArray(rawDrivers) ? rawDrivers : []).map(record)
    .filter((driver): driver is Record<string, unknown> => driver !== undefined);
  if (checkMissingDriver) {
    for (const driver of request.drivers) {
      if (record(state.csiDriversByName.get(driver)?.spec)?.preventPodSchedulingIfMissing === true &&
        !drivers.some((entry) => entry.name === driver)) return false;
    }
  }
  const limits = new Map<string, number>();
  for (const driver of drivers) {
    const name = string(driver.name), count = record(driver.allocatable)?.count;
    if (name !== undefined && typeof count === "number" && Number.isInteger(count)) limits.set(name, count);
  }
  if (limits.size === 0) return true;
  const index = indexForVolumes?.();
  const attached = index?.attachedForNode(nodeName, state) ?? attachedVolumesForNode(nodeName, pods, state);
  let counts: ReadonlyMap<string, number> | undefined;
  let added: Map<string, number> | undefined;
  for (const [key, driver] of request.volumes) {
    const limit = limits.get(driver);
    if (limit === undefined || attached.has(key)) continue;
    counts ??= index?.countsForAttachments(attached) ?? countAttachedVolumes(attached);
    const count = (added?.get(driver) ?? 0) + 1;
    if ((counts.get(driver) ?? 0) + count > limit) return false;
    if (request.volumes.size > 1) {
      added ??= new Map();
      added.set(driver, count);
    }
  }
  return true;
}
