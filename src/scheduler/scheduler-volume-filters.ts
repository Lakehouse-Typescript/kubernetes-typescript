import { record } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";
import { ephemeralClaimIsForPod, podVolumeClaimName } from "../storage/ephemeral-volume.js";
import { getDefaultStorageClassName, persistentVolumeClaimStorageClass } from "../storage/persistent-volume-matching.js";
import { csiDriverForProvisioner, translateInTreeVolume, translatedPersistentVolume } from "../storage/csi-migration.js";

export interface VolumeSchedulingState {
  claimsByKey: Map<string, KubernetesObject>;
  volumesByName: Map<string, KubernetesObject>;
  storageClassesByName: Map<string, KubernetesObject>;
  csiDriversByName: Map<string, KubernetesObject>;
  csiNodesByName: Map<string, KubernetesObject>;
  volumeAttachments: KubernetesObject[];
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
    if (plugins.binding && (claim.metadata.deletionTimestamp !== undefined ||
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

export function volumeRestrictionsAllow(
  pod: KubernetesObject, nodeName: string, pods: KubernetesObject[], state: VolumeSchedulingState,
): boolean {
  const namespace = string(pod.metadata.namespace) ?? "default";
  const requested = volumes(pod);
  const exclusive = new Set<string>();
  for (const volume of requested) {
    const name = directClaimName(volume);
    if (name === undefined) continue;
    const modes = record(claimFor(pod, volume, state)?.spec)?.accessModes;
    if (Array.isArray(modes) && modes.includes("ReadWriteOncePod")) exclusive.add(name);
  }
  for (const existing of pods) {
    const assigned = string(record(existing.spec)?.nodeName);
    if (assigned === undefined || existing.metadata.uid === pod.metadata.uid) continue;
    const existingVolumes = volumes(existing);
    if ((string(existing.metadata.namespace) ?? "default") === namespace &&
      existingVolumes.some((volume) => {
        const name = directClaimName(volume);
        return name !== undefined && exclusive.has(name);
      })) return false;
    if (assigned === nodeName && requested.some((volume) => existingVolumes.some((other) => inlineConflict(volume, other)))) return false;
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

export function nodeVolumeLimitsAllow(
  pod: KubernetesObject, nodeName: string, pods: KubernetesObject[], state: VolumeSchedulingState, checkMissingDriver: boolean,
): boolean {
  const csiNode = state.csiNodesByName.get(nodeName);
  const newVolumes = new Map<string, string>();
  for (const volume of volumes(pod)) {
    if ((record(volume.persistentVolumeClaim) !== undefined || record(volume.ephemeral) !== undefined) &&
      claimFor(pod, volume, state) === undefined) return false;
    const csi = csiVolume(pod, volume, state);
    if (csi !== undefined) newVolumes.set(volumeKey(csi.driver, csi.handle), csi.driver);
  }
  if (newVolumes.size === 0) return true;
  const rawDrivers = record(csiNode?.spec)?.drivers;
  const drivers = (Array.isArray(rawDrivers) ? rawDrivers : []).map(record)
    .filter((driver): driver is Record<string, unknown> => driver !== undefined);
  if (checkMissingDriver) {
    for (const driver of new Set(newVolumes.values())) {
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
  for (const key of attached.keys()) newVolumes.delete(key);
  const counts = new Map<string, number>();
  for (const driver of [...attached.values(), ...newVolumes.values()]) counts.set(driver, (counts.get(driver) ?? 0) + 1);
  for (const driver of new Set(newVolumes.values())) {
    const limit = limits.get(driver);
    if (limit !== undefined && (counts.get(driver) ?? 0) > limit) return false;
  }
  return true;
}
