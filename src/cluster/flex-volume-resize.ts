import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { record, records } from "../api/json.js";
import type { ResourceDefinition } from "../api/resources.js";
import type { KubernetesObject } from "../api/types.js";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import type { ObjectStore } from "../storage/object-store.js";
import { persistentVolumeClaimStorageClass } from "../storage/persistent-volume-matching.js";
import { FlexVolumeDrivers, flexVolumeOptions } from "../storage/flex-volume.js";

const preResize = "volume.alpha.kubernetes.io/pre-resize-capacity";
const resizer = "volume.kubernetes.io/storage-resizer";
const noNodeResize = "volume.kubernetes.io/node-expansion-not-required";
const resizeConditions = new Set(["Resizing", "FileSystemResizePending", "ControllerResizeError", "NodeResizeError"]);

function conditions(status: Record<string, unknown>, next?: Record<string, unknown>): Record<string, unknown>[] {
  const result = records(status.conditions).filter((condition) => !resizeConditions.has(String(condition.type)));
  if (next !== undefined) result.push({ ...next, status: "True", lastTransitionTime: new Date().toISOString() });
  return result;
}

export async function reconcileFlexVolumeResize(input: {
  store: ObjectStore;
  claims: ResourceDefinition;
  volumes: ResourceDefinition;
  classes: ResourceDefinition;
  claim: KubernetesObject;
  volume: KubernetesObject;
  drivers: FlexVolumeDrivers;
  signal: AbortSignal;
}): Promise<void> {
  const { store, claims, volumes, classes, claim, volume, drivers, signal } = input;
  const source = record(volume.spec?.flexVolume);
  const driverName = typeof source?.driver === "string" ? source.driver : undefined;
  const name = volume.metadata.name;
  const ref = record(volume.spec?.claimRef);
  if (source === undefined || driverName === undefined || name === undefined || claim.metadata.deletionTimestamp !== undefined ||
    ref === undefined || ref.name !== claim.metadata.name || ref.namespace !== claim.metadata.namespace ||
    (ref.uid !== undefined && ref.uid !== claim.metadata.uid)) return;
  const requested = parseResourceQuantity(record(record(claim.spec?.resources)?.requests)?.storage, "storage");
  const status = record(claim.status) ?? {};
  const current = parseResourceQuantity(record(status.capacity)?.storage, "storage");
  const capacity = parseResourceQuantity(record(volume.spec?.capacity)?.storage, "storage");
  if (requested === undefined || current === undefined || capacity === undefined || current <= 0n) return;
  if (requested <= current) {
    if (current >= capacity && Object.hasOwn(volume.metadata.annotations ?? {}, preResize)) {
      const annotations = { ...volume.metadata.annotations };
      delete annotations[preResize];
      await store.update(volumes, { ...volume, metadata: { ...volume.metadata, annotations } }, volume.metadata.resourceVersion);
    }
    return;
  }
  if (status.allocatedResourceStatuses !== undefined && record(status.allocatedResourceStatuses)?.storage === "NodeResizeInProgress") return;
  const className = persistentVolumeClaimStorageClass(claim);
  if (className === "") return;
  const storageClass = await store.get(classes, undefined, className);
  if (storageClass?.allowVolumeExpansion !== true) return;
  const driver = await drivers.get(driverName);
  const capabilities = await driver.initialize(signal);
  if (capacity >= requested && record(status.allocatedResourceStatuses)?.storage === "NodeResizePending") return;
  const annotations: Record<string, string> = { ...claim.metadata.annotations, [resizer]: driverName };
  delete annotations[noNodeResize];
  const progress = { ...claim, metadata: { ...claim.metadata, annotations }, status: {
    ...status,
    allocatedResources: { ...record(status.allocatedResources), storage: requested.toString() },
    allocatedResourceStatuses: { ...record(status.allocatedResourceStatuses), storage: "ControllerResizeInProgress" },
    conditions: conditions(status, { type: "Resizing" }),
  } };
  const currentClaim = await store.update(claims, progress, claim.metadata.resourceVersion);
  if (capacity < requested) {
    try {
      const spec = { driver: driverName, name, source, readOnly: false };
      await driver.volumeName(spec, signal);
      const deviceMountPath = join(...driverName.split("/"), "mounts", name);
      await driver.call("expandvolume", [JSON.stringify(flexVolumeOptions(spec)), deviceMountPath, requested.toString(), current.toString()], signal);
    } catch (error) {
      if (!signal.aborted) {
        const failed = record(currentClaim.status) ?? {};
        await store.update(claims, { ...currentClaim, status: { ...failed,
          allocatedResourceStatuses: { ...record(failed.allocatedResourceStatuses), storage: "ControllerResizeFailed" },
          conditions: conditions(failed, { type: "ControllerResizeError", message: error instanceof Error ? error.message : String(error) }),
        } }, currentClaim.metadata.resourceVersion);
      }
      throw error;
    }
  }
  const expanded = capacity > requested ? capacity : requested;
  const volumeAnnotations = { ...volume.metadata.annotations };
  if (capabilities.requiresFSResize) volumeAnnotations[preResize] ??= current.toString();
  const updatedVolume = { ...volume, metadata: { ...volume.metadata, annotations: volumeAnnotations },
    spec: { ...volume.spec, capacity: { ...record(volume.spec?.capacity), storage: expanded.toString() } } };
  if (!isDeepStrictEqual(volume, updatedVolume)) await store.update(volumes, updatedVolume, volume.metadata.resourceVersion);
  const currentStatus = record(currentClaim.status) ?? {};
  const nextAnnotations = { ...currentClaim.metadata.annotations };
  const nextStatus: Record<string, unknown> = { ...currentStatus };
  if (capabilities.requiresFSResize) {
    nextStatus.allocatedResourceStatuses = { ...record(currentStatus.allocatedResourceStatuses), storage: "NodeResizePending" };
    nextStatus.conditions = conditions(currentStatus, { type: "FileSystemResizePending", message: "Waiting for the node to resize the filesystem" });
  } else {
    nextAnnotations[noNodeResize] = "true";
    nextStatus.capacity = { ...record(currentStatus.capacity), storage: expanded.toString() };
    const allocated = { ...record(currentStatus.allocatedResources) }, statuses = { ...record(currentStatus.allocatedResourceStatuses) };
    delete allocated.storage;
    delete statuses.storage;
    nextStatus.allocatedResources = allocated;
    nextStatus.allocatedResourceStatuses = statuses;
    nextStatus.conditions = conditions(currentStatus);
  }
  await store.update(claims, { ...currentClaim, metadata: { ...currentClaim.metadata, annotations: nextAnnotations }, status: nextStatus },
    currentClaim.metadata.resourceVersion);
}
