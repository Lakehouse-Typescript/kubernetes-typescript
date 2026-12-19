import { record } from "./json.js";
import type { StatusCause } from "./types.js";

function dnsLabel(value: string): boolean {
  return value.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
}

function hostPort(value: string): boolean {
  return /^[^:[\]]*:[^:[\]]*$/.test(value) || /^\[[^[\]]*\]:[^:[\]]*$/.test(value);
}

export function validateLegacyVolumeSources(spec: Record<string, unknown>, field: string, causes: StatusCause[], persistent: boolean): void {
  const required: Record<string, string[]> = {
    glusterfs: ["endpoints", "path"], rbd: ["monitors", "image"], cephfs: ["monitors"],
    photonPersistentDisk: ["pdID"], scaleIO: ["gateway", "system", "volumeName"], quobyte: ["registry", "volume"],
  };
  for (const [kind, fields] of Object.entries(required)) {
    const source = record(spec[kind]);
    if (source === undefined) continue;
    for (const key of fields) {
      const value = source[key];
      if (!(Array.isArray(value) ? value.length > 0 : typeof value === "string" && value.length > 0)) {
        causes.push({ reason: "FieldValueRequired", message: "Required value", field: `${field}.${kind}.${key}` });
      }
    }
  }
  const gluster = record(spec.glusterfs);
  if (persistent && gluster?.endpointsNamespace != null &&
    (typeof gluster.endpointsNamespace !== "string" || !dnsLabel(gluster.endpointsNamespace))) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a valid namespace name", field: field + ".glusterfs.endpointsNamespace" });
  }
  const quobyte = record(spec.quobyte);
  if (typeof quobyte?.registry === "string" && quobyte.registry !== "") {
    if (typeof quobyte.tenant === "string" && Buffer.byteLength(quobyte.tenant) >= 65) {
      causes.push({ reason: "FieldValueRequired", message: "must be a UUID and may not exceed a length of 64 characters", field: field + ".quobyte.tenant" });
    } else if (quobyte.registry.split(",").some((pair) => !hostPort(pair))) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a host:port pair or multiple pairs separated by commas", field: field + ".quobyte.registry" });
    }
  }
  const flocker = record(spec.flocker);
  if (flocker !== undefined) {
    const name = typeof flocker.datasetName === "string" ? flocker.datasetName : "";
    const uuid = typeof flocker.datasetUUID === "string" ? flocker.datasetUUID : "";
    if (name === "" && uuid === "") causes.push({ reason: "FieldValueRequired", message: "one of datasetName and datasetUUID is required", field: field + ".flocker" });
    if (name !== "" && uuid !== "") causes.push({ reason: "FieldValueInvalid", message: "datasetName and datasetUUID can not be specified simultaneously", field: field + ".flocker" });
    if (name.includes("/")) causes.push({ reason: "FieldValueInvalid", message: "must not contain '/'", field: field + ".flocker.datasetName" });
  }
  const storage = record(spec.storageos);
  if (storage !== undefined) {
    for (const key of ["volumeName", "volumeNamespace"]) {
      const value = storage[key];
      if (key === "volumeName" && (typeof value !== "string" || value === "")) {
        causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".storageos." + key });
      } else if (typeof value === "string" && value !== "" && !dnsLabel(value)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be a valid DNS label", field: field + ".storageos." + key });
      }
    }
    const secret = record(storage.secretRef);
    if (secret !== undefined) for (const key of persistent ? ["name", "namespace"] : ["name"]) {
      if (typeof secret[key] !== "string" || secret[key] === "") {
        causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".storageos.secretRef." + key });
      }
    }
  }
}

const removed = {
  photonPersistentDisk: "deprecated in v1.11, non-functional in v1.16+",
  scaleIO: "deprecated in v1.16, non-functional in v1.22+",
  storageos: "deprecated in v1.22, non-functional in v1.25+",
  glusterfs: "deprecated in v1.25, non-functional in v1.26+",
  cephfs: "deprecated in v1.28, non-functional in v1.31+",
  rbd: "deprecated in v1.28, non-functional in v1.31+",
  flocker: "deprecated in v1.22, non-functional in v1.25+",
  quobyte: "deprecated in v1.22, non-functional in v1.25+",
} as const;

export function legacyPodVolumeWarnings(spec: Record<string, unknown>, field: string): string[] {
  if (!Array.isArray(spec.volumes)) return [];
  return spec.volumes.flatMap((raw, index) => {
    const volume = record(raw);
    return Object.entries(removed).flatMap(([kind, message]) => record(volume?.[kind]) === undefined ? [] :
      [`${field}.volumes[${index}].${kind === "storageos" ? "storageOS" : kind}: ${message}`]);
  });
}

export function legacyPersistentVolumeWarnings(spec: Record<string, unknown>): string[] {
  return ["cephfs", "photonPersistentDisk", "scaleIO", "storageos", "glusterfs", "rbd"].flatMap((kind) =>
    record(spec[kind]) === undefined ? [] : [`spec.${kind === "storageos" ? "storageOS" : kind}: ${removed[kind as keyof typeof removed]}`]);
}
