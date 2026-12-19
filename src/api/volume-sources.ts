import { record } from "./json.js";
import type { StatusCause } from "./types.js";
import { parseQuantityRatio } from "../scheduler/quantities.js";
import { validateDownwardVolume } from "./downward-volume.js";

const podSources = [
  "emptyDir", "hostPath", "gitRepo", "gcePersistentDisk", "awsElasticBlockStore", "secret", "nfs", "iscsi",
  "glusterfs", "flocker", "persistentVolumeClaim", "rbd", "cinder", "cephfs", "quobyte", "downwardAPI", "fc",
  "flexVolume", "configMap", "azureFile", "vsphereVolume", "photonPersistentDisk", "portworxVolume", "azureDisk",
  "storageos", "projected", "scaleIO", "csi", "ephemeral", "image",
];
const persistentSources = [
  "hostPath", "gcePersistentDisk", "awsElasticBlockStore", "glusterfs", "flocker", "nfs", "rbd", "quobyte",
  "cephfs", "iscsi", "cinder", "fc", "flexVolume", "azureFile", "vsphereVolume", "photonPersistentDisk",
  "portworxVolume", "azureDisk", "scaleIO", "local", "storageos", "csi",
];
const hostPathTypes = ["", "DirectoryOrCreate", "Directory", "FileOrCreate", "File", "Socket", "CharDevice", "BlockDevice"];

function required(value: unknown, field: string, causes: StatusCause[]): void {
  if (typeof value !== "string" || value === "") causes.push({ reason: "FieldValueRequired", message: "Required value", field });
}

function dnsLabel(value: string): boolean {
  return value.length <= 63 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(value);
}

function dnsSubdomain(value: string): boolean {
  return value.length <= 253 && /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?(?:\.[a-z0-9](?:[-a-z0-9]*[a-z0-9])?)*$/.test(value);
}

function secretReference(value: unknown, field: string, persistent: boolean, causes: StatusCause[]): void {
  const secret = record(value);
  if (secret === undefined) return;
  required(secret.name, field + ".name", causes);
  if (typeof secret.name === "string" && secret.name !== "" && !dnsSubdomain(secret.name)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a valid DNS subdomain", field: field + ".name" });
  }
  if (persistent) {
    required(secret.namespace, field + ".namespace", causes);
    if (typeof secret.namespace === "string" && secret.namespace !== "" && !dnsLabel(secret.namespace)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid DNS label", field: field + ".namespace" });
    }
  }
}

function validateCsi(source: Record<string, unknown>, field: string, persistent: boolean, causes: StatusCause[]): void {
  required(source.driver, field + ".driver", causes);
  if (typeof source.driver === "string" && source.driver !== "") {
    if (source.driver.length > 63) causes.push({ reason: "FieldValueTooLong", message: "must be at most 63 characters", field: field + ".driver" });
    if (!dnsSubdomain(source.driver.toLowerCase())) causes.push({ reason: "FieldValueInvalid", message: "must be a valid CSI driver name", field: field + ".driver" });
  }
  if (persistent) required(source.volumeHandle, field + ".volumeHandle", causes);
  const references = persistent
    ? ["controllerPublishSecretRef", "controllerExpandSecretRef", "nodePublishSecretRef", "nodeExpandSecretRef"]
    : ["nodePublishSecretRef"];
  for (const key of references) secretReference(source[key], field + "." + key, persistent, causes);
}

function iscsiName(value: string): boolean {
  return /^iqn\.\d{4}-\d{2}\.[A-Za-z0-9.-]+:[^,;*&$|\s]+$/.test(value) ||
    /^eui.[A-Za-z0-9]{16}$/.test(value) || /^naa.[A-Za-z0-9]{32}$/.test(value);
}

function validateIscsi(source: Record<string, unknown>, field: string, volumeName: string, causes: StatusCause[]): void {
  required(source.targetPortal, field + ".targetPortal", causes);
  required(source.iqn, field + ".iqn", causes);
  if (typeof source.iqn === "string" && source.iqn !== "" && !iscsiName(source.iqn)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be valid format", field: field + ".iqn" });
  }
  if (typeof source.lun === "number" && (!Number.isInteger(source.lun) || source.lun < 0 || source.lun > 255)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be between 0 and 255", field: field + ".lun" });
  }
  if ((source.chapAuthDiscovery === true || source.chapAuthSession === true) && source.secretRef == null) {
    causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".secretRef" });
  }
  const secret = record(source.secretRef);
  if (secret !== undefined) required(secret.name, field + ".secretRef.name", causes);
  if (source.initiatorName != null) {
    if (typeof source.initiatorName !== "string" || !iscsiName(source.initiatorName)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be valid format", field: field + ".initiatorName" });
    }
    if (typeof source.targetPortal === "string" && Buffer.byteLength(volumeName + ":" + source.targetPortal) > 64) {
      causes.push({ reason: "FieldValueInvalid", message: "volume name and target portal must fit within 64 bytes", field: field + ".targetPortal" });
    }
  }
}

function validatePathSource(source: Record<string, unknown>, field: string, hostPath: boolean, causes: StatusCause[]): void {
  required(source.path, field + ".path", causes);
  if (typeof source.path !== "string" || source.path === "") return;
  if (source.path.split("/").includes("..")) causes.push({ reason: "FieldValueInvalid", message: "must not contain '..'", field: field + ".path" });
  if (hostPath && source.type != null && !hostPathTypes.includes(String(source.type))) {
    causes.push({ reason: "FieldValueNotSupported", message: "unsupported host path type", field: field + ".type" });
  }
}

function validateObjectSource(source: Record<string, unknown>, field: string, nameKey: "secretName" | "name", causes: StatusCause[]): void {
  required(source[nameKey], field + "." + nameKey, causes);
  if (source.defaultMode != null && (typeof source.defaultMode !== "number" || !Number.isInteger(source.defaultMode) || source.defaultMode < 0 || source.defaultMode > 0o777)) {
    causes.push({ reason: "FieldValueInvalid", message: "must be between 0000 and 0777", field: field + ".defaultMode" });
  }
  if (!Array.isArray(source.items)) return;
  source.items.forEach((raw, index) => {
    const item = record(raw);
    if (item === undefined) return;
    const itemField = field + ".items[" + index + "]";
    required(item.key, itemField + ".key", causes);
    required(item.path, itemField + ".path", causes);
    if (typeof item.path === "string" && (item.path.startsWith("/") || item.path.startsWith("..") || item.path.split("/").includes(".."))) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a non-reserved relative path", field: itemField + ".path" });
    }
    if (item.mode != null && (typeof item.mode !== "number" || !Number.isInteger(item.mode) || item.mode < 0 || item.mode > 0o777)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be between 0000 and 0777", field: itemField + ".mode" });
    }
  });
}

export function validateVolumeSource(source: Record<string, unknown>, field: string, causes: StatusCause[], persistent: boolean, volumeName: string): void {
  const kinds = (persistent ? persistentSources : podSources).filter((kind) => source[kind] != null);
  if (kinds.length === 0) {
    causes.push({ reason: "FieldValueRequired", message: "must specify a volume type", field });
    return;
  }
  for (const kind of kinds.slice(1)) {
    causes.push({ reason: "FieldValueForbidden", message: "may not specify more than 1 volume type", field: field + "." + kind });
  }
  const kind = kinds[0]!;
  const value = record(source[kind]);
  if (value === undefined) return;
  const path = field + "." + kind;
  if (kind === "csi") validateCsi(value, path, persistent, causes);
  else if (kind === "iscsi") validateIscsi(value, path, volumeName, causes);
  else if (kind === "hostPath" || kind === "local") validatePathSource(value, path, kind === "hostPath", causes);
  else if (kind === "secret" || kind === "configMap") validateObjectSource(value, path, kind === "secret" ? "secretName" : "name", causes);
  else if (kind === "downwardAPI") validateDownwardVolume(value, path, causes);
  else if (kind === "persistentVolumeClaim") required(value.claimName, path + ".claimName", causes);
  else if (kind === "emptyDir" && value.sizeLimit != null) {
    const size = String(value.sizeLimit);
    const magnitude = size.startsWith("-") ? parseQuantityRatio(size.slice(1)) : undefined;
    if (magnitude !== undefined && magnitude.numerator > 0n) {
      causes.push({ reason: "FieldValueForbidden", message: "SizeLimit field must be a valid resource quantity", field: path + ".sizeLimit" });
    }
  }
}

export function validateVolumeNames(volumes: unknown[], field: string, causes: StatusCause[]): void {
  const names = new Set<string>();
  for (const [index, raw] of volumes.entries()) {
    const volume = record(raw);
    const name = volume?.name;
    const path = `${field}.volumes[${index}].name`;
    required(name, path, causes);
    if (typeof name !== "string" || name === "") continue;
    if (!dnsLabel(name)) causes.push({ reason: "FieldValueInvalid", message: "must be a valid DNS label", field: path });
    if (names.has(name)) causes.push({ reason: "FieldValueDuplicate", message: "Duplicate value", field: path });
    names.add(name);
  }
}
