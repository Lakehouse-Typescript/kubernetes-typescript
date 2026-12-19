import { record } from "./json.js";
import type { StatusCause } from "./types.js";

export function validateMigratedVolumeSources(spec: Record<string, unknown>, field: string, causes: StatusCause[], persistent: boolean): void {
  const required: Record<string, string[]> = {
    awsElasticBlockStore: ["volumeID"], gcePersistentDisk: ["pdName"], azureDisk: ["diskName", "diskURI"],
    azureFile: ["secretName", "shareName"], cinder: ["volumeID"], portworxVolume: ["volumeID"], vsphereVolume: ["volumePath"],
  };
  for (const [kind, fields] of Object.entries(required)) {
    const source = record(spec[kind]);
    if (source === undefined) continue;
    for (const key of fields) {
      if (typeof source[key] !== "string" || source[key] === "") {
        causes.push({ reason: "FieldValueRequired", message: "Required value", field: `${field}.${kind}.${key}` });
      }
    }
    if (kind === "awsElasticBlockStore" || kind === "gcePersistentDisk") {
      const partition = source.partition;
      if (typeof partition === "number" && (!Number.isInteger(partition) || partition < 0 || partition > 255)) {
        causes.push({ reason: "FieldValueInvalid", message: "must be between 1 and 255", field: `${field}.${kind}.partition` });
      }
    }
  }
  const azureDisk = record(spec.azureDisk);
  if (azureDisk !== undefined) {
    if (azureDisk.cachingMode != null && !["None", "ReadOnly", "ReadWrite"].includes(String(azureDisk.cachingMode))) {
      causes.push({ reason: "FieldValueNotSupported", message: "supported values: None, ReadOnly, ReadWrite", field: field + ".azureDisk.cachingMode" });
    }
    if (azureDisk.kind != null) {
      if (!["Shared", "Dedicated", "Managed"].includes(String(azureDisk.kind))) {
        causes.push({ reason: "FieldValueNotSupported", message: "supported values: Dedicated, Managed, Shared", field: field + ".azureDisk.kind" });
      }
      const prefix = azureDisk.kind === "Managed" ? "/subscriptions/" : "https://";
      if (typeof azureDisk.diskURI !== "string" || !azureDisk.diskURI.startsWith(prefix)) {
        causes.push({ reason: "FieldValueNotSupported", message: "must start with " + prefix, field: field + ".azureDisk.diskURI" });
      }
    }
  }
  const azureFile = record(spec.azureFile);
  if (persistent && azureFile?.secretNamespace === "") {
    causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".azureFile.secretNamespace" });
  }
  const secret = record(record(spec.cinder)?.secretRef);
  if (secret !== undefined) for (const key of persistent ? ["name", "namespace"] : ["name"]) {
    if (typeof secret[key] !== "string" || secret[key] === "") {
      causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".cinder.secretRef." + key });
    }
  }
}
