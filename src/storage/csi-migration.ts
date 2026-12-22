import { record, records } from "../api/json.js";
import type { KubernetesObject } from "../api/types.js";

const migrations = [
  { provisioner: "kubernetes.io/aws-ebs", driver: "ebs.csi.aws.com", source: "awsElasticBlockStore" },
  { provisioner: "kubernetes.io/gce-pd", driver: "pd.csi.storage.gke.io", source: "gcePersistentDisk" },
  { provisioner: "kubernetes.io/azure-disk", driver: "disk.csi.azure.com", source: "azureDisk" },
  { provisioner: "kubernetes.io/azure-file", driver: "file.csi.azure.com", source: "azureFile" },
  { provisioner: "kubernetes.io/cinder", driver: "cinder.csi.openstack.org", source: "cinder" },
  { provisioner: "kubernetes.io/portworx-volume", driver: "pxd.portworx.com", source: "portworxVolume" },
  { provisioner: "kubernetes.io/vsphere-volume", driver: "csi.vsphere.vmware.com", source: "vsphereVolume" },
] as const;

type Migration = typeof migrations[number];
type JsonRecord = Record<string, unknown>;

const topologyKeys: Partial<Record<Migration["source"], string>> = {
  awsElasticBlockStore: "topology.ebs.csi.aws.com/zone",
  gcePersistentDisk: "topology.gke.io/zone",
  azureDisk: "topology.disk.csi.azure.com/zone",
  cinder: "topology.cinder.csi.openstack.org/zone",
  vsphereVolume: "topology.csi.vmware.com/zone",
};

export interface InlineMigrationContext {
  name: string;
  namespace: string;
}

export interface TranslatedInlineVolume {
  csi: JsonRecord;
  accessModes: string[];
  volumeMode: "Filesystem";
}

function string(value: unknown): string | undefined {
  return typeof value === "string" && value !== "" ? value : undefined;
}

function migrationFor(source: JsonRecord): Migration | undefined {
  return migrations.find((migration) => record(source[migration.source]) !== undefined);
}

export function isMigratableInTreeVolume(source: JsonRecord): boolean {
  return migrationFor(source) !== undefined;
}

export function csiDriverForProvisioner(provisioner: string): string {
  return migrations.find((migration) => migration.provisioner === provisioner)?.driver ?? provisioner;
}

function translateTopologies(value: unknown, key: string, azure: boolean): unknown {
  if (!Array.isArray(value)) return value;
  return value.map((rawTerm) => {
    const term = record(rawTerm);
    if (term === undefined || !Array.isArray(term.matchLabelExpressions)) return rawTerm;
    return {
      ...term,
      matchLabelExpressions: term.matchLabelExpressions.map((rawExpression: unknown) => {
        const expression = record(rawExpression);
        if (expression === undefined) return rawExpression;
        const legacyZone = expression.key === "failure-domain.beta.kubernetes.io/zone" ||
          expression.key === "topology.kubernetes.io/zone";
        const translated = legacyZone ? { ...expression, key } : expression;
        if (!azure || translated.key !== key || !Array.isArray(translated.values)) return translated;
        return { ...translated, values: translated.values.map((zone: unknown) =>
          typeof zone === "string" && /^[0-9]+$/.test(zone) ? "" : zone) };
      }),
    };
  });
}

export function translatedStorageClass(storageClass: KubernetesObject): KubernetesObject {
  const provisioner = string(storageClass.provisioner);
  const migration = migrations.find((entry) => entry.provisioner === provisioner);
  if (migration === undefined) return storageClass;
  const parameters = record(storageClass.parameters) ?? {};
  const translated: Record<string, string> = {};
  const zoneKey = topologyKeys[migration.source];
  let zones: string[] | undefined;
  const vSphereParameters: Record<string, string> = {
    storagepolicyname: "storagepolicyname",
    datastore: "datastore-migrationparam",
    diskformat: "diskformat-migrationparam",
    hostfailurestotolerate: "hostfailurestotolerate-migrationparam",
    forceprovisioning: "forceprovisioning-migrationparam",
    cachereservation: "cachereservation-migrationparam",
    diskstripes: "diskstripes-migrationparam",
    objectspacereservation: "objectspacereservation-migrationparam",
    iopslimit: "iopslimit-migrationparam",
  };
  for (const [key, value] of Object.entries(parameters)) {
    if (typeof value !== "string") continue;
    const lower = key.toLowerCase();
    const hasZoneParameter = migration.source === "awsElasticBlockStore" ||
      migration.source === "gcePersistentDisk" || migration.source === "azureDisk";
    if (hasZoneParameter && (lower === "zone" || lower === "zones")) {
      if (zones !== undefined) throw new Error("StorageClass specifies both zone and zones");
      zones = lower === "zone" ? [value] : value.split(",");
    } else if (lower === "fstype" && ["awsElasticBlockStore", "gcePersistentDisk", "cinder", "vsphereVolume"].includes(migration.source)) {
      translated["csi.storage.k8s.io/fstype"] = value;
    } else if (migration.source === "portworxVolume" &&
      (lower === "openstorage.io/auth-secret-name" || lower === "openstorage.io/auth-secret-namespace")) {
      const suffix = lower.endsWith("-name") ? "name" : "namespace";
      for (const operation of ["provisioner", "controller-publish", "node-stage", "node-publish", "controller-expand", "node-expand"]) {
        translated["csi.storage.k8s.io/" + operation + "-secret-" + suffix] = value;
      }
    } else if (migration.source === "vsphereVolume") {
      const target = vSphereParameters[lower];
      if (target !== undefined) translated[target] = value;
    } else {
      translated[key] = value;
      if (migration.source === "awsElasticBlockStore" && lower === "iopspergb") {
        translated.allowautoiopspergbincrease = "true";
      }
    }
  }
  if (migration.source === "vsphereVolume") translated.csimigration = "true";
  if (zones !== undefined && zoneKey !== undefined && records(storageClass.allowedTopologies).length > 0) {
    throw new Error("StorageClass cannot specify both allowedTopologies and zone parameters");
  }
  let allowedTopologies = storageClass.allowedTopologies;
  if (zones !== undefined && zoneKey !== undefined) {
    allowedTopologies = [{ matchLabelExpressions: [{ key: zoneKey, values: zones }] }];
  }
  if (zoneKey !== undefined) allowedTopologies = translateTopologies(allowedTopologies, zoneKey, migration.source === "azureDisk");
  return {
    ...storageClass,
    parameters: translated,
    ...(allowedTopologies === undefined ? {} : { allowedTopologies }),
  };
}

function awsVolumeHandle(id: string): string {
  if (!id.startsWith("aws://")) return id;
  let path: string;
  try {
    path = decodeURIComponent(new URL(id).pathname).replace(/^\/+|\/+$/g, "");
  } catch {
    throw new Error("Invalid AWS EBS volume ID " + id);
  }
  if (!/^vol-[^/]*$/.test(path)) throw new Error("Invalid AWS EBS volume ID " + id);
  return path;
}

function gceVolumeHandle(name: string, volume: KubernetesObject | undefined): string {
  const labels = volume?.metadata.labels ?? {};
  const zones = (labels["failure-domain.beta.kubernetes.io/zone"] || labels["topology.kubernetes.io/zone"] || "").split("__");
  if (zones.length === 1) return "projects/UNSPECIFIED/zones/" + (zones[0] || "UNSPECIFIED") + "/disks/" + name;
  const regions = new Set(zones.map((zone) => {
    const parts = zone.split("-");
    if (parts.length !== 3) throw new Error("Invalid GCE PD zone " + zone);
    return parts.slice(0, 2).join("-");
  }));
  const region = [...regions][0];
  if (regions.size !== 1 || !region) throw new Error("GCE PD zones must belong to one region");
  return "projects/UNSPECIFIED/regions/" + region + "/disks/" + name;
}

export function translateInTreeVolume(
  source: JsonRecord, volume?: KubernetesObject, inline?: InlineMigrationContext,
): TranslatedInlineVolume | undefined {
  const migration = migrationFor(source);
  if (migration === undefined) return undefined;
  const value = record(source[migration.source]) ?? {};
  const attributes: Record<string, string> = {};
  const csi: JsonRecord = {
    driver: migration.driver,
    readOnly: value.readOnly === true,
    volumeAttributes: attributes,
  };
  let handle: string | undefined;
  let accessMode = "ReadWriteOnce";
  const fsType = string(value.fsType);
  if (fsType !== undefined) csi.fsType = fsType;
  switch (migration.source) {
    case "awsElasticBlockStore":
      handle = string(value.volumeID);
      if (handle !== undefined) handle = awsVolumeHandle(handle);
      attributes.partition = String(typeof value.partition === "number" ? value.partition : 0);
      break;
    case "gcePersistentDisk": {
      const name = string(value.pdName);
      if (name !== undefined) handle = gceVolumeHandle(name, volume);
      attributes.partition = typeof value.partition === "number" && value.partition !== 0 ? String(value.partition) : "";
      if (inline !== undefined && value.readOnly === true) accessMode = "ReadOnlyMany";
      break;
    }
    case "azureDisk":
      if (value.kind !== undefined && value.kind !== null && String(value.kind).toLowerCase() !== "managed") {
        throw new Error("Azure Disk kind " + String(value.kind) + " cannot be migrated to CSI");
      }
      handle = string(value.diskURI);
      attributes.kind = "managed";
      if (typeof value.cachingMode === "string" && (inline === undefined || value.cachingMode !== "")) {
        attributes.cachingmode = value.cachingMode;
      }
      if (typeof value.fsType === "string") {
        attributes.fstype = value.fsType;
        csi.fsType = value.fsType;
      }
      break;
    case "azureFile": {
      const secretName = string(value.secretName);
      const shareName = string(value.shareName);
      if (secretName === undefined || shareName === undefined) throw new Error("Azure File requires a secret name and share name");
      const account = /azure-storage-account-(.+)-secret/.exec(secretName)?.[1] ?? secretName;
      const namespace = inline !== undefined ? inline.namespace || "default"
        : typeof value.secretNamespace === "string" ? value.secretNamespace : string(record(volume?.spec?.claimRef)?.namespace);
      const name = inline?.name ?? string(volume?.metadata.name);
      if (!namespace || !name) throw new Error("Azure File requires a secret namespace and volume name");
      const group = inline === undefined ? volume?.metadata.annotations?.["kubernetes.io/azure-file-resource-group"] ?? "" : "";
      handle = [group, account, shareName, name, namespace].join("#");
      attributes.sharename = shareName;
      csi.nodeStageSecretRef = { name: secretName, namespace };
      if (inline !== undefined) accessMode = "ReadWriteMany";
      break;
    }
    case "cinder":
      handle = string(value.volumeID);
      break;
    case "portworxVolume": {
      handle = string(value.volumeID);
      csi.readOnly = false;
      if (inline !== undefined && value.readOnly === true) accessMode = "ReadOnlyMany";
      const annotations = volume?.metadata.annotations ?? {};
      const name = annotations["openstorage.io/auth-secret-name"];
      const namespace = annotations["openstorage.io/auth-secret-namespace"];
      if (name !== undefined && namespace !== undefined) {
        const secret = { name, namespace };
        for (const key of ["controllerPublishSecretRef", "nodeStageSecretRef", "nodePublishSecretRef",
          "controllerExpandSecretRef", "nodeExpandSecretRef"]) csi[key] = secret;
      }
      break;
    }
    case "vsphereVolume": {
      handle = string(value.volumePath);
      csi.readOnly = false;
      const policy = string(value.storagePolicyName);
      if (policy !== undefined) attributes.storagepolicyname = policy;
      break;
    }
  }
  if (handle === undefined || handle === "") throw new Error("Migrated " + migration.source + " requires a volume ID");
  csi.volumeHandle = handle;
  return { csi, accessModes: [accessMode], volumeMode: "Filesystem" };
}

function translateVolumeTopology(spec: JsonRecord, volume: KubernetesObject, source: Migration["source"]): void {
  if (source !== "awsElasticBlockStore" && source !== "gcePersistentDisk" && source !== "cinder" && source !== "vsphereVolume") return;
  const zoneKey = topologyKeys[source];
  if (zoneKey === undefined) return;
  const affinity = structuredClone(record(spec.nodeAffinity) ?? {});
  const required = record(affinity.required) ?? {};
  const terms: unknown[] = Array.isArray(required.nodeSelectorTerms) ? required.nodeSelectorTerms : [];
  const expressions = (term: unknown): JsonRecord[] => records(record(term)?.matchExpressions);
  const hasKey = (key: string): boolean => terms.some((term) => expressions(term).some((entry) => entry.key === key));
  const hasValues = (key: string): boolean => terms.some((term) => expressions(term).some((entry) =>
    entry.key === key && Array.isArray(entry.values) && entry.values.length > 0));
  const replaceKey = (oldKey: string, newKey: string): void => {
    for (const term of terms) {
      for (const expression of expressions(term)) {
        if (expression.key === oldKey) expression.key = newKey;
      }
    }
  };
  const addKey = (key: string, values: string[]): void => {
    const unique = [...new Set(values.map((value) => value.trim()).filter(Boolean))].sort();
    if (unique.length === 0) return;
    if (terms.length === 0) terms.push({});
    for (let index = 0; index < terms.length; index++) {
      const term = record(terms[index]) ?? {};
      const existing = Array.isArray(term.matchExpressions) ? term.matchExpressions : [];
      term.matchExpressions = [...existing, { key, operator: "In", values: unique }];
      terms[index] = term;
    }
  };
  const labels = volume.metadata.labels ?? {};
  const gaZone = "topology.kubernetes.io/zone", betaZone = "failure-domain.beta.kubernetes.io/zone";
  const useBeta = !hasKey(gaZone) && (hasKey(betaZone) || labels[gaZone] === undefined && labels[betaZone] !== undefined);
  const oldZone = useBeta ? betaZone : gaZone;
  const oldRegion = useBeta ? "failure-domain.beta.kubernetes.io/region" : "topology.kubernetes.io/region";
  if (hasValues(oldZone)) replaceKey(oldZone, zoneKey);
  else if (labels[oldZone] !== undefined) {
    addKey(zoneKey, source === "vsphereVolume" ? [labels[oldZone]] : labels[oldZone].split("__"));
  }
  if (source === "vsphereVolume") {
    if (hasValues(oldRegion)) replaceKey(oldRegion, "topology.csi.vmware.com/region");
    else if (labels[oldRegion]) addKey("topology.csi.vmware.com/region", [labels[oldRegion]]);
  } else if (useBeta && hasValues(oldRegion)) {
    replaceKey(oldRegion, "topology.kubernetes.io/region");
  }
  if (terms.length > 0) {
    required.nodeSelectorTerms = terms;
    affinity.required = required;
    spec.nodeAffinity = affinity;
  }
}

export function translatedPersistentVolume(volume: KubernetesObject): KubernetesObject | undefined {
  const spec = record(volume.spec) ?? {};
  if (record(spec.csi) !== undefined) return volume;
  const migration = migrationFor(spec);
  if (migration === undefined) return undefined;
  const translated = translateInTreeVolume(spec, volume);
  if (translated === undefined) return undefined;
  const translatedSpec: JsonRecord = { ...spec, csi: translated.csi };
  delete translatedSpec[migration.source];
  translateVolumeTopology(translatedSpec, volume, migration.source);
  if (migration.source === "gcePersistentDisk" && Array.isArray(spec.accessModes)) {
    const modes = spec.accessModes;
    translatedSpec.accessModes = [modes.includes("ReadWriteOnce") || modes.includes("ReadWriteMany")
      ? "ReadWriteOnce" : modes.includes("ReadOnlyMany") ? "ReadOnlyMany" : "ReadWriteOnce"];
  }
  return { ...volume, spec: translatedSpec };
}

export function inlineMigrationVolume(source: JsonRecord, context: InlineMigrationContext): KubernetesObject | undefined {
  const translated = translateInTreeVolume(source, undefined, context);
  if (translated === undefined) return undefined;
  const handle = string(translated.csi.volumeHandle) ?? context.name;
  return { apiVersion: "v1", kind: "PersistentVolume", metadata: { name: handle }, spec: { ...translated } };
}
