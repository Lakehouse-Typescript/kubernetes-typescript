import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { workloadPodSpec } from "./pod-defaults.js";

function visitUserFields(spec: Record<string, unknown>, prefix: string,
  visit: (object: Record<string, unknown>, key: string, path: string) => void): void {
  if (!Array.isArray(spec.volumes)) return;
  const items = (source: Record<string, unknown>, path: string): void => {
    if (!Array.isArray(source.items)) return;
    source.items.forEach((item, index) => {
      if (isRecord(item)) visit(item, "user", path + ".items[" + index + "].user");
    });
  };
  spec.volumes.forEach((volume, index) => {
    if (!isRecord(volume)) return;
    const path = prefix + ".volumes[" + index + "]";
    for (const kind of ["secret", "configMap", "downwardAPI", "projected"]) {
      const source = volume[kind];
      if (!isRecord(source)) continue;
      const sourcePath = path + "." + kind;
      visit(source, "defaultUser", sourcePath + ".defaultUser");
      if (kind !== "projected") { items(source, sourcePath); continue; }
      if (!Array.isArray(source.sources)) continue;
      source.sources.forEach((projection, projectionIndex) => {
        if (!isRecord(projection)) return;
        for (const type of ["secret", "configMap", "downwardAPI", "serviceAccountToken", "clusterTrustBundle", "podCertificate"]) {
          const entry = projection[type];
          if (!isRecord(entry)) continue;
          const entryPath = sourcePath + ".sources[" + projectionIndex + "]." + type;
          if (type === "secret" || type === "configMap" || type === "downwardAPI") items(entry, entryPath);
          else visit(entry, "user", entryPath + ".user");
        }
      });
    }
  });
}

export function validateVolumeUserFields(spec: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  visitUserFields(spec, path, (object, key, field) => {
    const value = object[key];
    if (value != null && (typeof value !== "number" || !Number.isInteger(value) || value < 0 || value > 2_147_483_647)) {
      causes.push({ reason: "FieldValueInvalid", message: "must be a valid Unix user ID", field });
    }
  });
}

export function dropDisabledVolumeUserFields(object: KubernetesObject, previous?: KubernetesObject): void {
  let inUse = false;
  const old = previous === undefined ? undefined : workloadPodSpec(previous);
  if (old !== undefined) visitUserFields(old.spec, old.path, (parent, key) => { if (parent[key] != null) inUse = true; });
  const workload = workloadPodSpec(object);
  if (inUse || workload === undefined) return;
  visitUserFields(workload.spec, workload.path, (parent, key) => { delete parent[key]; });
}
