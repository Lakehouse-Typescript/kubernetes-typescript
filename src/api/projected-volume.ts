import { isRecord, type StatusCause } from "./types.js";
import { validateDownwardSelector } from "./downward-volume.js";

function validPath(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && !value.startsWith("/") && !value.startsWith("..") &&
    !value.split("/").includes("..") && !value.includes("\0");
}

export function validateProjectedVolumes(spec: Record<string, unknown>, path: string, causes: StatusCause[]): void {
  if (!Array.isArray(spec.volumes)) return;
  spec.volumes.forEach((volume, volumeIndex) => {
    if (!isRecord(volume) || !isRecord(volume.projected)) return;
    const projected = volume.projected;
    const base = path + ".volumes[" + volumeIndex + "].projected";
    const add = (field: string, message: string): void => { causes.push({ reason: "FieldValueInvalid", field, message }); };
    const mode = projected.defaultMode;
    if (mode != null && (typeof mode !== "number" || !Number.isInteger(mode) || mode < 0 || mode > 0o777)) {
      add(base + ".defaultMode", "must be between 0000 and 0777");
    }
    if (!Array.isArray(projected.sources)) return;
    const paths = new Set<string>();
    const checkPath = (value: unknown, field: string, track: boolean): void => {
      if (!validPath(value)) { add(field, "must be a non-reserved relative path"); return; }
      if (track && paths.has(value)) add(field, "conflicting duplicate paths");
      if (track) paths.add(value);
    };
    projected.sources.forEach((source, sourceIndex) => {
      if (!isRecord(source)) return;
      const sourcePath = base + ".sources[" + sourceIndex + "]";
      const kinds = ["secret", "configMap", "downwardAPI", "serviceAccountToken", "clusterTrustBundle", "podCertificate"]
        .filter((kind) => source[kind] != null);
      if (kinds.length > 1) add(sourcePath, "may not specify more than one volume type per source");
      for (const kind of kinds) {
        const projection = source[kind];
        if (!isRecord(projection)) continue;
        const field = sourcePath + "." + kind;
        if (kind === "secret" || kind === "configMap" || kind === "downwardAPI") {
          if (kind !== "downwardAPI" && (typeof projection.name !== "string" || projection.name === "")) add(field + ".name", "is required");
          if (!Array.isArray(projection.items)) continue;
          projection.items.forEach((item, itemIndex) => {
            if (!isRecord(item)) return;
            const itemPath = field + ".items[" + itemIndex + "]";
            checkPath(item.path, itemPath + ".path", true);
            if (kind !== "downwardAPI" && (typeof item.key !== "string" || item.key === "")) add(itemPath + ".key", "is required");
            if (kind === "downwardAPI") validateDownwardSelector(item, itemPath, causes);
            if (item.mode != null && (typeof item.mode !== "number" || !Number.isInteger(item.mode) || item.mode < 0 || item.mode > 0o777)) {
              add(itemPath + ".mode", "must be between 0000 and 0777");
            }
          });
        } else if (kind === "serviceAccountToken") {
          checkPath(projection.path, field + ".path", false);
          const expiration = projection.expirationSeconds;
          if (expiration != null && (typeof expiration !== "number" || !Number.isSafeInteger(expiration) || expiration < 600 || expiration > 2 ** 32)) {
            add(field + ".expirationSeconds", "must be between 600 and 4294967296 seconds");
          }
        } else if (kind === "clusterTrustBundle") {
          checkPath(projection.path, field + ".path", true);
          const named = projection.name != null, signed = projection.signerName != null;
          if (named === signed) add(field, "specify either name or signerName");
          if (named && projection.labelSelector != null) add(field + ".labelSelector", "requires signerName");
        } else if (kind === "podCertificate") {
          for (const key of ["credentialBundlePath", "keyPath", "certificateChainPath"]) {
            if (typeof projection[key] === "string" && projection[key] !== "") checkPath(projection[key], field + "." + key, true);
          }
        }
      }
    });
  });
}
