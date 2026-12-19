import { record } from "./json.js";
import type { StatusCause } from "./types.js";

export function validateGitRepoVolumeSource(source: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  if (typeof source.repository !== "string" || source.repository === "") {
    causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".repository" });
  }
  if (typeof source.directory !== "string") return;
  if (source.directory.startsWith("/")) {
    causes.push({ reason: "FieldValueInvalid", message: "must be a relative path", field: field + ".directory" });
  }
  const parts = source.directory.split(process.platform === "win32" ? /[\\/]/ : "/");
  if (parts.includes("..")) {
    causes.push({ reason: "FieldValueInvalid", message: "must not contain '..'", field: field + ".directory" });
  }
}

export function gitRepoVolumeWarnings(spec: Record<string, unknown>, field: string): string[] {
  if (!Array.isArray(spec.volumes)) return [];
  return spec.volumes.flatMap((volume, index) => record(record(volume)?.gitRepo) === undefined ? [] :
    [`${field}.volumes[${index}].gitRepo: deprecated in v1.11, and disabled by default in v1.33+`]);
}
