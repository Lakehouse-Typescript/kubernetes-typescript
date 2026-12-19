import { record } from "./json.js";
import type { StatusCause } from "./types.js";

export function validateFlexVolumeSource(source: Record<string, unknown>, field: string, causes: StatusCause[]): void {
  if (typeof source.driver !== "string" || source.driver === "") {
    causes.push({ reason: "FieldValueRequired", message: "Required value", field: field + ".driver" });
  }
  for (const key of Object.keys(record(source.options) ?? {})) {
    const namespace = key.split("/", 1)[0]!.toLowerCase();
    if (namespace === "kubernetes.io" || namespace === "k8s.io" || namespace.endsWith(".kubernetes.io") || namespace.endsWith(".k8s.io")) {
      causes.push({ reason: "FieldValueInvalid", message: "kubernetes.io and k8s.io namespaces are reserved", field: `${field}.options[${key}]` });
    }
  }
}
