import { isDeepStrictEqual } from "node:util";
import { invalid } from "./errors.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";

const dnsSubdomain = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?(?:\.[a-z0-9](?:[-a-z0-9]*[a-z0-9])?)*$/;
const dnsLabel = /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/;

export function normalizeClaimDataSources(claim: KubernetesObject): void {
  const spec = claim.spec;
  if (!isRecord(spec)) return;
  const source = isRecord(spec.dataSource) ? spec.dataSource : undefined;
  const ref = isRecord(spec.dataSourceRef) ? spec.dataSourceRef : undefined;
  if (source !== undefined && ref === undefined) {
    const group = source.apiGroup ?? "";
    if (!(source.kind === "PersistentVolumeClaim" && group === "" ||
      source.kind === "VolumeSnapshot" && group === "snapshot.storage.k8s.io")) {
      delete spec.dataSource;
      return;
    }
    spec.dataSourceRef = structuredClone(source);
  } else if (ref !== undefined && source === undefined && (ref.namespace ?? "") === "") {
    const { namespace: _namespace, ...local } = ref;
    spec.dataSource = structuredClone(local);
  }
}

export function validateClaimDataSources(claim: KubernetesObject): void {
  const spec = claim.spec;
  if (!isRecord(spec)) return;
  const causes: StatusCause[] = [];
  for (const field of ["dataSource", "dataSourceRef"] as const) {
    const source = spec[field];
    if (!isRecord(source)) continue;
    const path = "spec." + field;
    for (const key of ["name", "kind"] as const) {
      if (typeof source[key] !== "string" || source[key] === "") {
        causes.push({ reason: "FieldValueRequired", field: path + "." + key, message: "is required" });
      }
    }
    const group = source.apiGroup ?? "";
    if (group === "" && source.kind !== "PersistentVolumeClaim") {
      causes.push({ reason: "FieldValueInvalid", field: path, message: "must be PersistentVolumeClaim when referencing the default apiGroup" });
    } else if (typeof group !== "string" || group.length > 253 || group !== "" && !dnsSubdomain.test(group)) {
      causes.push({ reason: "FieldValueInvalid", field: path + ".apiGroup", message: "must be a DNS subdomain" });
    }
    if (field === "dataSourceRef" && source.namespace !== undefined && source.namespace !== "" &&
      (typeof source.namespace !== "string" || source.namespace.length > 63 || !dnsLabel.test(source.namespace))) {
      causes.push({ reason: "FieldValueInvalid", field: path + ".namespace", message: "must be a DNS label" });
    }
  }
  const source = isRecord(spec.dataSource) ? spec.dataSource : undefined;
  const ref = isRecord(spec.dataSourceRef) ? spec.dataSourceRef : undefined;
  if (source !== undefined && ref !== undefined) {
    if ((ref.namespace ?? "") !== "") {
      causes.push({ reason: "FieldValueInvalid", field: "spec.dataSource", message: "may not be specified when dataSourceRef.namespace is specified" });
    } else if (source.name !== ref.name || source.kind !== ref.kind || !isDeepStrictEqual(source.apiGroup, ref.apiGroup)) {
      causes.push({ reason: "FieldValueInvalid", field: "spec.dataSource", message: "must match dataSourceRef" });
    }
  }
  if (causes.length > 0) throw invalid("PersistentVolumeClaim", claim.metadata.name, causes);
}

export function validateClaimDataSourceUpdate(claim: KubernetesObject, previous: KubernetesObject): void {
  for (const field of ["dataSource", "dataSourceRef"] as const) {
    if (!isDeepStrictEqual(claim.spec?.[field], previous.spec?.[field])) {
      throw invalid("PersistentVolumeClaim", claim.metadata.name, [{
        reason: "FieldValueForbidden", field: "spec." + field, message: "field is immutable",
      }]);
    }
  }
}
