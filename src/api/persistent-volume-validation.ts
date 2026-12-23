import { posix } from "node:path";
import { parseResourceQuantity } from "../scheduler/quantities.js";
import { validateLabelSelector } from "./label-selector-validation.js";
import { labelValue } from "./metadata-validation.js";
import { isRecord, type KubernetesObject, type StatusCause } from "./types.js";
import { validateDnsSubdomain, validQualifiedName } from "./validation-names.js";

type Fields = Record<string, unknown>;

const invalid = "FieldValueInvalid";
const required = "FieldValueRequired";
const forbidden = "FieldValueForbidden";
const notSupported = "FieldValueNotSupported";
const accessModes = ["ReadOnlyMany", "ReadWriteMany", "ReadWriteOnce", "ReadWriteOncePod"];
const reclaimPolicies = ["Delete", "Recycle", "Retain"];
const volumeModes = ["Block", "Filesystem"];

function records(value: unknown): Fields[] {
  return Array.isArray(value) ? value.filter(isRecord) : [];
}

function values(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

/** Sets the fields that upstream defaults in the spec of a PersistentVolume or PersistentVolumeClaim. */
export function defaultPersistentVolumeSpec(object: KubernetesObject): void {
  if (!isRecord(object.spec)) return;
  object.spec.volumeMode ??= "Filesystem";
  if (object.kind === "PersistentVolume") object.spec.persistentVolumeReclaimPolicy ||= "Retain";
}

function accessModeCauses(value: unknown, field: string, missing: string): StatusCause[] {
  const modes = values(value);
  if (modes.length === 0) return [{ reason: required, message: missing, field }];
  const causes = modes.filter((mode) => !accessModes.includes(String(mode))).map((mode): StatusCause =>
    ({ reason: notSupported, message: `Unsupported value: ${JSON.stringify(mode)}: supported values: ${accessModes.join(", ")}`, field }));
  if (modes.includes("ReadWriteOncePod") && modes.some((mode) => mode !== "ReadWriteOncePod" && accessModes.includes(String(mode)))) {
    causes.push({ reason: forbidden, message: "may not use ReadWriteOncePod with other access modes", field });
  }
  return causes;
}

function classNameCauses(value: unknown, field: string): StatusCause[] {
  return value === undefined || value === null || value === "" || typeof value === "string" && validateDnsSubdomain(value)
    ? [] : [{ reason: invalid, message: "must be a valid DNS subdomain", field }];
}

function supportedValueCauses(value: unknown, supported: string[], field: string): StatusCause[] {
  return value === undefined || value === null || supported.includes(String(value))
    ? [] : [{ reason: notSupported, message: "must be " + supported.join(" or "), field }];
}

function positiveStorageCauses(value: unknown, field: string): StatusCause[] {
  return (parseResourceQuantity(value, "storage") ?? 0n) > 0n
    ? [] : [{ reason: invalid, message: "must be greater than zero", field }];
}

/** Checks the spec of a claim or of a claim template. Data sources have their own checks. */
export function persistentVolumeClaimSpecCauses(spec: Fields, field: string): StatusCause[] {
  const causes = accessModeCauses(spec.accessModes, field + ".accessModes", "at least 1 access mode is required");
  if (spec.selector !== undefined && spec.selector !== null) validateLabelSelector(spec.selector, field + ".selector", causes);
  const requests = isRecord(spec.resources) && isRecord(spec.resources.requests) ? spec.resources.requests : {};
  const storageField = field + ".resources[storage]";
  if (requests.storage === undefined) causes.push({ reason: required, message: "Required value", field: storageField });
  else causes.push(...positiveStorageCauses(requests.storage, storageField));
  causes.push(
    ...classNameCauses(spec.storageClassName, field + ".storageClassName"),
    ...supportedValueCauses(spec.volumeMode, volumeModes, field + ".volumeMode"),
    ...classNameCauses(spec.volumeAttributesClassName, field + ".volumeAttributesClassName"),
  );
  return causes;
}

function nodeSelectorTermCauses(term: Fields, field: string): StatusCause[] {
  const causes: StatusCause[] = [];
  const add = (path: string, message: string, reason = invalid): void => { causes.push({ reason, message, field: path }); };
  records(term.matchExpressions).forEach((expression, index) => {
    const path = `${field}.matchExpressions[${index}]`;
    const entries = values(expression.values);
    if (expression.operator === "In" || expression.operator === "NotIn") {
      if (entries.length === 0) add(path + ".values", "must be specified when operator is In or NotIn", required);
    } else if (expression.operator === "Exists" || expression.operator === "DoesNotExist") {
      if (entries.length > 0) add(path + ".values", "may not be specified when operator is Exists or DoesNotExist", forbidden);
    } else if (expression.operator === "Gt" || expression.operator === "Lt") {
      if (entries.length !== 1) add(path + ".values", "must be a single value when operator is Gt or Lt", required);
    } else add(path + ".operator", "must be In, NotIn, Exists, DoesNotExist, Gt, or Lt");
    if (!validQualifiedName(expression.key)) add(path + ".key", "must be a valid label key");
    entries.forEach((value, valueIndex) => {
      if (!labelValue(value)) add(`${path}.values[${valueIndex}]`, "must be a valid label value");
    });
  });
  records(term.matchFields).forEach((expression, index) => {
    const path = `${field}.matchFields[${index}]`;
    const entries = values(expression.values);
    if (expression.operator !== "In" && expression.operator !== "NotIn") add(path + ".operator", "must be In or NotIn");
    else if (entries.length !== 1) add(path + ".values", "must be a single value for a node field selector", required);
    if (expression.key !== "metadata.name") add(path + ".key", "must be metadata.name");
    else entries.forEach((value, valueIndex) => {
      if (typeof value !== "string" || !validateDnsSubdomain(value)) add(`${path}.values[${valueIndex}]`, "must be a valid node name");
    });
  });
  return causes;
}

function nodeAffinityCauses(affinity: Fields, field: string): StatusCause[] {
  if (!isRecord(affinity.required)) {
    return [{ reason: required, message: "must specify required node constraints", field: field + ".required" }];
  }
  const path = field + ".required.nodeSelectorTerms";
  const terms = values(affinity.required.nodeSelectorTerms);
  if (terms.length === 0) return [{ reason: required, message: "must have at least one node selector term", field: path }];
  return terms.flatMap((term, index) => isRecord(term) ? nodeSelectorTermCauses(term, `${path}[${index}]`) : []);
}

function capacityCauses(value: unknown, field: string): StatusCause[] {
  const capacity = isRecord(value) ? value : {};
  const names = Object.keys(capacity);
  const causes: StatusCause[] = names.length === 0 ? [{ reason: required, message: "Required value", field }] : [];
  if (names.length !== 1 || names[0] !== "storage") {
    causes.push({ reason: notSupported, message: "must contain only storage", field });
  }
  return [...causes, ...names.flatMap((name) => positiveStorageCauses(capacity[name], `${field}[${name}]`))];
}

function persistentVolumeSpecCauses(spec: Fields): StatusCause[] {
  const causes = [
    ...accessModeCauses(spec.accessModes, "spec.accessModes", "Required value"),
    ...capacityCauses(spec.capacity, "spec.capacity"),
    ...supportedValueCauses(spec.persistentVolumeReclaimPolicy, reclaimPolicies, "spec.persistentVolumeReclaimPolicy"),
    ...classNameCauses(spec.storageClassName, "spec.storageClassName"),
    ...supportedValueCauses(spec.volumeMode, volumeModes, "spec.volumeMode"),
  ];
  if (isRecord(spec.nodeAffinity)) causes.push(...nodeAffinityCauses(spec.nodeAffinity, "spec.nodeAffinity"));
  else if (isRecord(spec.local)) {
    causes.push({ reason: required, message: "Local volume requires node affinity", field: "spec.nodeAffinity" });
  }
  const hostPath = isRecord(spec.hostPath) ? spec.hostPath.path : undefined;
  if (typeof hostPath === "string" && posix.normalize(hostPath) === "/" && spec.persistentVolumeReclaimPolicy === "Recycle") {
    causes.push({ reason: forbidden, message: "may not be 'recycle' for a hostPath mount of '/'", field: "spec.persistentVolumeReclaimPolicy" });
  }
  const attributesClass = spec.volumeAttributesClassName;
  if (attributesClass !== undefined && attributesClass !== null) {
    if (attributesClass === "") {
      causes.push({ reason: required, message: "an empty string is disallowed", field: "spec.volumeAttributesClassName" });
    } else causes.push(...classNameCauses(attributesClass, "spec.volumeAttributesClassName"));
    if (!isRecord(spec.csi)) {
      causes.push({ reason: required, message: "has to be specified when using volumeAttributesClassName", field: "spec.csi" });
    }
  }
  return causes;
}

/** Checks the spec of a PersistentVolume or PersistentVolumeClaim, apart from the volume source and data sources. */
export function persistentVolumeCauses(object: KubernetesObject): StatusCause[] {
  const spec = isRecord(object.spec) ? object.spec : {};
  return object.kind === "PersistentVolume" ? persistentVolumeSpecCauses(spec) : persistentVolumeClaimSpecCauses(spec, "spec");
}
