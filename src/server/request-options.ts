import type { IncomingMessage } from "node:http";
import { ApiError } from "../api/errors.js";
import { validFieldManager } from "../api/metadata-validation.js";
import type { FieldValidationMode, ResourceDefinition } from "../api/resources.js";
import { isRecord, type KubernetesObject, type StatusCause } from "../api/types.js";

export type DeletionPropagationPolicy = "Background" | "Foreground" | "Orphan";
type WriteOptionsKind = "CreateOptions" | "UpdateOptions" | "PatchOptions";

export interface DeleteRequestOptions {
  options: Record<string, unknown>;
  dryRun: boolean;
}

const maximumFieldManagerBytes = 128;
const inputMediaTypes = ["application/json", "application/yaml", "application/vnd.kubernetes.protobuf"];
const applyMediaType = "application/apply-patch+yaml";
const patchMediaTypes = [
  "application/json-patch+json", "application/merge-patch+json", "application/strategic-merge-patch+json", applyMediaType,
];
const trueValues = ["1", "t", "T", "TRUE", "true", "True"];
const falseValues = ["0", "f", "F", "FALSE", "false", "False"];

function invalidOptions(kind: WriteOptionsKind | "DeleteOptions", causes: StatusCause[]): ApiError {
  return new ApiError("Invalid", `${kind}.meta.k8s.io "" is invalid: ` +
    (causes.length === 1 ? "" : "[") + causes.map((cause) => cause.field + ": " + cause.message).join(", ") +
    (causes.length === 1 ? "" : "]"), { group: "meta.k8s.io", kind, causes });
}

function unsupported(field: string, value: unknown, supported: string[]): StatusCause {
  return {
    reason: "FieldValueNotSupported", field,
    message: `Unsupported value: ${JSON.stringify(value)}: supported values: ${supported.map((entry) => JSON.stringify(entry)).join(", ")}`,
  };
}

function dryRunCauses(values: string[]): StatusCause[] {
  return values.every((value) => value === "All") ? [] : [unsupported("dryRun", values, ["All"])];
}

function fieldManagerCauses(manager: string): StatusCause[] {
  if (Buffer.byteLength(manager) > maximumFieldManagerBytes) {
    return [{ reason: "FieldValueTooLong", field: "fieldManager", message: "Too long: may not be more than 128 bytes" }];
  }
  return validFieldManager(manager) ? [] : [{
    reason: "FieldValueInvalid", field: "fieldManager",
    message: `Invalid value: ${JSON.stringify(manager)}: must contain only printable characters`,
  }];
}

export function requestMediaType(request: IncomingMessage): string {
  return (request.headers["content-type"] ?? "").split(";")[0]!.trim().toLowerCase();
}

export function isApplyRequest(request: IncomingMessage): boolean {
  return requestMediaType(request) === applyMediaType;
}

/** Rejects bodies the API cannot decode, so a form or plain-text post from a browser is never treated as JSON. */
export function validateInputMediaType(request: IncomingMessage, resource?: ResourceDefinition): void {
  const mediaType = requestMediaType(request);
  const patch = request.method === "PATCH";
  if (!patch && (mediaType === "" || mediaType === "text/yaml")) return;
  const accepted = patch
    ? patchMediaTypes.filter((type) => type !== "application/strategic-merge-patch+json" || resource?.customResourceDefinition === undefined)
    : inputMediaTypes;
  if (accepted.includes(mediaType)) return;
  throw new ApiError("UnsupportedMediaType",
    "the body of the request was in an unknown format - accepted media types include: " + accepted.join(", "));
}

/** Validates the query options shared by create, update and patch requests. */
export function writeRequestOptions(request: IncomingMessage, url: URL): { dryRun: boolean; fieldValidation: FieldValidationMode } {
  const query = url.searchParams;
  const kind: WriteOptionsKind = request.method === "POST" ? "CreateOptions" : request.method === "PUT" ? "UpdateOptions" : "PatchOptions";
  const fieldManager = query.get("fieldManager") ?? "";
  const dryRun = query.getAll("dryRun");
  const modes = query.getAll("fieldValidation");
  if (modes.length > 1) throw new ApiError("BadRequest", "fieldValidation must be Ignore, Warn, or Strict");
  const mode = modes[0] ?? "";
  const causes: StatusCause[] = [];
  if (kind === "PatchOptions") {
    if (isApplyRequest(request)) {
      if (fieldManager === "") {
        causes.push({ reason: "FieldValueRequired", field: "fieldManager", message: "Required value: is required for apply patch" });
      }
    } else if (query.has("force")) {
      causes.push({ reason: "FieldValueForbidden", field: "force", message: "Forbidden: may not be specified for non-apply patch" });
    }
  }
  causes.push(...fieldManagerCauses(fieldManager), ...dryRunCauses(dryRun));
  if (!["", "Ignore", "Warn", "Strict"].includes(mode)) {
    causes.push(unsupported("fieldValidation", mode, ["", "Ignore", "Strict", "Warn"]));
  }
  if (causes.length > 0) throw invalidOptions(kind, causes);
  return { dryRun: dryRun.length > 0, fieldValidation: mode === "" ? "Warn" : mode as FieldValidationMode };
}

/** Returns the manager recorded for a write, falling back to the user agent the way kube-apiserver does. */
export function requestFieldManager(request: IncomingMessage): string {
  const supplied = new URL(request.url ?? "/", "http://kubernetes.default").searchParams.get("fieldManager");
  if (supplied !== null && supplied !== "") return supplied;
  let manager = "";
  let bytes = 0;
  for (const character of (request.headers["user-agent"] ?? "").split("/")[0]!) {
    if (!validFieldManager(character)) continue;
    bytes += Buffer.byteLength(character);
    if (bytes > maximumFieldManagerBytes) break;
    manager += character;
  }
  return manager.trim() || "unknown";
}

function deleteOptionsFromQuery(query: URLSearchParams): Record<string, unknown> {
  const options: Record<string, unknown> = {};
  const grace = query.get("gracePeriodSeconds");
  if (grace !== null) {
    if (!/^[+-]?\d+$/.test(grace)) throw new ApiError("BadRequest", "gracePeriodSeconds must be an integer");
    options.gracePeriodSeconds = Number(grace);
  }
  const orphan = query.get("orphanDependents");
  if (orphan !== null) {
    if (!trueValues.includes(orphan) && !falseValues.includes(orphan)) {
      throw new ApiError("BadRequest", "orphanDependents must be a boolean");
    }
    options.orphanDependents = trueValues.includes(orphan);
  }
  const policy = query.get("propagationPolicy");
  if (policy !== null) options.propagationPolicy = policy;
  return options;
}

function deleteOptionsFromBody(body: unknown): Record<string, unknown> {
  if (!isRecord(body)) throw new ApiError("BadRequest", "DeleteOptions must be an object");
  const options = isRecord(body.deleteOptions) ? body.deleteOptions : body;
  if (options.kind !== undefined && options.kind !== "" && options.kind !== "DeleteOptions") {
    throw new ApiError("BadRequest", "decoded object cannot be converted to DeleteOptions");
  }
  if (options.dryRun !== undefined && options.dryRun !== null &&
      (!Array.isArray(options.dryRun) || options.dryRun.some((value) => typeof value !== "string"))) {
    throw new ApiError("BadRequest", "dryRun must be an array of strings");
  }
  return options;
}

/**
 * Reads DeleteOptions from the body, or from the query when there is no body.
 * A dry run requested in either place wins, so a request that asks for one never deletes anything.
 */
export function deleteRequestOptions(body: unknown, url: URL): DeleteRequestOptions {
  const options = { ...(body === undefined || body === null ? deleteOptionsFromQuery(url.searchParams) : deleteOptionsFromBody(body)) };
  const dryRun = [...url.searchParams.getAll("dryRun"), ...((options.dryRun ?? []) as string[])];
  const causes = [...propagationPolicyCauses(options), ...dryRunCauses(dryRun)];
  if (causes.length > 0) throw invalidOptions("DeleteOptions", causes);
  if (dryRun.length > 0) options.dryRun = ["All"];
  const grace = deletionGracePeriod(options);
  if (grace !== undefined) options.gracePeriodSeconds = grace;
  return { options, dryRun: dryRun.length > 0 };
}

/** Returns the requested grace period. Negative values mean one second, as in kube-apiserver. */
export function deletionGracePeriod(options: unknown): number | undefined {
  if (!isRecord(options) || options.gracePeriodSeconds === undefined || options.gracePeriodSeconds === null) return undefined;
  const grace = options.gracePeriodSeconds;
  if (typeof grace !== "number" || !Number.isSafeInteger(grace) || grace > (8_640_000_000_000_000 - Date.now()) / 1_000) {
    throw new ApiError("BadRequest", "gracePeriodSeconds must be an integer");
  }
  return grace < 0 ? 1 : grace;
}

function propagationPolicyCauses(options: Record<string, unknown>): StatusCause[] {
  const { orphanDependents, propagationPolicy } = options;
  if (orphanDependents !== undefined && orphanDependents !== null && typeof orphanDependents !== "boolean") {
    throw new ApiError("BadRequest", "orphanDependents must be a boolean");
  }
  if (propagationPolicy === undefined || propagationPolicy === null) return [];
  if (typeof propagationPolicy !== "string") throw new ApiError("BadRequest", "propagationPolicy must be a string");
  const causes: StatusCause[] = [];
  if (typeof orphanDependents === "boolean") {
    causes.push({ reason: "FieldValueInvalid", field: "propagationPolicy",
      message: `Invalid value: ${JSON.stringify(propagationPolicy)}: orphanDependents and deletionPropagation cannot be both set` });
  }
  if (!["Foreground", "Background", "Orphan"].includes(propagationPolicy)) {
    causes.push(unsupported("propagationPolicy", propagationPolicy, ["Foreground", "Background", "Orphan", "nil"]));
  }
  return causes;
}

export function deletionPropagationPolicy(options: unknown): DeletionPropagationPolicy | undefined {
  if (!isRecord(options)) return undefined;
  const causes = propagationPolicyCauses(options);
  if (causes.length > 0) throw invalidOptions("DeleteOptions", causes);
  if (typeof options.orphanDependents === "boolean") return options.orphanDependents ? "Orphan" : "Background";
  return (options.propagationPolicy ?? undefined) as DeletionPropagationPolicy | undefined;
}

export function validateDeletePreconditions(options: unknown, current: KubernetesObject): void {
  if (!isRecord(options) || options.preconditions === undefined || options.preconditions === null) return;
  if (!isRecord(options.preconditions)) throw new ApiError("BadRequest", "preconditions must be an object");
  const { uid, resourceVersion } = options.preconditions;
  if (uid !== undefined && uid !== null) {
    if (typeof uid !== "string") throw new ApiError("BadRequest", "preconditions.uid must be a string");
    if (uid !== current.metadata.uid) {
      throw new ApiError("Conflict", `the UID in the precondition (${uid}) does not match the UID in record (${current.metadata.uid}). ` +
        "The object might have been deleted and then recreated", { name: current.metadata.name, kind: current.kind });
    }
  }
  if (resourceVersion !== undefined && resourceVersion !== null) {
    if (typeof resourceVersion !== "string") throw new ApiError("BadRequest", "preconditions.resourceVersion must be a string");
    if (resourceVersion !== current.metadata.resourceVersion) {
      throw new ApiError("Conflict", `the ResourceVersion in the precondition (${resourceVersion}) does not match the ResourceVersion in record ` +
        `(${current.metadata.resourceVersion}). The object might have been modified`, { name: current.metadata.name, kind: current.kind });
    }
  }
}
