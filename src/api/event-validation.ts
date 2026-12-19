import { isDeepStrictEqual } from "node:util";
import { invalid } from "./errors.js";
import { eventToCore, isEventsV1 } from "./event-version-conversion.js";
import { record } from "./json.js";
import type { ResourceDefinition } from "./resources.js";
import type { KubernetesObject, StatusCause } from "./types.js";

const zeroTime = -62_135_596_800_000_000_000n;
const referenceFields = ["kind", "namespace", "name", "uid", "apiVersion", "resourceVersion", "fieldPath"];
const immutableFields = [
  "involvedObject", "reason", "message", "source", "firstTimestamp", "lastTimestamp", "count", "type",
  "eventTime", "action", "related", "reportingComponent", "reportingInstance",
];

function timestamp(value: unknown): bigint {
  if (typeof value !== "string") return zeroTime;
  const millis = Date.parse(value);
  if (!Number.isFinite(millis)) return zeroTime;
  const fraction = /T\d{2}:\d{2}:\d{2}\.(\d+)/i.exec(value)?.[1] ?? "";
  return BigInt(Math.floor(millis / 1000)) * 1_000_000_000n + BigInt(fraction.padEnd(9, "0").slice(0, 9));
}

function hasTime(value: unknown): boolean {
  return timestamp(value) !== zeroTime;
}

function qualifiedName(value: string): boolean {
  const parts = value.split("/");
  const name = parts.at(-1) ?? "";
  if (parts.length > 2 || name.length > 63 || !/^[A-Za-z0-9](?:[-A-Za-z0-9_.]*[A-Za-z0-9])?$/.test(name)) return false;
  if (parts.length === 1) return true;
  const prefix = parts[0] ?? "";
  return prefix.length > 0 && prefix.length <= 253 &&
    prefix.split(".").every((part) => /^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$/.test(part));
}

function text(value: unknown): string {
  return typeof value === "string" ? value : "";
}

function add(causes: StatusCause[], reason: string, field: string, message: string): void {
  causes.push({ reason, field, message });
}

function validateLegacy(event: KubernetesObject, core: boolean, causes: StatusCause[]): void {
  const namespace = event.metadata.namespace ?? "";
  const involvedNamespace = text(record(event.involvedObject)?.namespace);
  if (!hasTime(event.eventTime)) {
    if (involvedNamespace === "" ? namespace !== "" && namespace !== "default" : namespace !== involvedNamespace) {
      add(causes, "FieldValueInvalid", "involvedObject.namespace", "does not match event.namespace");
    }
    return;
  }
  if (involvedNamespace === "" && namespace !== "default" && namespace !== "kube-system") {
    add(causes, "FieldValueInvalid", "involvedObject.namespace", "does not match event.namespace");
  }
  const reportingField = core ? "reportingComponent" : "reportingController";
  const reporting = text(event.reportingComponent);
  if (reporting === "") add(causes, "FieldValueRequired", reportingField, "Required value");
  if (!qualifiedName(reporting)) add(causes, "FieldValueInvalid", reportingField, "must be a valid qualified name");
  for (const [field, limit] of [["reportingInstance", 128], ["action", 128], ["reason", 128]] as const) {
    const value = text(event[field]);
    if (value === "") add(causes, "FieldValueRequired", field, "Required value");
    if (Buffer.byteLength(value) > limit) add(causes, "FieldValueInvalid", field, "can have at most " + limit + " characters");
  }
  if (Buffer.byteLength(text(event.message)) > 1024) {
    add(causes, "FieldValueInvalid", "message", "can have at most 1024 characters");
  }
}

function validateSeries(event: KubernetesObject, causes: StatusCause[]): void {
  const series = record(event.series);
  if (series === undefined) return;
  if (typeof series.count !== "number" || series.count < 2) {
    add(causes, "FieldValueInvalid", "series.count", "should be at least 2");
  }
  if (!hasTime(series.lastObservedTime)) add(causes, "FieldValueRequired", "series.lastObservedTime", "Required value");
}

function reference(value: unknown): Record<string, string> {
  const object = record(value);
  return Object.fromEntries(referenceFields.map((field) => [field, text(object?.[field])]));
}

function fieldValue(event: KubernetesObject, field: string): unknown {
  const value = event[field];
  if (field === "involvedObject") return reference(value);
  if (field === "related") return value == null ? undefined : reference(value);
  if (field === "source") return { component: text(record(value)?.component), host: text(record(value)?.host) };
  if (field === "count") return value ?? 0;
  if (field === "eventTime") {
    const nanos = timestamp(value);
    return nanos - (nanos - zeroTime) % 1000n;
  }
  if (field === "firstTimestamp" || field === "lastTimestamp") return timestamp(value);
  return text(value);
}

function seriesValue(event: KubernetesObject): unknown {
  const series = record(event.series);
  return series === undefined ? undefined : { count: series.count ?? 0, lastObservedTime: timestamp(series.lastObservedTime) };
}

export function validateEventWrite(resource: ResourceDefinition, object: KubernetesObject, previous?: KubernetesObject): void {
  const core = resource.customResourceDefinition === undefined && resource.group === "" &&
    resource.version === "v1" && resource.kind === "Event";
  if (!core && !isEventsV1(resource)) return;
  const event = eventToCore(object);
  const causes: StatusCause[] = [];
  validateLegacy(event, core, causes);
  if (!core && previous === undefined) {
    validateSeries(event, causes);
    if (!hasTime(event.eventTime)) add(causes, "FieldValueRequired", "eventTime", "Required value");
    if (event.type !== "Normal" && event.type !== "Warning") add(causes, "FieldValueInvalid", "type", "must be Normal or Warning");
    for (const field of ["firstTimestamp", "lastTimestamp"]) {
      if (hasTime(event[field])) add(causes, "FieldValueInvalid", field, "needs to be unset");
    }
    if ((event.count ?? 0) !== 0) add(causes, "FieldValueInvalid", "count", "needs to be unset");
    const source = record(event.source);
    if (text(source?.component) !== "" || text(source?.host) !== "") add(causes, "FieldValueInvalid", "source", "needs to be unset");
  } else if (!core && previous !== undefined) {
    const old = eventToCore(previous);
    if (!isDeepStrictEqual(seriesValue(event), seriesValue(old))) validateSeries(event, causes);
    for (const field of immutableFields) {
      if (!isDeepStrictEqual(fieldValue(event, field), fieldValue(old, field))) {
        add(causes, "FieldValueInvalid", field, "field is immutable");
      }
    }
  }
  if (causes.length > 0) throw invalid("Event", object.metadata.name, causes);
}
