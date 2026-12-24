import { readFileSync } from "node:fs";
import { record } from "./json.js";

interface TimeFieldPlan {
  key: string;
  type: number;
  inline?: boolean;
  map?: boolean;
  repeated?: boolean;
}

type TimePlan = { time: "seconds" | "micro" } | { fields: TimeFieldPlan[]; items?: number };
interface TimeCatalog {
  types: Record<string, number>;
  plans: TimePlan[];
}

let catalog: TimeCatalog | undefined;

function timeCatalog(): TimeCatalog {
  return catalog ??= JSON.parse(readFileSync(new URL("../../upstream/v1.37/kubernetes-json-times.json", import.meta.url), "utf8")) as TimeCatalog;
}

// Nearly every time already has this form. The last days of a month take the longer way, since they may not exist.
const normalTime = /^\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|1\d|2[0-8])T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\dZ$/;

function jsonTime(value: unknown, micro: boolean): unknown {
  if (typeof value !== "string" || !micro && normalTime.test(value)) return value;
  const match = /^(.*?)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)$/.exec(value);
  if (match === null) return value;
  const milliseconds = Date.parse((match[1] ?? "") + (match[3] ?? ""));
  if (!Number.isFinite(milliseconds)) return value;
  const date = new Date(milliseconds).toISOString().replace(/\.\d{3}Z$/, "");
  return date + (micro ? "." + (match[2] ?? "").padEnd(6, "0").slice(0, 6) : "") + "Z";
}

function normalizeMessageTimes(plans: TimeCatalog["plans"], type: number, value: unknown): unknown {
  const plan = plans[type];
  if (plan === undefined) return value;
  if ("time" in plan) return jsonTime(value, plan.time === "micro");
  const source = record(value);
  if (source === undefined) return value;
  let result = source;
  for (const field of plan.fields) {
    if (field.inline) {
      const normalized = normalizeMessageTimes(plans, field.type, result);
      if (normalized !== result && record(normalized) !== undefined) result = normalized as Record<string, unknown>;
      continue;
    }
    const entry = source[field.key];
    if (entry === undefined || entry === null) continue;
    let normalized: unknown;
    if (field.map && record(entry) !== undefined) {
      const values = record(entry)!;
      let mapped: Record<string, unknown> | undefined;
      for (const [key, item] of Object.entries(values)) {
        const next = normalizeMessageTimes(plans, field.type, item);
        if (next !== item) {
          mapped ??= { ...values };
          mapped[key] = next;
        }
      }
      normalized = mapped ?? entry;
    } else if (field.repeated && Array.isArray(entry)) {
      let mapped: unknown[] | undefined;
      for (let index = 0; index < entry.length; index++) {
        const item: unknown = entry[index];
        const next = normalizeMessageTimes(plans, field.type, item);
        if (next !== item) {
          mapped ??= [...entry];
          mapped[index] = next;
        }
      }
      normalized = mapped ?? entry;
    } else {
      normalized = normalizeMessageTimes(plans, field.type, entry);
    }
    if (normalized !== entry) result = { ...result, [field.key]: normalized };
  }
  return result;
}

let objectMetadataType: number | undefined;

/** Custom resources are not in the catalog, but they share the object metadata of the built-in types. */
function normalizeMetadataTimes(value: unknown): unknown {
  const object = record(value), metadata = record(object?.metadata);
  if (object === undefined || metadata === undefined) return value;
  const { types, plans } = timeCatalog();
  if (objectMetadataType === undefined) {
    const plan = plans[types["v1/ConfigMap"]!];
    if (plan !== undefined && "fields" in plan) objectMetadataType = plan.fields.find((field) => field.key === "metadata")?.type;
  }
  if (objectMetadataType === undefined) return value;
  const normalized = normalizeMessageTimes(plans, objectMetadataType, metadata);
  return normalized === metadata ? value : { ...object, metadata: normalized };
}

export function normalizeKubernetesJsonTimes(value: unknown): unknown {
  const object = record(value);
  if (typeof object?.apiVersion !== "string" || typeof object.kind !== "string") return value;
  const { types, plans } = timeCatalog();
  const type = types[object.apiVersion + "/" + object.kind];
  if (type !== undefined) return normalizeMessageTimes(plans, type, value);
  if (!Array.isArray(object.items) || !object.kind.endsWith("List")) return normalizeMetadataTimes(value);
  return { ...object, items: object.items.map(normalizeMetadataTimes) };
}

const unchanged = (value: unknown): unknown => value;

export function kubernetesJsonListItemNormalizer(list: unknown): (item: unknown) => unknown {
  const object = record(list);
  if (typeof object?.apiVersion !== "string" || typeof object.kind !== "string") return unchanged;
  const { types, plans } = timeCatalog();
  const type = types[object.apiVersion + "/" + object.kind];
  if (type === undefined) return normalizeMetadataTimes;
  const plan = plans[type];
  const item = plan === undefined || "time" in plan ? undefined : plan.items;
  return item === undefined ? unchanged : (value) => normalizeMessageTimes(plans, item, value);
}
