import { readFileSync } from "node:fs";
import protobuf from "protobufjs";
import { canonicalJson, record } from "./json.js";
import { supportsKubernetesProtobuf, supportsKubernetesProtobufList } from "./kubernetes-protobuf-index.js";
export { kubernetesJsonListItemNormalizer, normalizeKubernetesJsonTimes } from "./kubernetes-json-times.js";
export { supportsKubernetesProtobuf, supportsKubernetesProtobufList } from "./kubernetes-protobuf-index.js";

interface ProtobufCatalog {
  schema: protobuf.INamespace;
  types: Record<string, string>;
  fields: Record<string, Record<string, { name: string; omitEmpty?: boolean; pointer?: boolean; inline?: boolean }>>;
}

let catalog: { root: protobuf.Root; types: ProtobufCatalog["types"]; fields: ProtobufCatalog["fields"] } | undefined;
const prefix = Buffer.from([0x6b, 0x38, 0x73, 0x00]);
const metaPrefix = "k8s.io.apimachinery.pkg.apis.meta.v1.";
const extensionPrefix = "k8s.io.apiextensions_apiserver.pkg.apis.apiextensions.";
const schemaExtensions: Record<string, string> = {
  xKubernetesPreserveUnknownFields: "x-kubernetes-preserve-unknown-fields",
  xKubernetesEmbeddedResource: "x-kubernetes-embedded-resource",
  xKubernetesIntOrString: "x-kubernetes-int-or-string",
  xKubernetesListMapKeys: "x-kubernetes-list-map-keys",
  xKubernetesListType: "x-kubernetes-list-type",
  xKubernetesMapType: "x-kubernetes-map-type",
  xKubernetesValidations: "x-kubernetes-validations",
};

function schemas(): NonNullable<typeof catalog> {
  if (catalog === undefined) {
    const document = JSON.parse(readFileSync(new URL("../../upstream/v1.37/kubernetes-protobuf.json", import.meta.url), "utf8")) as ProtobufCatalog;
    const root = protobuf.Root.fromJSON(document.schema);
    root.resolveAll();
    catalog = { root, types: document.types, fields: document.fields };
  }
  return catalog;
}

function numeric(value: unknown): number | string {
  if (typeof value === "number") return value;
  const text = String(value);
  const number = Number(text);
  return Number.isSafeInteger(number) ? number : text;
}

function jsonBytes(value: unknown): unknown {
  if (!(value instanceof Uint8Array) || value.length === 0) return undefined;
  const bytes = Buffer.from(value);
  if (bytes.subarray(0, 4).equals(prefix)) return decodeKubernetesProtobuf(bytes);
  return JSON.parse(bytes.toString("utf8")) as unknown;
}

function durationString(value: bigint): string {
  if (value === 0n) return "0s";
  const sign = value < 0n ? "-" : "";
  let remaining = value < 0n ? -value : value;
  if (remaining < 1_000_000_000n) {
    for (const [scale, unit] of [[1_000_000n, "ms"], [1_000n, "µs"], [1n, "ns"]] as const) {
      if (remaining >= scale) {
        const whole = remaining / scale;
        const fraction = (remaining % scale).toString().padStart(String(scale).length - 1, "0").replace(/0+$/, "");
        return sign + whole + (fraction ? "." + fraction : "") + unit;
      }
    }
  }
  const hours = remaining / 3_600_000_000_000n;
  remaining %= 3_600_000_000_000n;
  const minutes = remaining / 60_000_000_000n;
  remaining %= 60_000_000_000n;
  const seconds = remaining / 1_000_000_000n;
  const fraction = (remaining % 1_000_000_000n).toString().padStart(9, "0").replace(/0+$/, "");
  return sign + (hours ? hours + "h" : "") + (hours || minutes ? minutes + "m" : "") +
    seconds + (fraction ? "." + fraction : "") + "s";
}

function convertMessage(type: protobuf.Type, message: object): unknown {
  const name = type.fullName.slice(1);
  const source = message as Record<string, unknown>;
  if (name.startsWith("k8s.io.api.") && name.endsWith(".ExtraValue")) {
    return Array.isArray(source.items) ? source.items : [];
  }
  if (name === "k8s.io.apimachinery.pkg.api.resource.Quantity" ||
      name === "k8s.io.apimachinery.pkg.api.resource.QuantityValue") return source.string ?? "0";
  if (name === "k8s.io.apimachinery.pkg.util.intstr.IntOrString") {
    return numeric(source.type ?? 0) === 1 ? source.strVal ?? "" : numeric(source.intVal ?? 0);
  }
  if (name === metaPrefix + "Time" || name === metaPrefix + "MicroTime") {
    if (!Object.hasOwn(source, "seconds") && !Object.hasOwn(source, "nanos")) return undefined;
    const seconds = BigInt(String(source.seconds ?? 0));
    const nanos = Number(source.nanos ?? 0);
    const date = new Date(Number(seconds * 1000n)).toISOString().replace(/\.\d{3}Z$/, "");
    const fraction = name.endsWith("MicroTime") ? "." + Math.floor(nanos / 1000).toString().padStart(6, "0") : "";
    return date + fraction + "Z";
  }
  if (name === metaPrefix + "Duration") return durationString(BigInt(String(source.duration ?? 0)));
  if (name === metaPrefix + "FieldsV1" || name === "k8s.io.apimachinery.pkg.runtime.RawExtension") {
    return jsonBytes(source.Raw ?? source.raw);
  }
  if (name.startsWith(extensionPrefix) && name.endsWith(".JSON")) return jsonBytes(source.raw);
  if (name.endsWith(".JSONSchemaPropsOrBool")) {
    return source.schema !== undefined && source.schema !== null
      ? convertMessage(type.lookupType("JSONSchemaProps"), source.schema as object) : source.allows === true;
  }
  if (name.endsWith(".JSONSchemaPropsOrArray") || name.endsWith(".JSONSchemaPropsOrStringArray")) {
    const array = source.jSONSchemas ?? source.property;
    if (Array.isArray(array) && array.length > 0) {
      return name.endsWith(".JSONSchemaPropsOrArray") ? array.map((entry) => convertMessage(type.lookupType("JSONSchemaProps"), entry as object)) : array;
    }
    return source.schema === undefined || source.schema === null ? undefined :
      convertMessage(type.lookupType("JSONSchemaProps"), source.schema as object);
  }

  const result: Record<string, unknown> = {};
  const jsonFields = schemas().fields[name];
  for (const field of type.fieldsArray) {
    const jsonField = jsonFields?.[field.name];
    const key = jsonField?.name ?? (name.endsWith(".JSONSchemaProps")
      ? schemaExtensions[field.name] ?? (field.name === "ref" ? "$ref" : field.name === "schema" ? "$schema" : field.name)
      : field.name);
    if (!Object.hasOwn(source, field.name)) {
      if (jsonField !== undefined && !jsonField.omitEmpty && (field.map || field.repeated)) result[key] = null;
      continue;
    }
    const value = source[field.name];
    if (value === undefined || value === null) continue;
    const convert = (entry: unknown): unknown => {
      if (field.resolvedType instanceof protobuf.Type) return convertMessage(field.resolvedType, entry as object);
      if (field.type === "bytes" && entry instanceof Uint8Array) return Buffer.from(entry).toString("base64");
      if (["int64", "uint64", "sint64", "fixed64", "sfixed64"].includes(field.type)) return numeric(entry);
      return entry;
    };
    if (field.map) {
      const entries = Object.entries(value as Record<string, unknown>).map(([mapKey, entry]) => [mapKey, convert(entry)]);
      if (entries.length) result[key] = Object.fromEntries(entries);
      else if (jsonField !== undefined && !jsonField.omitEmpty) result[key] = null;
    } else if (field.repeated && Array.isArray(value)) {
      if (value.length) result[key] = value.map(convert);
      else if (jsonField !== undefined && !jsonField.omitEmpty) result[key] = null;
    } else {
      const converted = convert(value);
      if (converted === undefined) continue;
      if (jsonField?.inline === true) {
        const embedded = record(converted);
        if (embedded !== undefined) Object.assign(result, embedded);
      } else if (!(jsonField?.omitEmpty === true && jsonField.pointer !== true &&
          !(field.resolvedType instanceof protobuf.Type) &&
          (converted === "" || converted === false || converted === 0))) {
        result[key] = converted;
      }
    }
  }
  return result;
}

export function decodeKubernetesProtobuf(bytes: Buffer): Record<string, unknown> {
  if (bytes.length <= prefix.length || !bytes.subarray(0, prefix.length).equals(prefix)) {
    throw new Error("Kubernetes Protobuf prefix is missing");
  }
  const { root, types } = schemas();
  const envelope = root.lookupType("k8s.io.apimachinery.pkg.runtime.Unknown").decode(bytes.subarray(prefix.length)) as unknown as {
    typeMeta?: { apiVersion?: string; kind?: string };
    raw?: Uint8Array;
    contentEncoding?: string;
  };
  const apiVersion = envelope.typeMeta?.apiVersion;
  const kind = envelope.typeMeta?.kind;
  if (!apiVersion || !kind || envelope.raw === undefined || envelope.contentEncoding) {
    throw new Error("Kubernetes Protobuf type metadata or payload is invalid");
  }
  const typeName = types[apiVersion + "/" + kind];
  if (typeName === undefined) throw new Error("Kubernetes Protobuf type is not supported: " + apiVersion + "/" + kind);
  const type = root.lookupType(typeName);
  const decoded = record(convertMessage(type, type.decode(envelope.raw)));
  if (decoded === undefined) throw new Error("Kubernetes Protobuf object is invalid");
  return { ...decoded, apiVersion, kind };
}

function timestampMessage(value: unknown, micro: boolean): Record<string, unknown> {
  if (typeof value !== "string") return {};
  const match = /^(.*?)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)$/.exec(value);
  if (match === null) throw new Error("invalid Kubernetes timestamp");
  const milliseconds = Date.parse((match[1] ?? "") + (match[3] ?? ""));
  if (!Number.isFinite(milliseconds)) throw new Error("invalid Kubernetes timestamp");
  const nanos = micro ? Math.floor(Number((match[2] ?? "").padEnd(9, "0")) / 1000) * 1000 : 0;
  return { seconds: String(Math.floor(milliseconds / 1000)), nanos };
}

function durationNanoseconds(value: unknown): string {
  if (typeof value !== "string") return "0";
  const negative = value.startsWith("-");
  const text = value.replace(/^[+-]/, "");
  if (text === "0") return "0";
  const scales: Record<string, bigint> = { h: 3_600_000_000_000n, m: 60_000_000_000n, s: 1_000_000_000n,
    ms: 1_000_000n, "µs": 1000n, "μs": 1000n, us: 1000n, ns: 1n };
  let result = 0n;
  let offset = 0;
  for (const match of text.matchAll(/(\d+)(?:\.(\d+))?(ms|µs|μs|us|ns|h|m|s)/g)) {
    if (match.index !== offset) throw new Error("invalid Kubernetes duration");
    const scale = scales[match[3] ?? ""];
    if (scale === undefined) throw new Error("invalid Kubernetes duration");
    const fraction = match[2] ?? "";
    result += BigInt(match[1] ?? "0") * scale + BigInt(fraction || "0") * scale / (10n ** BigInt(fraction.length));
    offset += match[0].length;
  }
  if (offset !== text.length) throw new Error("invalid Kubernetes duration");
  return String(negative ? -result : result);
}

interface MessageFieldPlan {
  field: protobuf.Field;
  key: string;
  inline: boolean;
}
const messagePlans = new WeakMap<protobuf.Type, MessageFieldPlan[]>();
const typeNames = new WeakMap<protobuf.Type, string>();

function messageTypeName(type: protobuf.Type): string {
  let name = typeNames.get(type);
  if (name === undefined) {
    name = type.fullName.slice(1);
    typeNames.set(type, name);
  }
  return name;
}

// Resolve JSON field names once per Protobuf type.
function messagePlan(type: protobuf.Type, name: string): MessageFieldPlan[] {
  let plan = messagePlans.get(type);
  if (plan !== undefined) return plan;
  plan = [];
  const jsonFields = schemas().fields[name];
  for (const field of type.fieldsArray) {
    const jsonField = jsonFields?.[field.name];
    const key = jsonField?.name ?? (name.endsWith(".JSONSchemaProps")
      ? schemaExtensions[field.name] ?? (field.name === "ref" ? "$ref" : field.name === "schema" ? "$schema" : field.name)
      : field.name);
    plan.push({ field, key, inline: jsonField?.inline === true });
  }
  messagePlans.set(type, plan);
  return plan;
}

function convertMessageField(field: protobuf.Field, item: unknown): unknown {
  if (field.resolvedType instanceof protobuf.Type) return messageFor(field.resolvedType, item);
  if (field.type === "bytes" && typeof item === "string") return Buffer.from(item, "base64");
  return item;
}

function assignMessageField(result: Record<string, unknown>, field: protobuf.Field, entry: unknown): void {
  if (entry === undefined || entry === null) return;
  if (field.map) {
    const entries = record(entry);
    if (entries !== undefined) result[field.name] = Object.fromEntries(Object.entries(entries)
      .map(([key, item]) => [key, convertMessageField(field, item)]));
  } else if (field.repeated) {
    if (Array.isArray(entry)) result[field.name] = entry.map((item) => convertMessageField(field, item));
  } else {
    result[field.name] = convertMessageField(field, entry);
  }
}

function messageFor(type: protobuf.Type, value: unknown): Record<string, unknown> {
  const name = messageTypeName(type);
  if (name.startsWith("k8s.io.api.") && name.endsWith(".ExtraValue")) {
    return { items: Array.isArray(value) ? value : [] };
  }
  if (name === "k8s.io.apimachinery.pkg.api.resource.Quantity" || name === "k8s.io.apimachinery.pkg.api.resource.QuantityValue") {
    return { string: String(value ?? "0") };
  }
  if (name === "k8s.io.apimachinery.pkg.util.intstr.IntOrString") {
    return typeof value === "string" ? { type: 1, strVal: value } : { type: 0, intVal: value ?? 0 };
  }
  if (name === metaPrefix + "Time" || name === metaPrefix + "MicroTime") return timestampMessage(value, name.endsWith("MicroTime"));
  if (name === metaPrefix + "Duration") return { duration: durationNanoseconds(value) };
  if (name === metaPrefix + "FieldsV1") return { Raw: Buffer.from(canonicalJson(value)) };
  if (name.startsWith(extensionPrefix) && name.endsWith(".JSON")) return { raw: Buffer.from(JSON.stringify(value)) };
  if (name === "k8s.io.apimachinery.pkg.runtime.RawExtension") {
    return { raw: Buffer.from(canonicalJson(value)) };
  }
  if (name.endsWith(".JSONSchemaPropsOrBool")) {
    return typeof value === "boolean" ? { allows: value } : {
      allows: true, schema: messageFor(type.lookupType("JSONSchemaProps"), value),
    };
  }
  if (name.endsWith(".JSONSchemaPropsOrArray") || name.endsWith(".JSONSchemaPropsOrStringArray")) {
    if (Array.isArray(value)) return name.endsWith(".JSONSchemaPropsOrArray")
      ? { jSONSchemas: value.map((entry) => messageFor(type.lookupType("JSONSchemaProps"), entry)) } : { property: value };
    return { schema: messageFor(type.lookupType("JSONSchemaProps"), value) };
  }
  const source = record(value) ?? {};
  const plan = messagePlan(type, name);
  const result: Record<string, unknown> = {};
  for (const entry of plan) assignMessageField(result, entry.field, entry.inline ? source : source[entry.key]);
  return result;
}

export function encodeKubernetesProtobuf(value: unknown): Buffer | undefined {
  const object = record(value);
  if (typeof object?.apiVersion !== "string" || typeof object.kind !== "string") return undefined;
  if (!supportsKubernetesProtobuf(object.apiVersion, object.kind)) return undefined;
  const { root, types } = schemas();
  const name = types[object.apiVersion + "/" + object.kind];
  if (name === undefined) return undefined;
  const type = root.lookupType(name);
  const raw = type.encode(type.fromObject(messageFor(type, object))).finish();
  const envelope = root.lookupType("k8s.io.apimachinery.pkg.runtime.Unknown");
  const encoded = envelope.encode(envelope.fromObject({
    typeMeta: { apiVersion: object.apiVersion, kind: object.kind }, raw,
  })).finish();
  return Buffer.concat([prefix, encoded]);
}

export interface KubernetesProtobufListEncoder {
  readonly header: Buffer;
  encodeItems(items: unknown[]): Buffer;
  itemsByteLength(items: unknown[]): number;
  envelopePrefix(rawLength: number): Buffer;
}

function protobufListType(apiVersion: string, kind: string): protobuf.Type | undefined {
  const { root, types } = schemas();
  const name = types[apiVersion + "/" + kind];
  if (name === undefined) return undefined;
  const type = root.lookupType(name);
  const items = type.fields.items;
  // The header precedes the repeated items in the encoded message.
  return items?.repeated === true && items.resolvedType instanceof protobuf.Type &&
    !type.fieldsArray.some((field) => field !== items && field.id > items.id) ? type : undefined;
}

export function kubernetesProtobufListEncoder(header: Record<string, unknown>): KubernetesProtobufListEncoder | undefined {
  if (typeof header.apiVersion !== "string" || typeof header.kind !== "string" || header.items !== undefined) return undefined;
  if (!supportsKubernetesProtobufList(header.apiVersion, header.kind)) return undefined;
  const type = protobufListType(header.apiVersion, header.kind);
  if (type === undefined) return undefined;
  const envelope = schemas().root.lookupType("k8s.io.apimachinery.pkg.runtime.Unknown");
  const rawField = envelope.fields.raw;
  if (rawField?.type !== "bytes") return undefined;
  const writer = (value: Record<string, unknown>): protobuf.Writer => type.encode(type.fromObject(messageFor(type, value)));
  const encode = (value: Record<string, unknown>): Buffer => {
    const bytes = writer(value).finish();
    return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  };
  const typeMeta = envelope.encode(envelope.fromObject({ typeMeta: { apiVersion: header.apiVersion, kind: header.kind } })).finish();
  return {
    header: encode(header),
    encodeItems: (items) => encode({ items }),
    itemsByteLength: (items) => writer({ items }).len,
    envelopePrefix: (rawLength) => {
      if (!Number.isSafeInteger(rawLength) || rawLength < 0 || rawLength > 0xffff_ffff) throw new RangeError("Protobuf list is too large");
      const tag = protobuf.Writer.create().uint32((rawField.id << 3) | 2).uint32(rawLength).finish();
      return Buffer.concat([prefix, typeMeta, tag]);
    },
  };
}

export function encodeKubernetesProtobufWatchEvent(eventType: string, object: unknown): Buffer | undefined {
  const raw = encodeKubernetesProtobuf(object);
  if (raw === undefined) return undefined;
  const type = schemas().root.lookupType(metaPrefix + "WatchEvent");
  const payload = type.encode(type.fromObject({ type: eventType, object: { raw } })).finish();
  const frame = Buffer.allocUnsafe(4);
  frame.writeUInt32BE(payload.length);
  return Buffer.concat([frame, payload]);
}

export function prefersKubernetesProtobuf(accept: string | undefined, stream = false): boolean {
  if (accept === undefined) return false;
  let protobufQuality = 0;
  let jsonQuality = 0;
  for (const part of accept.split(",")) {
    const [media, ...parameters] = part.trim().toLowerCase().split(";").map((entry) => entry.trim());
    const quality = parameters.find((entry) => entry.startsWith("q="));
    const q = quality === undefined ? 1 : Number(quality.slice(2));
    if (!Number.isFinite(q) || q <= 0 || q > 1 || parameters.some((entry) => entry.startsWith("as="))) continue;
    const streamParameter = parameters.find((entry) => entry.startsWith("stream="));
    if (media === "application/vnd.kubernetes.protobuf" &&
        (stream ? streamParameter === undefined || streamParameter === "stream=watch" : streamParameter === undefined)) {
      protobufQuality = Math.max(protobufQuality, q);
    }
    if (media === "application/json" || media === "*/*" || media === "application/*") jsonQuality = Math.max(jsonQuality, q);
  }
  return protobufQuality > 0 && protobufQuality >= jsonQuality;
}
