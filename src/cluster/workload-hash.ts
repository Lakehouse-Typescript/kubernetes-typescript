import { readFileSync } from "node:fs";
import { canonicalJson, escapeJsonHtml, record } from "../api/json.js";

interface GoField {
  name: string;
  json: string;
  type: number;
  inline?: boolean;
  ignored?: boolean;
  empty?: boolean;
  zero?: boolean;
}

interface GoType {
  name: string;
  kind: string;
  elem?: number;
  key?: number;
  fields?: GoField[];
  special?: string;
  zero?: string;
}

interface GoSchema {
  root: number;
  types: GoType[];
}

let schema: GoSchema | undefined;

// The schema preserves Go field order and types for Kubernetes' hash formatting.
function workloadSchema(): GoSchema {
  schema ??= JSON.parse(readFileSync(new URL("../../upstream/v1.37/workload-hash-schema.json", import.meta.url), "utf8")) as GoSchema;
  return schema;
}

function withoutType(value: string, name: string, showType: boolean): string {
  return showType ? value : value.slice(name.length + 2);
}

function goTime(value: unknown, type: GoType, showType: boolean): string {
  if (typeof value !== "string" || value.length === 0) return withoutType(type.zero!, type.name, showType);
  const milliseconds = Date.parse(value);
  if (!Number.isFinite(milliseconds)) return withoutType(type.zero!, type.name, showType);
  const fraction = /\.(\d+)/.exec(value)?.[1] ?? "";
  const nanos = Number(fraction.padEnd(9, "0").slice(0, 9));
  const seconds = BigInt(Math.floor(milliseconds / 1000)) + 62_135_596_800n;
  const local = "{name:(string) zone:([]time.zone)<nil> tx:([]time.zoneTrans)<nil> extend:(string) cacheStart:(int64)0 cacheEnd:(int64)0 cacheZone:(*time.zone)<nil>}";
  return (showType ? "(" + type.name + ")" : "") + "{Time:(time.Time){wall:(uint64)" + nanos +
    " ext:(int64)" + seconds + " loc:(*time.Location)" + local + "}}";
}

const decimalSuffixes: Record<string, number> = { "": 0, n: -9, u: -6, m: -3, k: 3, M: 6, G: 9, T: 12, P: 15, E: 18 };
const binarySuffixes: Record<string, number> = { Ki: 10, Mi: 20, Gi: 30, Ti: 40, Pi: 50, Ei: 60 };
const maxInt64 = (1n << 63n) - 1n;

interface QuantityParts {
  scaled: bigint;
  scale: number;
  format: string;
  cached: string;
  decimal?: string;
  unscaled?: bigint;
  decimalScale?: number;
}

function quantityParts(value: unknown): QuantityParts | undefined {
  if (value === undefined || value === null) return undefined;
  const text = String(value);
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(.*)$/.exec(text);
  if (match === null || (!match[2] && !match[3])) return undefined;
  const sign = match[1] === "-" ? -1n : 1n;
  const numerator = (match[2] ?? "").replace(/^0+/, "") || "0";
  const fraction = match[3] ?? "";
  const suffix = match[4] ?? "";
  const binary = Object.hasOwn(binarySuffixes, suffix);
  const exponentMatch = /^[eE]([+-]?\d+)$/.exec(suffix);
  if (!binary && !Object.hasOwn(decimalSuffixes, suffix) && exponentMatch === null) {
    return undefined;
  }
  const exponent = binary ? binarySuffixes[suffix]! : exponentMatch !== null
    ? Number(exponentMatch[1]) : decimalSuffixes[suffix]!;
  let format = binary ? "BinarySI" : exponentMatch !== null ? "DecimalExponent" : "DecimalSI";
  let scaled = 0n;
  let scale = binary ? -fraction.length : exponent - fraction.length;
  let cached = "";
  let decimal: string | undefined;
  let unscaled: bigint | undefined;
  let decimalScale: number | undefined;
  if (text === "0") {
    cached = "0";
  } else {
    const precision = binary
      ? fraction.length === 0 ? 14 - numerator.length - Math.floor(exponent * 3 / 10) : -1
      : 18 - numerator.length - fraction.length;
    const digits = numerator + fraction;
    const number = BigInt(digits);
    const product = binary ? number * (1n << BigInt(exponent)) : number;
    if (precision >= 0 && scale >= -9 && product <= maxInt64) {
      scaled = sign * product;
      if (binary ? exponent % 10 === 0 && (number & 7n) !== 0n
        : scale % 3 === 0 && !digits.endsWith("000") && digits[0] !== "0") cached = text;
    } else {
      const power = binary ? 9 - fraction.length : exponent - fraction.length + 9;
      if (Math.abs(power) > 10_000) return undefined;
      unscaled = binary ? number * (1n << BigInt(exponent)) : number;
      if (power >= 0) unscaled *= 10n ** BigInt(power);
      else {
        const divisor = 10n ** BigInt(-power);
        unscaled = (unscaled + divisor - 1n) / divisor;
      }
      decimalScale = 9;
      if (unscaled === 0n) decimalScale = fraction.length - (binary ? 0 : exponent);
      if (binary && unscaled > maxInt64 * 1_000_000_000n) {
        unscaled = maxInt64;
        decimalScale = 0;
      }
      if (binary && unscaled > 0n && unscaled < 1_000_000_000n) format = "DecimalSI";
      const words: string[] = [];
      for (let remaining = unscaled; remaining > 0n; remaining >>= 64n) words.push(String(remaining & ((1n << 64n) - 1n)));
      decimal = "{unscaled:(big.Int){neg:(bool)" + String(sign < 0n && unscaled !== 0n) +
        " abs:(big.nat)" + (words.length === 0 ? "<nil>" : "[" + words.join(" ") + "]") + "} scale:(inf.Scale)" + decimalScale + "}";
      scale = 0;
      unscaled *= sign;
    }
  }
  return { scaled, scale, format, cached, decimal, unscaled, decimalScale };
}

function goQuantity(value: unknown, type: GoType, showType: boolean): string {
  const parts = quantityParts(value);
  if (parts === undefined) return withoutType(type.zero!, type.name, showType);
  const result = "{i:(resource.int64Amount){value:(int64)" + parts.scaled + " scale:(resource.Scale)" + parts.scale +
    "} d:(resource.infDecAmount){Dec:(*inf.Dec)" + (parts.decimal ?? "<nil>") +
    "} s:(string)" + parts.cached + " Format:(resource.Format)" + parts.format + "}";
  return (showType ? "(" + type.name + ")" : "") + result;
}

function canonicalQuantity(value: unknown): string {
  const parts = quantityParts(value);
  if (parts === undefined) return "0";
  if (parts.cached !== "") return parts.cached;
  let mantissa = parts.unscaled ?? parts.scaled;
  let exponent = parts.unscaled === undefined ? parts.scale : -(parts.decimalScale ?? 0);
  if (mantissa === 0n) return "0";
  if (Math.abs(exponent) > 10_000) return String(value);
  if (parts.format === "BinarySI") {
    const divisor = exponent < 0 ? 10n ** BigInt(-exponent) : 1n;
    const integer = exponent < 0 ? mantissa / divisor : mantissa * 10n ** BigInt(exponent);
    if ((mantissa % divisor === 0n) && (integer >= 1024n || integer <= -1024n)) {
      let power = 0;
      let amount = integer;
      while (amount % 1024n === 0n) {
        amount /= 1024n;
        power += 10;
      }
      const suffix = Object.entries(binarySuffixes).find(([, scale]) => scale === power)?.[0] ?? "";
      return String(amount) + suffix;
    }
  }
  while (mantissa % 10n === 0n) {
    mantissa /= 10n;
    exponent += 1;
  }
  while (exponent % 3 !== 0) {
    mantissa *= 10n;
    exponent -= 1;
  }
  const suffix = parts.format === "DecimalExponent" && exponent !== 0 ? "e" + exponent :
    Object.entries(decimalSuffixes).find(([, scale]) => scale === exponent)?.[0] ?? "";
  return String(mantissa) + suffix;
}

function goEmpty(type: GoType, value: unknown): boolean {
  switch (type.kind) {
    case "ptr": return value === undefined || value === null;
    case "slice": return !Array.isArray(value) || value.length === 0;
    case "map": return Object.keys(record(value) ?? {}).length === 0;
    case "struct": return false;
    case "string": return value === undefined || value === null || value === "";
    case "bool": return value !== true;
    default: return value === undefined || value === null || value === 0;
  }
}

function goJsonValue(typeId: number, value: unknown): unknown {
  const types = workloadSchema().types;
  const type = types[typeId]!;
  if (type.special === "quantity") return canonicalQuantity(value);
  if (type.special === "intOrString") return value ?? 0;
  if (type.special === "fields") return value ?? null;
  if (type.special === "time") {
    if (typeof value !== "string") return null;
    const time = Date.parse(value);
    if (!Number.isFinite(time) || time === Date.parse("0001-01-01T00:00:00Z")) return null;
    return new Date(time).toISOString().replace(/\.\d{3}Z$/, "Z");
  }
  switch (type.kind) {
    case "ptr": return value === undefined || value === null ? null : goJsonValue(type.elem!, value);
    case "slice": return Array.isArray(value) ? value.map((entry) => goJsonValue(type.elem!, entry)) : null;
    case "map": {
      const source = record(value);
      return source === undefined ? null : Object.fromEntries(Object.entries(source).map(([key, entry]) => [key, goJsonValue(type.elem!, entry)]));
    }
    case "struct": {
      const source = record(value) ?? {};
      const result: Record<string, unknown> = {};
      for (const field of type.fields ?? []) {
        if (field.ignored) continue;
        const entry = field.inline ? source : source[field.json];
        const fieldType = types[field.type]!;
        if (field.empty && goEmpty(fieldType, entry)) continue;
        if (field.zero && (entry == null || fieldType.special === "time" && goJsonValue(field.type, entry) === null)) continue;
        const encoded = goJsonValue(field.type, entry);
        if (field.inline) Object.assign(result, record(encoded));
        else result[field.json] = encoded;
      }
      return result;
    }
    case "string": return typeof value === "string" ? value : "";
    case "bool": return value === true;
    default: return value ?? 0;
  }
}

export function podTemplateJson(template: unknown): Record<string, unknown> {
  return goJsonValue(workloadSchema().root, template) as Record<string, unknown>;
}

export function workloadRevisionData(template: unknown): Record<string, unknown> {
  return { spec: { template: { ...podTemplateJson(template), $patch: "replace" } } };
}

export function controllerRevisionHash(data: unknown, collisionCount?: number): string {
  // ControllerRevision uses FNV-1 over the JSON patch.
  let hash = 2_166_136_261;
  const bytes = Buffer.from(canonicalJson(data) + (collisionCount === undefined ? "" : String(collisionCount)));
  for (const byte of bytes) hash = (Math.imul(hash, 16_777_619) ^ byte) >>> 0;
  return safeEncodeHash(hash);
}

function formatGo(typeId: number, value: unknown, showType: boolean, wireFields = false): string {
  const types = workloadSchema().types;
  const type = types[typeId]!;
  const prefix = showType ? "(" + type.name + ")" : "";
  if (type.special === "quantity") return goQuantity(value, type, showType);
  if (type.special === "time") return goTime(value, type, showType);
  if (type.special === "intOrString") {
    if (value === undefined || value === null) return withoutType(type.zero!, type.name, showType);
    const string = typeof value === "string";
    return prefix + "{Type:(intstr.Type)" + (string ? 1 : 0) + " IntVal:(int32)" +
      (string ? 0 : String(value)) + " StrVal:(string)" + (string ? value : "") + "}";
  }
  if (type.special === "fields") {
    if (value === undefined || value === null) return withoutType(type.zero!, type.name, showType);
    const json = JSON.stringify(value);
    const bytes = Buffer.from(wireFields ? escapeJsonHtml(json) : json);
    return prefix + "{Raw:([]uint8)[" + [...bytes].join(" ") + "]}";
  }
  switch (type.kind) {
    case "ptr":
      return value === undefined || value === null ? prefix + "<nil>" : prefix + formatGo(type.elem!, value, false, wireFields);
    case "slice":
      if (!Array.isArray(value)) return prefix + "<nil>";
      return prefix + "[" + value.map((entry) => formatGo(type.elem!, entry, false, wireFields)).join(" ") + "]";
    case "map": {
      const source = record(value);
      if (source === undefined) return prefix + "<nil>";
      const keys = Object.keys(source).sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
      return prefix + "map[" + keys.map((key) => key + ":" + formatGo(type.elem!, source[key], false, wireFields)).join(" ") + "]";
    }
    case "struct": {
      const source = record(value) ?? {};
      return prefix + "{" + (type.fields ?? []).map((field) =>
        field.name + ":" + formatGo(field.type, field.inline ? source : field.ignored ? undefined : source[field.json], true, wireFields),
      ).join(" ") + "}";
    }
    case "bool": return prefix + String(value === true);
    case "string": return prefix + (typeof value === "string" ? value : "");
    default: return prefix + String(value ?? 0);
  }
}

export function podTemplateHashDump(template: unknown): string {
  return formatGo(workloadSchema().root, template, true);
}

export function safeEncodeHash(value: number): string {
  const alphabet = "bcdfghjklmnpqrstvwxz2456789";
  return [...String(value >>> 0)].map((character) => alphabet[character.charCodeAt(0) % alphabet.length]).join("");
}

function hashPodTemplate(dump: string, collisionCount?: number): string {
  let hash = 2_166_136_261;
  const append = (bytes: Uint8Array): void => {
    for (const byte of bytes) hash = Math.imul(hash ^ byte, 16_777_619) >>> 0;
  };
  append(Buffer.from(dump));
  if (collisionCount !== undefined) {
    const bytes = Buffer.alloc(8);
    bytes.writeUInt32LE(collisionCount >>> 0);
    append(bytes);
  }
  return safeEncodeHash(hash);
}

export function podTemplateHash(template: unknown, collisionCount?: number): string {
  return hashPodTemplate(podTemplateHashDump(template), collisionCount);
}

export function controllerPodTemplateHash(template: unknown, collisionCount?: number): string {
  // Controllers receive the serialized API object, including canonical quantities.
  return hashPodTemplate(formatGo(workloadSchema().root, podTemplateJson(template), true, true), collisionCount);
}
