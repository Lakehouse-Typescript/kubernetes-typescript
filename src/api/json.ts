import { isRecord } from "./types.js";

export function record(value: unknown): Record<string, unknown> | undefined {
  return isRecord(value) ? value : undefined;
}

export function records(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.filter(isRecord) : [];
}

export function escapeJsonHtml(json: string): string {
  return json.replace(/[<>&\u2028\u2029]/g, (character) =>
    "\\u" + character.charCodeAt(0).toString(16).padStart(4, "0"));
}

// Match encoding/json's map ordering and HTML escaping for raw Kubernetes patches.
export function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return "[" + value.map(canonicalJson).join(",") + "]";
  const object = record(value);
  if (object !== undefined) {
    const keys = Object.keys(object).filter((key) => object[key] !== undefined)
      .sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
    return "{" + keys.map((key) => canonicalJson(key) + ":" + canonicalJson(object[key])).join(",") + "}";
  }
  return escapeJsonHtml(JSON.stringify(value) ?? "null");
}
