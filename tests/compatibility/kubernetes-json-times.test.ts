import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import test from "node:test";
import protobuf from "protobufjs";
import { kubernetesJsonListItemNormalizer, normalizeKubernetesJsonTimes } from "../../src/api/kubernetes-json-times.js";
import { isRecord } from "../../src/api/types.js";

const prefix = "k8s.io.apimachinery.pkg.apis.meta.v1.";
const timestamp = "2026-12-20T12:34:56.123456789+02:30";
const opaque = new Set([prefix + "FieldsV1", "k8s.io.apimachinery.pkg.runtime.RawExtension"]);

test("JSON timestamp plans match Protobuf fields across all registered kinds", () => {
  const source = JSON.parse(readFileSync(new URL("../../upstream/v1.37/kubernetes-protobuf.json", import.meta.url), "utf8")) as {
    schema: protobuf.INamespace; types: Record<string, string>;
    fields: Record<string, Record<string, { name: string; inline?: boolean }>>;
  };
  const root = protobuf.Root.fromJSON(source.schema);
  root.resolveAll();
  const presence = new Map<protobuf.Type, boolean>();
  const hasTime = (type: protobuf.Type): boolean => {
    const cached = presence.get(type);
    if (cached !== undefined) return cached;
    const seen = new Set<protobuf.Type>(), pending = [type];
    while (pending.length > 0) {
      const current = pending.pop()!;
      if (seen.has(current)) continue;
      seen.add(current);
      const name = current.fullName.slice(1);
      if (name === prefix + "Time" || name === prefix + "MicroTime") { presence.set(type, true); return true; }
      if (opaque.has(name)) continue;
      for (const field of current.fieldsArray) if (field.resolvedType instanceof protobuf.Type) pending.push(field.resolvedType);
    }
    presence.set(type, false);
    return false;
  };
  const sample = (type: protobuf.Type, depth: number, seen = new Set<protobuf.Type>()): unknown => {
    const name = type.fullName.slice(1);
    if (name === prefix + "Time" || name === prefix + "MicroTime") return timestamp;
    if (depth === 0 || seen.has(type) || opaque.has(name)) return {};
    const next = new Set(seen).add(type), result: Record<string, unknown> = {};
    for (const field of type.fieldsArray) {
      if (!(field.resolvedType instanceof protobuf.Type) || !hasTime(field.resolvedType)) continue;
      const json = source.fields[name]?.[field.name], key = json?.name ?? field.name;
      const nested = sample(field.resolvedType, depth - 1, next);
      if (json?.inline && isRecord(nested)) Object.assign(result, nested);
      else result[key] = field.map ? { example: nested } : field.repeated ? [nested] : nested;
    }
    return result;
  };
  const expected = (type: protobuf.Type, value: unknown): unknown => {
    const name = type.fullName.slice(1);
    if (name === prefix + "Time" || name === prefix + "MicroTime") {
      return value === timestamp ? "2026-12-20T10:04:56" + (name.endsWith("MicroTime") ? ".123456" : "") + "Z" : value;
    }
    if (!isRecord(value) || opaque.has(name)) return value;
    let result = value;
    for (const field of type.fieldsArray) {
      if (!(field.resolvedType instanceof protobuf.Type) || !hasTime(field.resolvedType)) continue;
      const json = source.fields[name]?.[field.name], key = json?.name ?? field.name, nested = field.resolvedType;
      if (json?.inline) { result = expected(nested, result) as Record<string, unknown>; continue; }
      const entry = value[key];
      if (entry == null) continue;
      let normalized: unknown;
      if (field.map && isRecord(entry)) normalized = Object.fromEntries(Object.entries(entry).map(([k, v]) => [k, expected(nested, v)]));
      else if (field.repeated && Array.isArray(entry)) normalized = entry.map((item) => expected(nested, item));
      else normalized = expected(nested, entry);
      result = { ...result, [key]: normalized };
    }
    return result;
  };
  for (const [gvk, name] of Object.entries(source.types)) {
    const split = gvk.lastIndexOf("/"), type = root.lookupType(name);
    const value = { apiVersion: gvk.slice(0, split), kind: gvk.slice(split + 1), ...sample(type, 6) as object };
    assert.deepEqual(normalizeKubernetesJsonTimes(value), expected(type, value), gvk);
    const items = type.fields.items;
    if (items?.repeated && items.resolvedType instanceof protobuf.Type) {
      const item = sample(items.resolvedType, 6);
      assert.deepEqual(kubernetesJsonListItemNormalizer(value)(item), expected(items.resolvedType, item), gvk + " items");
    }
  }
});

test("JSON timestamp normalization reads its catalog without loading the Protobuf codec", () => {
  const moduleUrl = new URL("../../src/api/kubernetes-json-times.js", import.meta.url).href;
  const script = `
    import { createRequire } from "node:module";
    const require = createRequire(import.meta.url);
    const { normalizeKubernetesJsonTimes } = await import(${JSON.stringify(moduleUrl)});
    const result = normalizeKubernetesJsonTimes({ apiVersion: "v1", kind: "Pod", metadata: { creationTimestamp: "2026-01-02T03:04:05.123Z" } });
    console.log(JSON.stringify({ timestamp: result.metadata.creationTimestamp, codecLoaded: Object.keys(require.cache).some((path) => path.includes("/protobufjs/")) }));
  `;
  const result = JSON.parse(execFileSync(process.execPath, ["--import", "tsx", "--input-type=module", "-e", script], { encoding: "utf8" })) as {
    timestamp: string; codecLoaded: boolean;
  };
  assert.equal(result.timestamp, "2026-01-02T03:04:05Z");
  assert.equal(result.codecLoaded, false);
  execFileSync(process.execPath, [fileURLToPath(new URL("../../scripts/generate-kubernetes-json-times.mjs", import.meta.url)), "--check"]);
});
