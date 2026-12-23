import { record } from "./json.js";
import type { KubernetesObject } from "./types.js";

export function defaultCustomResource(value: unknown, schema: Record<string, unknown>): unknown {
  if (value === null && schema.nullable !== true && schema.default != null) {
    return defaultCustomResource(structuredClone(schema.default), { ...schema, default: undefined });
  }
  if (Array.isArray(value)) {
    const items = record(schema.items);
    return items === undefined ? value : value.map((item) => defaultCustomResource(item, items));
  }
  const object = record(value);
  if (object === undefined) return value;
  const properties = record(schema.properties) ?? {};
  const additional = record(schema.additionalProperties);
  const result: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(object)) {
    const child = (Object.hasOwn(properties, key) ? record(properties[key]) : undefined) ?? additional;
    if (entry === null && child !== undefined && child.nullable !== true && child.default == null) continue;
    Object.defineProperty(result, key, {
      value: child === undefined ? entry : defaultCustomResource(entry, child),
      enumerable: true, configurable: true, writable: true,
    });
  }
  for (const [key, definition] of Object.entries(properties)) {
    const child = record(definition);
    if (!Object.hasOwn(object, key) && child !== undefined && child.default != null) {
      Object.defineProperty(result, key, {
        value: defaultCustomResource(structuredClone(child.default), child),
        enumerable: true, configurable: true, writable: true,
      });
    }
  }
  return result;
}

export function pruneCustomResource(value: unknown, schema: Record<string, unknown>): unknown {
  const prune = (item: unknown, current: Record<string, unknown> | undefined, root: boolean, skip: boolean): unknown => {
    const preserve = skip || current?.["x-kubernetes-preserve-unknown-fields"] === true;
    if (Array.isArray(item)) {
      const items = record(current?.items);
      return item.map((entry) => prune(entry, items, false, preserve));
    }
    const object = record(item);
    if (object === undefined) return item;
    const embedded = root || current?.["x-kubernetes-embedded-resource"] === true;
    const properties = record(current?.properties) ?? {};
    const additional = current?.additionalProperties;
    const result: Record<string, unknown> = {};
    for (const [key, child] of Object.entries(object)) {
      let next: unknown;
      if (embedded && ["apiVersion", "kind", "metadata"].includes(key)) next = child;
      else {
        const childSchema = Object.hasOwn(properties, key) ? record(properties[key]) : record(additional);
        if (childSchema !== undefined) {
          if (child === null && childSchema.nullable !== true && childSchema.default == null) continue;
          next = prune(child, childSchema, false, false);
        } else if (typeof additional === "boolean") next = prune(child, undefined, false, false);
        else if (preserve) next = child;
        else continue;
      }
      Object.defineProperty(result, key, { value: next, enumerable: true, configurable: true, writable: true });
    }
    return result;
  };
  return prune(value, schema, true, false);
}

/** Fills the fields that upstream defaults when it decodes a CustomResourceDefinition. */
export function defaultCustomResourceDefinition(definition: KubernetesObject): void {
  const spec = record(definition.spec);
  if (spec === undefined) return;
  const names = record(spec.names);
  if (names !== undefined && typeof names.kind === "string" && names.kind !== "") {
    if (names.singular === undefined || names.singular === "") names.singular = names.kind.toLowerCase();
    if (names.listKind === undefined || names.listKind === "") names.listKind = names.kind + "List";
  }
  spec.conversion ??= { strategy: "None" };
  const service = record(record(record(record(spec.conversion)?.webhook)?.clientConfig)?.service);
  if (service !== undefined) service.port ??= 443;
}
