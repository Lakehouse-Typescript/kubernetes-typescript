import { types } from "node:util";

const unsupported = Symbol("unsupported clone value");
interface CloneShape { tree: boolean }

function clonePlain(value: unknown, seen: WeakMap<object, object>, shape: CloneShape): unknown {
  if (value === null || typeof value !== "object") {
    if (typeof value === "function" || typeof value === "symbol") throw unsupported;
    return value;
  }
  if (types.isProxy(value)) throw unsupported;
  const existing = seen.get(value);
  if (existing !== undefined) { shape.tree = false; return existing; }
  const array = Array.isArray(value);
  if (!array) {
    const prototype = Object.getPrototypeOf(value) as unknown;
    if (prototype !== Object.prototype && prototype !== null) throw unsupported;
  }
  const result: Record<string, unknown> = array ? new Array(value.length) as unknown as Record<string, unknown> : {};
  seen.set(value, result);
  const keys = Object.keys(value);
  if (array && keys.length !== value.length) shape.tree = false;
  for (let index = 0; index < keys.length; index++) {
    const key = keys[index]!;
    if (array && key !== String(index)) shape.tree = false;
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    // Let the native clone handle accessors before any getter can run twice.
    if (descriptor === undefined || !Object.hasOwn(descriptor, "value")) throw unsupported;
    const item = clonePlain(descriptor.value, seen, shape);
    if (key === "__proto__") Object.defineProperty(result, key, { value: item, writable: true, configurable: true, enumerable: true });
    else result[key] = item;
  }
  return result;
}

export function clonePlainObjectWithShape<T>(value: T): { value: T; tree: boolean } {
  const shape = { tree: true };
  try {
    return { value: clonePlain(value, new WeakMap(), shape) as T, tree: shape.tree };
  } catch (error) {
    if (error !== unsupported && !(error instanceof RangeError)) throw error;
    return { value: structuredClone(value), tree: false };
  }
}

// Copy mutable JSON-shaped values while preserving shared references and cycles.
export function clonePlainObject<T>(value: T): T {
  if (value === null || (typeof value !== "object" && typeof value !== "function" && typeof value !== "symbol")) return value;
  return clonePlainObjectWithShape(value).value;
}
