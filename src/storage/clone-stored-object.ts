import { clonePlainObjectWithShape } from "../util/clone.js";

// Stored versions are immutable. Remember which versions are trees so repeated
// reads can copy them without building a graph-identity map.
const treeVersions = new WeakMap<object, boolean>();
function cloneTree(value: unknown): unknown {
  if (value === null || typeof value !== "object") return value;
  if (Array.isArray(value)) {
    const result: unknown[] = new Array(value.length);
    for (let index = 0; index < value.length; index++) result[index] = cloneTree(value[index]);
    return result;
  }
  const result: Record<string, unknown> = {};
  const keys = Object.keys(value);
  for (let index = 0; index < keys.length; index++) {
    const key = keys[index]!;
    const item = cloneTree((value as Record<string, unknown>)[key]);
    if (key === "__proto__") Object.defineProperty(result, key, { value: item, writable: true, configurable: true, enumerable: true });
    else result[key] = item;
  }
  return result;
}

// Stored versions come from structuredClone or JSON decoding. Preserve graph
// identity and use the native clone for values outside plain objects and arrays.
export function cloneStoredObject<T>(value: T): T {
  const root = value !== null && typeof value === "object" ? value : undefined;
  const tree = root === undefined ? undefined : treeVersions.get(root);
  if (tree === true) {
    try { return cloneTree(value) as T; }
    catch (error) {
      if (!(error instanceof RangeError)) throw error;
      if (root !== undefined) treeVersions.set(root, false);
      return structuredClone(value);
    }
  }
  const result = clonePlainObjectWithShape(value);
  if (root !== undefined && tree === undefined) treeVersions.set(root, result.tree);
  return result.value;
}

// Copy a caller's object into storage and remember its shape, so later reads take the fast path.
export function cloneIncomingObject<T extends object>(value: T): T {
  const result = clonePlainObjectWithShape(value);
  treeVersions.set(result.value, result.tree);
  return result.value;
}

// Decoded JSON never shares references between its fields.
export function markDecodedObject(value: object): void {
  treeVersions.set(value, true);
}
