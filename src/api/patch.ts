import { isDeepStrictEqual } from "node:util";
import { ApiError } from "./errors.js";
import { FieldSchema } from "./field-schema.js";
import { identityJson } from "./json.js";
import type { ResourceDefinition } from "./resources.js";
import { isRecord, type KubernetesObject } from "./types.js";
import { copyPlainObject } from "../util/clone.js";

export { applyServerSideApply, mergeAppliedValue, trackUpdateManagedFields } from "./managed-fields.js";

type RecordValue = Record<string, unknown>;

function ownValue(object: RecordValue, key: string): unknown {
  return Object.hasOwn(object, key) ? object[key] : undefined;
}

function setOwnValue(object: RecordValue, key: string, value: unknown): void {
  Object.defineProperty(object, key, { value, enumerable: true, configurable: true, writable: true });
}

const deletePatch = Symbol("delete strategic patch value");

function strategicListIdentity(value: unknown, key: string | undefined): string | undefined {
  if (key === undefined) return isRecord(value) || Array.isArray(value) ? undefined : identityJson(value);
  return isRecord(value) && Object.hasOwn(value, key) ? identityJson(value[key]) : undefined;
}

// Go sorts lists of up to twelve entries by insertion. The order it gives longer lists with unknown entries is unspecified.
const insertionSortLimit = 12;

/** Sorts by live position. Like upstream, entries absent from the live order go before entries with a known position. */
function sortByLiveOrder(entries: unknown[], position: (entry: unknown) => number | undefined): unknown[] {
  const items = entries.map((entry) => ({ entry, position: position(entry) }));
  const known = items.filter((item) => item.position !== undefined);
  if (known.length === items.length || items.length > insertionSortLimit) {
    return [...items.filter((item) => item.position === undefined).reverse(),
      ...known.sort((left, right) => left.position! - right.position!)].map((item) => item.entry);
  }
  for (let index = 1; index < items.length; index++) {
    for (let current = index; current > 0; current--) {
      const left = items[current]!, right = items[current - 1]!;
      if (left.position !== undefined && right.position !== undefined && left.position >= right.position) break;
      items[current - 1] = left;
      items[current] = right;
    }
  }
  return items.map((item) => item.entry);
}

function orderStrategicList(list: unknown[], order: unknown[], original: unknown[], key: string | undefined): unknown[] {
  const positions = (entries: unknown[], validate: boolean): Map<string, number> => {
    const result = new Map<string, number>();
    for (const [index, entry] of entries.entries()) {
      const identity = strategicListIdentity(entry, key);
      if (identity === undefined) {
        if (validate) throw new ApiError("BadRequest", "strategic list order entry is missing its merge key");
      } else if (!result.has(identity)) result.set(identity, index);
    }
    return result;
  };
  const patchPositions = positions(order, true);
  const originalPositions = positions(original, false);
  const patchItems: Array<{ entry: unknown; position: number }> = [], unpatched: unknown[] = [];
  for (const entry of list) {
    const position = patchPositions.get(strategicListIdentity(entry, key) ?? "");
    if (position === undefined) unpatched.push(entry);
    else patchItems.push({ entry, position });
  }
  patchItems.sort((left, right) => left.position - right.position);
  const livePosition = (entry: unknown): number | undefined => originalPositions.get(strategicListIdentity(entry, key) ?? "");
  const serverItems = sortByLiveOrder(unpatched, livePosition);
  const result: unknown[] = [];
  let serverIndex = 0, patchIndex = 0;
  while (serverIndex < serverItems.length && patchIndex < patchItems.length) {
    const server = serverItems[serverIndex], patch = patchItems[patchIndex]!.entry;
    const serverPosition = livePosition(server), patchPosition = livePosition(patch);
    if (serverPosition !== undefined && patchPosition !== undefined && serverPosition < patchPosition) {
      result.push(server);
      serverIndex++;
    } else {
      result.push(patch);
      patchIndex++;
    }
  }
  return [...result, ...serverItems.slice(serverIndex), ...patchItems.slice(patchIndex).map(({ entry }) => entry)];
}

/** The live list as upstream sees it after merging the patch in place: shifted by deletions and overwritten by additions. */
function strategicLiveOrder(original: unknown[], patch: unknown[], key: string | undefined): unknown[] {
  if (key === undefined) return original;
  const identity = (entry: unknown): string | undefined => strategicListIdentity(entry, key);
  const deletions = new Set(patch.filter((entry) => isRecord(entry) && entry.$patch === "delete").map(identity));
  const kept: unknown[] = [], removed = new Map<string | undefined, number[]>();
  for (const [index, entry] of original.entries()) {
    const entryIdentity = identity(entry);
    if (!deletions.has(entryIdentity)) kept.push(entry);
    else if (!removed.get(entryIdentity)?.push(index)) removed.set(entryIdentity, [index]);
  }
  // Each deletion shifts the tail left by one, which leaves the last remaining entry in the freed slot as well.
  const freed: unknown[] = [], gone = new Set<number>();
  let last = original.length - 1;
  for (const index of [...deletions].flatMap((entry) => removed.get(entry) ?? [])) {
    while (gone.has(last)) last--;
    freed.push(original[last]);
    gone.add(index);
  }
  const backing = [...kept, ...freed.reverse()];
  if (patch.some((entry) => isRecord(entry) && entry.$patch === "replace")) return backing;
  const present = new Set(kept.map(identity));
  let length = kept.length;
  for (const entry of patch) {
    const entryIdentity = identity(entry);
    if ((isRecord(entry) && entry.$patch !== undefined) || present.has(entryIdentity)) continue;
    present.add(entryIdentity);
    backing[length++] = entry;
  }
  return backing.slice(0, original.length);
}

/** Finds list items by merge key without scanning the list for each patch entry. */
class MergeList {
  private positions: Map<string, number[]> | undefined;
  private readonly removed = new Set<number>();

  constructor(readonly items: unknown[], private readonly key: string) {}

  private index(): Map<string, number[]> {
    if (this.positions === undefined) {
      this.positions = new Map();
      for (let index = 0; index < this.items.length; index++) this.record(this.positions, index);
    }
    return this.positions;
  }

  private record(positions: Map<string, number[]>, index: number): void {
    const item = this.items[index];
    if (!isRecord(item) || item[this.key] === undefined) return;
    const identity = identityJson(item[this.key]);
    const existing = positions.get(identity);
    if (existing === undefined) positions.set(identity, [index]);
    else existing.push(index);
  }

  /** The first remaining item with this merge key. */
  find(value: unknown): number {
    return this.index().get(identityJson(value))?.[0] ?? -1;
  }

  add(item: unknown): void {
    this.items.push(item);
    this.record(this.index(), this.items.length - 1);
  }

  remove(value: unknown): void {
    const index = this.index().get(identityJson(value))?.shift();
    if (index !== undefined) this.removed.add(index);
  }

  remaining(): unknown[] {
    return this.removed.size === 0 ? this.items : this.items.filter((_, index) => !this.removed.has(index));
  }
}

export function applyStrategicMergePatch(target: unknown, patch: unknown, resource: ResourceDefinition): unknown {
  // Merges into the current value in place. The target is copied once, before the first merge.
  const merge = (current: unknown, incoming: unknown, schema: FieldSchema): unknown | typeof deletePatch => {
    if (!isRecord(incoming)) return structuredClone(incoming);
    const directive = incoming.$patch;
    if (directive === "delete") return deletePatch;
    const live = new Map<string, unknown>();
    for (const directiveKey of Object.keys(incoming)) {
      if (!directiveKey.startsWith("$setElementOrder/")) continue;
      const key = directiveKey.slice("$setElementOrder/".length);
      const value = isRecord(current) ? ownValue(current, key) : undefined;
      live.set(key, Array.isArray(value) ? [...value] : value);
    }
    const output: RecordValue = directive === "replace" || !isRecord(current) ? {} : current;
    // Like upstream applyRetainKeysDirective, the directive applies wherever it appears, including list items.
    if (Object.hasOwn(incoming, "$retainKeys")) {
      const retainKeys = incoming.$retainKeys;
      if (!Array.isArray(retainKeys)) throw new ApiError("BadRequest", "$retainKeys must be a list of field names");
      const retained = new Set(retainKeys.filter((key): key is string => typeof key === "string"));
      for (const [key, value] of Object.entries(incoming)) {
        if (value === null || key === "$retainKeys" || key === "$patch" || key.startsWith("$deleteFromPrimitiveList/") ||
            key.startsWith("$setElementOrder/") || retained.has(key)) continue;
        throw new ApiError("BadRequest", "strategic patch field " + key + " is not listed in $retainKeys");
      }
      for (const key of Object.keys(output)) if (!retained.has(key)) delete output[key];
    }
    for (const [key, value] of Object.entries(incoming)) {
      if (key === "$patch" || key === "$retainKeys" || key.startsWith("$deleteFromPrimitiveList/") || key.startsWith("$setElementOrder/")) continue;
      if (value === null) {
        delete output[key];
      } else if (Array.isArray(value)) {
        const listSchema = schema.field(key);
        const listMergeKey = listSchema.mergeKey;
        if (!listSchema.mergesList) {
          setOwnValue(output, key, structuredClone(value));
          continue;
        }
        if (listMergeKey === undefined) {
          const currentList = ownValue(output, key);
          const original = Array.isArray(currentList) ? currentList : [];
          const merged = [...original], present = new Set(original.map((item) => strategicListIdentity(item, undefined)));
          for (const entry of value) {
            const identity = strategicListIdentity(entry, undefined);
            if (identity === undefined) throw new ApiError("BadRequest", "strategic primitive lists require scalar entries");
            if (present.has(identity)) continue;
            present.add(identity);
            merged.push(entry);
          }
          setOwnValue(output, key, orderStrategicList(merged, value, original, undefined));
          continue;
        }
        const replaceList = value.some((entry) => isRecord(entry) && entry.$patch === "replace");
        const additions = value.filter((entry) => !isRecord(entry) || entry.$patch !== "replace");
        const currentList = ownValue(output, key);
        const original = Array.isArray(currentList) ? [...currentList] : [];
        const merged = new MergeList(replaceList ? [] : [...original], listMergeKey);
        for (const rawEntry of additions) {
          if (!isRecord(rawEntry)) {
            throw new ApiError("BadRequest", "strategic merge lists require object entries with a merge key");
          }
          if (rawEntry.$patch !== undefined && rawEntry.$patch !== "delete") {
            throw new ApiError("BadRequest", "unsupported strategic list patch directive");
          }
          const entryKey = rawEntry[listMergeKey];
          if (entryKey === undefined) {
            throw new ApiError("BadRequest", "strategic merge list entry is missing " + listMergeKey);
          }
          if (rawEntry.$patch === "delete") {
            if (!replaceList) merged.remove(entryKey);
            continue;
          }
          const index = merged.find(entryKey);
          if (index >= 0) merged.items[index] = merge(merged.items[index], rawEntry, listSchema.item);
          else merged.add(merge({}, rawEntry, listSchema.item));
        }
        setOwnValue(output, key, replaceList ? merged.remaining() : orderStrategicList(
          merged.remaining(), additions, original, listMergeKey,
        ));
      } else {
        const updated = merge(ownValue(output, key), value, schema.field(key));
        if (updated === deletePatch) delete output[key];
        else setOwnValue(output, key, updated);
      }
    }
    for (const [directiveKey, value] of Object.entries(incoming)) {
      const prefix = directiveKey.startsWith("$deleteFromPrimitiveList/") ? "$deleteFromPrimitiveList/"
        : directiveKey.startsWith("$setElementOrder/") ? "$setElementOrder/" : undefined;
      if (prefix === undefined) continue;
      const key = directiveKey.slice(prefix.length);
      const listSchema = schema.field(key);
      const mergeKeyValue = listSchema.mergeKey;
      if (key === "" || !Array.isArray(value) || !listSchema.mergesList ||
          (prefix === "$deleteFromPrimitiveList/" && mergeKeyValue !== undefined)) {
        throw new ApiError("BadRequest", "invalid strategic list directive " + directiveKey);
      }
      const currentList = ownValue(output, key);
      const list = Array.isArray(currentList) ? currentList : [];
      if (prefix === "$deleteFromPrimitiveList/") {
        const deleted = new Set(value.map((entry) => strategicListIdentity(entry, undefined)));
        if (deleted.has(undefined)) throw new ApiError("BadRequest", "strategic primitive lists require scalar entries");
        setOwnValue(output, key, list.filter((entry) => !deleted.has(strategicListIdentity(entry, undefined))));
      } else {
        const patchList = ownValue(incoming, key);
        const original = live.get(key);
        if (original === undefined && patchList === undefined) continue;
        if (original !== undefined && !Array.isArray(original) || patchList !== undefined && !Array.isArray(patchList)) {
          throw new ApiError("BadRequest", "strategic list order requires a list field");
        }
        if ((!Array.isArray(original) || original.length === 0) && (!Array.isArray(patchList) || patchList.length === 0)) {
          throw new ApiError("BadRequest", "strategic list order requires a nonempty list");
        }
        if (Array.isArray(patchList) && patchList.length > 0 && value.length > 0) {
          let position = 0;
          for (const entry of patchList) {
            if (isRecord(entry) && entry.$patch !== undefined) continue;
            const identity = strategicListIdentity(entry, mergeKeyValue);
            while (position < value.length && strategicListIdentity(value[position], mergeKeyValue) !== identity) position++;
            if (identity === undefined || position === value.length) {
              throw new ApiError("BadRequest", "strategic patch list order does not match its order directive");
            }
            position++;
          }
        }
        const liveOrder = strategicLiveOrder(Array.isArray(original) ? original : [], Array.isArray(patchList) ? patchList : [], mergeKeyValue);
        setOwnValue(output, key, orderStrategicList(list, value, liveOrder, mergeKeyValue));
      }
    }
    return output;
  };
  const result = merge(structuredClone(target), patch, FieldSchema.of(resource));
  if (result === deletePatch) throw new ApiError("BadRequest", "the root object cannot be deleted by strategic merge patch");
  return result;
}

export function mergePatch(target: unknown, patch: unknown): unknown {
  if (!isRecord(patch)) return structuredClone(patch);
  const output: RecordValue = isRecord(target) ? structuredClone(target) : {};
  for (const [key, value] of Object.entries(patch)) {
    if (value === null) delete output[key];
    else setOwnValue(output, key, mergePatch(ownValue(output, key), value));
  }
  return output;
}

// Status preparation reads only metadata and status from a merge patch.
export function mergeStatusPatch(target: KubernetesObject, patch: unknown): unknown {
  if (!isRecord(patch)) return structuredClone(patch);
  const current: RecordValue = { metadata: target.metadata };
  const changes: RecordValue = {};
  if (Object.hasOwn(target, "status")) current.status = target.status;
  if (Object.hasOwn(patch, "metadata")) changes.metadata = patch.metadata;
  if (Object.hasOwn(patch, "status")) changes.status = patch.status;
  const output = copyPlainObject(current);
  for (const [key, value] of Object.entries(changes)) {
    if (value === null) delete output[key];
    else setOwnValue(output, key, mergePatch(ownValue(output, key), value));
  }
  return output;
}

function pointerParts(pointer: string): string[] {
  if (pointer === "") return [];
  if (!pointer.startsWith("/")) throw new ApiError("Invalid", "JSON Patch path must start with /");
  if (/~(?:[^01]|$)/.test(pointer)) throw new ApiError("Invalid", "JSON Patch path has an invalid escape");
  return pointer.slice(1).split("/").map((part) => part.replaceAll("~1", "/").replaceAll("~0", "~"));
}

function pointerArrayIndex(part: string): number {
  if (!/^(0|[1-9][0-9]*)$/.test(part)) throw new ApiError("Invalid", "JSON Patch array index is invalid");
  const index = Number(part);
  if (!Number.isSafeInteger(index)) throw new ApiError("Invalid", "JSON Patch array index is invalid");
  return index;
}

function readPointer(root: unknown, parts: string[]): unknown {
  let value = root;
  for (const part of parts) {
    if (Array.isArray(value)) {
      const index = pointerArrayIndex(part);
      if (index >= value.length) throw new ApiError("Invalid", "JSON Patch path does not exist");
      value = value[index];
    } else if (isRecord(value) && Object.hasOwn(value, part)) value = value[part];
    else throw new ApiError("Invalid", "JSON Patch path does not exist");
  }
  return value;
}

function writePointer(root: unknown, parts: string[], value: unknown, mode: "add" | "replace" | "remove"): unknown {
  if (parts.length === 0) {
    if (mode === "remove") throw new ApiError("Invalid", "the root object cannot be removed");
    return structuredClone(value);
  }
  const parent = readPointer(root, parts.slice(0, -1));
  const key = parts[parts.length - 1]!;
  if (Array.isArray(parent)) {
    const index = key === "-" && mode === "add" ? parent.length : pointerArrayIndex(key);
    if (!Number.isInteger(index) || index < 0 || index > parent.length) {
      throw new ApiError("Invalid", "JSON Patch array index is invalid");
    }
    if (mode === "add") parent.splice(index, 0, structuredClone(value));
    else if (mode === "remove") {
      if (index >= parent.length) throw new ApiError("Invalid", "JSON Patch array index is out of range");
      parent.splice(index, 1);
    } else {
      if (index >= parent.length) throw new ApiError("Invalid", "JSON Patch array index is out of range");
      parent[index] = structuredClone(value);
    }
  } else if (isRecord(parent)) {
    if (mode === "remove") {
      if (!Object.hasOwn(parent, key)) throw new ApiError("Invalid", "JSON Patch path does not exist");
      delete parent[key];
    } else {
      if (mode === "replace" && !Object.hasOwn(parent, key)) {
        throw new ApiError("Invalid", "JSON Patch path does not exist");
      }
      setOwnValue(parent, key, structuredClone(value));
    }
  } else {
    throw new ApiError("Invalid", "JSON Patch parent is not a container");
  }
  return root;
}

const maxJsonPatchOperations = 10_000;

// Like upstream, an undecodable patch is a bad request and a patch that cannot be applied is invalid.
export function applyJsonPatch(target: unknown, patch: unknown): unknown {
  if (!Array.isArray(patch) || !patch.every(isRecord)) {
    throw new ApiError("BadRequest", "JSON Patch body must be an array of operation objects");
  }
  if (patch.length > maxJsonPatchOperations) {
    throw new ApiError("RequestEntityTooLarge",
      `The allowed maximum operations in a JSON patch is ${maxJsonPatchOperations}, got ${patch.length}`);
  }
  let result = structuredClone(target);
  for (const rawOperation of patch) {
    if (typeof rawOperation.op !== "string" || typeof rawOperation.path !== "string") {
      throw new ApiError("Invalid", "JSON Patch operation requires op and path");
    }
    const path = pointerParts(rawOperation.path);
    switch (rawOperation.op) {
      case "add":
      case "replace":
        if (!("value" in rawOperation)) throw new ApiError("Invalid", "JSON Patch operation requires value");
        result = writePointer(result, path, rawOperation.value, rawOperation.op);
        break;
      case "remove":
        result = writePointer(result, path, undefined, "remove");
        break;
      case "test":
        if (!isDeepStrictEqual(readPointer(result, path), rawOperation.value)) {
          throw new ApiError("Invalid", "JSON Patch test operation failed");
        }
        break;
      case "copy":
      case "move": {
        if (typeof rawOperation.from !== "string") {
          throw new ApiError("Invalid", "JSON Patch operation requires from");
        }
        const from = pointerParts(rawOperation.from);
        const copied = structuredClone(readPointer(result, from));
        if (rawOperation.op === "move") result = writePointer(result, from, undefined, "remove");
        result = writePointer(result, path, copied, "add");
        break;
      }
      default:
        throw new ApiError("Invalid", "unsupported JSON Patch operation " + rawOperation.op);
    }
  }
  return result;
}
