import { isDeepStrictEqual } from "node:util";
import { ApiError } from "./errors.js";
import { openApiV3SchemaAtPath } from "./openapi-v3.js";
import { openApiSchemaAtPath, type ResourceDefinition } from "./resources.js";
import { isRecord, type KubernetesObject, type ManagedFieldsEntry } from "./types.js";
import { canDecodeManagedFields, isManagedFieldsReset } from "./metadata-validation.js";
import { filterStatusApplyMetadata, isResetField } from "./status-strategy.js";
import { clonePlainObject } from "../util/clone.js";

type RecordValue = Record<string, unknown>;

function ownValue(object: RecordValue, key: string): unknown {
  return Object.hasOwn(object, key) ? object[key] : undefined;
}

function setOwnValue(object: RecordValue, key: string, value: unknown): void {
  Object.defineProperty(object, key, { value, enumerable: true, configurable: true, writable: true });
}

function fieldSegment(name: string): string {
  return name.startsWith("f:") || isListPathElement(name) ? "f:" + name : name;
}

function fieldName(segment: string): string {
  return segment.startsWith("f:") ? segment.slice(2) : segment;
}

function schemaPath(path: string[]): string[] {
  return path.map(fieldName);
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return "[" + value.map(canonicalJson).join(",") + "]";
  if (isRecord(value)) {
    return "{" + Object.keys(value).sort().map((key) => JSON.stringify(key) + ":" + canonicalJson(value[key])).join(",") + "}";
  }
  return JSON.stringify(value);
}

function patchStrategy(resource: ResourceDefinition, path: string[]): string[] {
  const strategy = openApiSchemaAtPath(resource, schemaPath(path))?.["x-kubernetes-patch-strategy"];
  return typeof strategy === "string" ? strategy.split(",").map((entry) => entry.trim()) : [];
}

function mergeKey(resource: ResourceDefinition, path: string[]): string | undefined {
  const key = openApiSchemaAtPath(resource, schemaPath(path))?.["x-kubernetes-patch-merge-key"];
  return typeof key === "string" ? key : undefined;
}

const deletePatch = Symbol("delete strategic patch value");

function strategicListIdentity(value: unknown, key: string | undefined): string | undefined {
  if (key === undefined) return isRecord(value) || Array.isArray(value) ? undefined : canonicalJson(value);
  return isRecord(value) && Object.hasOwn(value, key) ? canonicalJson(value[key]) : undefined;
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
  const identity = (entry: unknown): string => strategicListIdentity(entry, key) ?? "";
  const patchItems = list.filter((entry) => patchPositions.has(identity(entry)))
    .sort((left, right) => patchPositions.get(identity(left))! - patchPositions.get(identity(right))!);
  const serverItems = list.filter((entry) => !patchPositions.has(identity(entry)));
  // Upstream places entries absent from the live order before entries with a known position.
  for (let index = 1; index < serverItems.length; index++) {
    for (let position = index; position > 0; position--) {
      const left = originalPositions.get(identity(serverItems[position]));
      const right = originalPositions.get(identity(serverItems[position - 1]));
      if (left !== undefined && right !== undefined && left >= right) break;
      [serverItems[position - 1], serverItems[position]] = [serverItems[position], serverItems[position - 1]];
    }
  }
  const result: unknown[] = [];
  let serverIndex = 0, patchIndex = 0;
  while (serverIndex < serverItems.length && patchIndex < patchItems.length) {
    const server = serverItems[serverIndex], patch = patchItems[patchIndex];
    const serverPosition = originalPositions.get(identity(server)), patchPosition = originalPositions.get(identity(patch));
    if (serverPosition !== undefined && patchPosition !== undefined && serverPosition < patchPosition) {
      result.push(server);
      serverIndex++;
    } else {
      result.push(patch);
      patchIndex++;
    }
  }
  return [...result, ...serverItems.slice(serverIndex), ...patchItems.slice(patchIndex)];
}

function strategicLiveOrder(original: unknown[], patch: unknown[], key: string | undefined): unknown[] {
  if (key === undefined) return original;
  const backing = [...original];
  let length = original.length;
  const identity = (entry: unknown): string | undefined => strategicListIdentity(entry, key);
  const find = (entry: unknown): number => backing.slice(0, length).findIndex((item) => identity(item) === identity(entry));
  for (const entry of patch) {
    if (!isRecord(entry) || entry.$patch !== "delete") continue;
    let index = find(entry);
    while (index >= 0) {
      for (let position = index; position < length - 1; position++) backing[position] = backing[position + 1];
      length--;
      index = find(entry);
    }
  }
  if (patch.some((entry) => isRecord(entry) && entry.$patch === "replace")) return backing.slice(0, original.length);
  for (const entry of patch) {
    if ((isRecord(entry) && entry.$patch !== undefined) || find(entry) >= 0) continue;
    backing[length++] = entry;
  }
  return backing.slice(0, original.length);
}

export function applyStrategicMergePatch(target: unknown, patch: unknown, resource: ResourceDefinition): unknown {
  const merge = (current: unknown, incoming: unknown, path: string[]): unknown | typeof deletePatch => {
    if (!isRecord(incoming)) return structuredClone(incoming);
    const directive = incoming.$patch;
    if (directive === "delete") return deletePatch;
    const output: RecordValue = directive === "replace" || !isRecord(current) ? {} : structuredClone(current);
    const retainKeys = incoming.$retainKeys;
    if (Array.isArray(retainKeys) && patchStrategy(resource, path).includes("retainKeys")) {
      const retained = new Set(retainKeys.filter((key): key is string => typeof key === "string"));
      for (const key of Object.keys(output)) if (!retained.has(key) && key !== "$patch" && key !== "$retainKeys") delete output[key];
    }
    for (const [key, value] of Object.entries(incoming)) {
      if (key === "$patch" || key === "$retainKeys" || key.startsWith("$deleteFromPrimitiveList/") || key.startsWith("$setElementOrder/")) continue;
      if (value === null) {
        delete output[key];
      } else if (Array.isArray(value)) {
        const listPath = [...path, fieldSegment(key)];
        const listMergeKey = mergeKey(resource, listPath);
        if (!patchStrategy(resource, listPath).includes("merge")) {
          setOwnValue(output, key, structuredClone(value));
          continue;
        }
        if (listMergeKey === undefined) {
          const currentList = ownValue(output, key);
          const original = Array.isArray(currentList) ? currentList : [];
          const merged = structuredClone(original);
          for (const entry of value) {
            const identity = strategicListIdentity(entry, undefined);
            if (identity === undefined) throw new ApiError("BadRequest", "strategic primitive lists require scalar entries");
            if (!merged.some((item) => strategicListIdentity(item, undefined) === identity)) merged.push(structuredClone(entry));
          }
          setOwnValue(output, key, orderStrategicList(merged, value, original, undefined));
          continue;
        }
        const replaceList = value.some((entry) => isRecord(entry) && entry.$patch === "replace");
        const additions = value.filter((entry) => !isRecord(entry) || entry.$patch !== "replace");
        const currentList = ownValue(output, key);
        const merged = replaceList || !Array.isArray(currentList) ? [] : structuredClone(currentList);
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
          const index = merged.findIndex((entry) => isRecord(entry) && isDeepEqual(entry[listMergeKey], entryKey));
          if (rawEntry.$patch === "delete") {
            if (!replaceList && index >= 0) merged.splice(index, 1);
          } else if (index >= 0) {
            merged[index] = merge(merged[index], rawEntry, [...listPath, "@item"]);
          } else {
            const added = merge({}, rawEntry, [...listPath, "@item"]);
            if (added !== deletePatch) merged.push(added);
          }
        }
        setOwnValue(output, key, replaceList ? merged : orderStrategicList(
          merged, additions, Array.isArray(currentList) ? currentList : [], listMergeKey,
        ));
      } else {
        const updated = merge(ownValue(output, key), value, [...path, fieldSegment(key)]);
        if (updated === deletePatch) delete output[key];
        else setOwnValue(output, key, updated);
      }
    }
    for (const [directiveKey, value] of Object.entries(incoming)) {
      const prefix = directiveKey.startsWith("$deleteFromPrimitiveList/") ? "$deleteFromPrimitiveList/"
        : directiveKey.startsWith("$setElementOrder/") ? "$setElementOrder/" : undefined;
      if (prefix === undefined) continue;
      const key = directiveKey.slice(prefix.length);
      const listPath = [...path, fieldSegment(key)];
      const mergeKeyValue = mergeKey(resource, listPath);
      if (key === "" || !Array.isArray(value) || !patchStrategy(resource, listPath).includes("merge") ||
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
        const original = isRecord(current) ? ownValue(current, key) : undefined;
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
  const result = merge(target, patch, []);
  if (result === deletePatch) throw new ApiError("BadRequest", "the root object cannot be deleted by strategic merge patch");
  return result;
}

function isDeepEqual(left: unknown, right: unknown): boolean {
  return canonicalJson(left) === canonicalJson(right);
}

function listType(resource: ResourceDefinition, path: string[]): { type: string; keys: string[] } {
  const schema = openApiSchemaAtPath(resource, schemaPath(path));
  const keys = Array.isArray(schema?.["x-kubernetes-list-map-keys"])
    ? (schema["x-kubernetes-list-map-keys"] as unknown[]).filter((value): value is string => typeof value === "string")
    : [];
  const type = typeof schema?.["x-kubernetes-list-type"] === "string"
    ? schema["x-kubernetes-list-type"] as string
    : keys.length > 0 || patchStrategy(resource, path).includes("merge")
      ? "map"
      : "atomic";
  return { type, keys: keys.length > 0 ? keys : [mergeKey(resource, path) ?? "name"] };
}

function listKey(entry: unknown, keys: string[], resource: ResourceDefinition, path: string[]): string | undefined {
  if (!isRecord(entry)) return undefined;
  const values: RecordValue = {};
  for (const key of keys) {
    const value = Object.hasOwn(entry, key) ? entry[key] : openApiV3SchemaAtPath(resource, schemaPath([...path, "@item", fieldSegment(key)]))?.default;
    if (value === undefined) return undefined;
    setOwnValue(values, key, value);
  }
  return canonicalJson(values);
}

export function mergeAppliedValue(current: unknown, incoming: unknown, resource: ResourceDefinition, path: string[] = []): unknown {
  if (isRecord(incoming)) {
    if (path.length > 0 && openApiSchemaAtPath(resource, schemaPath(path))?.["x-kubernetes-map-type"] === "atomic") {
      return structuredClone(incoming);
    }
    const output = isRecord(current) ? structuredClone(current) : {};
    for (const [key, value] of Object.entries(incoming)) {
      if (key === "managedFields") continue;
      setOwnValue(output, key, mergeAppliedValue(ownValue(output, key), value, resource, [...path, fieldSegment(key)]));
    }
    return output;
  }
  if (Array.isArray(incoming)) {
    const shape = listType(resource, path);
    if (shape.type === "map") {
      const output = Array.isArray(current) ? structuredClone(current) : [];
      const seen = new Set<string>();
      for (const item of incoming) {
        const key = listKey(item, shape.keys, resource, path);
        if (key === undefined) throw new ApiError("BadRequest", "apply list item is missing its schema merge key");
        if (seen.has(key)) throw new ApiError("BadRequest", "apply list contains duplicate schema merge keys");
        seen.add(key);
        const index = output.findIndex((entry) => listKey(entry, shape.keys, resource, path) === key);
        if (index === -1) output.push(mergeAppliedValue({}, item, resource, [...path, "@item"]));
        else output[index] = mergeAppliedValue(output[index], item, resource, [...path, "@item"]);
      }
      return output;
    }
    if (shape.type === "set") {
      const output = Array.isArray(current) ? structuredClone(current) : [];
      for (const item of incoming) if (!output.some((entry) => isDeepEqual(entry, item))) output.push(structuredClone(item));
      return output;
    }
    return structuredClone(incoming);
  }
  return structuredClone(incoming);
}

function collectOwnedFields(
  value: unknown, resource: ResourceDefinition, path: string[] = [], allowIncompleteKeys = false,
  resetScope?: { subresource?: string },
): string[][] {
  // Reset fields are rooted at the resource or one level below it.
  if (resetScope !== undefined && path.length > 0 && path.length <= 2 &&
    isResetField(resource, resetScope.subresource, path)) return [];
  if (isRecord(value)) {
    const schema = openApiSchemaAtPath(resource, schemaPath(path));
    if (path.length > 0 && schema?.["x-kubernetes-map-type"] === "atomic") return [path];
    const entries = Object.entries(value).filter(([key]) => {
      if (path.length === 0) return key !== "apiVersion" && key !== "kind";
      if (path.length === 1 && path[0] === "metadata") {
        return ![
          "name", "namespace", "uid", "resourceVersion", "generation", "creationTimestamp", "deletionTimestamp",
          "deletionGracePeriodSeconds", "managedFields",
        ].includes(key);
      }
      return true;
    });
    if (entries.length === 0 && path.length > 0 && !(path.length === 1 && path[0] === "metadata")) return [path];
    return entries.flatMap(([key, child]) =>
      collectOwnedFields(child, resource, [...path, fieldSegment(key)], allowIncompleteKeys, resetScope));
  }
  if (Array.isArray(value)) {
    const shape = listType(resource, path);
    if (shape.type === "map") {
      if (allowIncompleteKeys && value.some((entry) => listKey(entry, shape.keys, resource, path) === undefined)) return [path];
      return value.flatMap((entry) => {
        const key = listKey(entry, shape.keys, resource, path);
        if (key === undefined) throw new ApiError("BadRequest", "apply list item is missing its schema merge key");
        const itemPath = [...path, "k:" + key];
        const fields = collectOwnedFields(entry, resource, itemPath, allowIncompleteKeys, resetScope);
        return fields.some((field) => field.length === itemPath.length) ? fields : [itemPath, ...fields];
      });
    }
    if (shape.type === "set") return value.map((entry) => [...path, "v:" + canonicalJson(entry)]);
    return [path];
  }
  return [path];
}

function fieldKey(path: string[]): string {
  return JSON.stringify(path);
}

function pathKeys(fields: string[][]): Set<string> {
  return new Set(fields.map(fieldKey));
}

function pathPrefixKeys(fields: string[][]): Set<string> {
  const keys = new Set<string>();
  for (const field of fields) {
    for (let length = 1; length <= field.length; length += 1) keys.add(fieldKey(field.slice(0, length)));
  }
  return keys;
}

function hasPathPrefix(keys: Set<string>, path: string[]): boolean {
  for (let length = 1; length <= path.length; length += 1) {
    if (keys.has(fieldKey(path.slice(0, length)))) return true;
  }
  return false;
}

function isListPathElement(value: string): boolean {
  return value.startsWith("k:") || value.startsWith("v:") || value.startsWith("i:");
}

function fieldsFromManagedFields(value: unknown, omitSpec = false): string[][] {
  if (!isRecord(value)) return [];
  const output: string[][] = [];
  const visit = (node: unknown, path: string[]): void => {
    if (!isRecord(node)) return;
    if (Object.keys(node).length === 0) {
      if (path.length > 0) output.push(path);
      return;
    }
    for (const [key, child] of Object.entries(node)) {
      if (omitSpec && path.length === 0 && key === "f:spec") continue;
      if (key === "." && path.length > 0) output.push(path);
      else if (key.startsWith("f:") || isListPathElement(key)) {
        visit(child, [...path, key.startsWith("f:") ? fieldSegment(key.slice(2)) : key]);
      }
    }
  };
  visit(value, []);
  return output;
}

function canonicalManagedSubtree(value: unknown): RecordValue | undefined {
  if (!isRecord(value)) return undefined;
  const keys = Object.keys(value);
  if (keys.length === 0) return {};
  const output: RecordValue = {};
  let children = 0;
  for (const key of keys) {
    if (!key.startsWith("f:") && !isListPathElement(key)) continue;
    const child = canonicalManagedSubtree(value[key]);
    if (child !== undefined) {
      output[key] = child;
      children++;
    }
  }
  const owns = keys.includes(".");
  if (children === 0) return owns ? {} : undefined;
  if (owns) output["."] = {};
  return output;
}

function fieldsToManagedFields(fields: string[][]): RecordValue {
  const root: RecordValue = {};
  for (const path of fields) {
    let current = root;
    for (const segment of path) {
      const key = isListPathElement(segment) ? segment : "f:" + fieldName(segment);
      const next = current[key];
      if (!isRecord(next)) current[key] = {};
      current = current[key] as RecordValue;
    }
  }
  for (const path of fields) {
    let current = root;
    for (const segment of path) {
      const key = isListPathElement(segment) ? segment : "f:" + fieldName(segment);
      current = current[key] as RecordValue;
    }
    if (Object.keys(current).length > 0) current["."] = {};
  }
  return root;
}

function findListItem(list: unknown[], marker: string, resource: ResourceDefinition, path: string[]): number {
  if (marker.startsWith("i:")) {
    const index = Number(marker.slice(2));
    return Number.isSafeInteger(index) && index >= 0 && index < list.length ? index : -1;
  }
  if (marker.startsWith("k:")) {
    let keyObject: unknown;
    try {
      keyObject = JSON.parse(marker.slice(2)) as unknown;
    } catch {
      return -1;
    }
    if (!isRecord(keyObject)) return -1;
    const key = canonicalJson(keyObject);
    return list.findIndex((item) => listKey(item, Object.keys(keyObject), resource, path) === key);
  }
  if (marker.startsWith("v:")) {
    let value: unknown;
    try {
      value = JSON.parse(marker.slice(2)) as unknown;
    } catch {
      return -1;
    }
    return list.findIndex((item) => isDeepEqual(item, value));
  }
  throw new Error("unknown managed fields list item marker");
}

function getOwnedValue(root: unknown, path: string[], resource: ResourceDefinition): unknown {
  let current = root;
  for (const [position, segment] of path.entries()) {
    if (isListPathElement(segment)) {
      if (!Array.isArray(current)) return undefined;
      const index = findListItem(current, segment, resource, path.slice(0, position));
      if (index < 0) return undefined;
      current = current[index];
    } else if (isRecord(current)) current = ownValue(current, fieldName(segment));
    else return undefined;
  }
  return current;
}

function fieldChanged(path: string[], before: unknown, after: unknown, resource: ResourceDefinition): boolean {
  if (isRecord(before) && isRecord(after) && openApiSchemaAtPath(resource, schemaPath(path))?.["x-kubernetes-map-type"] !== "atomic") return false;
  if (Array.isArray(before) && Array.isArray(after) && listType(resource, path).type !== "atomic") return false;
  return !isDeepEqual(before, after);
}

function removeOwnedValue(root: unknown, path: string[], manifest: unknown, resource: ResourceDefinition, preserved: Set<string>): void {
  const visit = (current: unknown, index: number): void => {
    const segment = path[index]!;
    if (isListPathElement(segment)) {
      if (!Array.isArray(current)) return;
      const itemIndex = findListItem(current, segment, resource, path.slice(0, index));
      if (itemIndex < 0) return;
      if (index === path.length - 1) current.splice(itemIndex, 1);
      else visit(current[itemIndex], index + 1);
      return;
    }
    const name = fieldName(segment);
    if (!isRecord(current) || !Object.hasOwn(current, name)) return;
    if (index === path.length - 1) delete current[name];
    else {
      const child = current[name];
      visit(child, index + 1);
      const parentPath = path.slice(0, index + 1);
      if (isRecord(child) && Object.keys(child).length === 0 && !preserved.has(fieldKey(parentPath)) &&
          getOwnedValue(manifest, path.slice(0, index + 1), resource) === undefined) delete current[name];
    }
  };
  visit(root, 0);
}

function cleanApplyManifest(value: KubernetesObject, resource: ResourceDefinition, subresource?: string): RecordValue {
  const manifest = structuredClone(value) as unknown as RecordValue;
  const metadata = isRecord(manifest.metadata) ? manifest.metadata : {};
  for (const field of ["uid", "resourceVersion", "generation", "creationTimestamp", "deletionTimestamp", "deletionGracePeriodSeconds", "managedFields"]) {
    delete metadata[field];
  }
  manifest.metadata = metadata;
  if (subresource === undefined && resource.subresources?.includes("status")) delete manifest.status;
  if (subresource === "status") {
    filterStatusApplyMetadata(resource, metadata);
    for (const field of Object.keys(manifest)) if (field !== "apiVersion" && field !== "kind" && field !== "metadata" && field !== "status") delete manifest[field];
  }
  if (subresource === "approval" && resource.group === "certificates.k8s.io" && resource.kind === "CertificateSigningRequest") {
    for (const field of Object.keys(manifest)) if (!["apiVersion", "kind", "metadata", "status"].includes(field)) delete manifest[field];
    if (isRecord(manifest.status)) {
      for (const field of Object.keys(manifest.status)) if (field !== "conditions") delete manifest.status[field];
    }
  }
  return manifest;
}

export function trackUpdateManagedFields(
  current: KubernetesObject | undefined,
  updated: KubernetesObject,
  resource: ResourceDefinition,
  manager: string,
  subresource?: string,
): void {
  const requested = updated.metadata.managedFields;
  const entries = subresource !== undefined ? current?.metadata.managedFields ?? []
    : isManagedFieldsReset(requested) ? []
    : canDecodeManagedFields(requested) ? requested : current?.metadata.managedFields ?? [];
  const resetScope = { subresource };
  const before = current === undefined ? [] : collectOwnedFields(current, resource, [], true, resetScope);
  const after = collectOwnedFields(updated, resource, [], true, resetScope);
  const afterKeys = pathKeys(after);
  // Reset specs cannot change ownership in this request. Preserve their ownership as a tree.
  const omitSpec = isResetField(resource, subresource, ["spec"]);
  const existingFields = entries.flatMap((entry) => fieldsFromManagedFields(entry.fieldsV1, omitSpec));
  const candidates = new Map([...before, ...after, ...existingFields].map((path) => [fieldKey(path), path]));
  const changed = [...candidates.values()].filter((path) =>
    !isResetField(resource, subresource, path) &&
    fieldChanged(path, getOwnedValue(current, path, resource), getOwnedValue(updated, path, resource), resource),
  );
  if (changed.length === 0) {
    if (entries.length > 0) updated.metadata.managedFields = structuredClone(entries);
    else delete updated.metadata.managedFields;
    return;
  }
  const changedKeys = pathKeys(changed);
  const owned: string[][] = [];
  const retained: ManagedFieldsEntry[] = [];
  for (const entry of entries) {
    const fields = fieldsFromManagedFields(entry.fieldsV1, omitSpec).filter((field) =>
      !hasPathPrefix(changedKeys, field),
    );
    if (entry.manager === manager && entry.operation === "Update" && entry.apiVersion === resource.apiVersion && entry.subresource === subresource) {
      owned.push(...fields.filter((field) => !isResetField(resource, subresource, field)));
    } else {
      const original = entry.fieldsV1;
      const spec = omitSpec && isRecord(original) && Object.prototype.propertyIsEnumerable.call(original, "f:spec")
        ? canonicalManagedSubtree(original["f:spec"]) : undefined;
      if (fields.length > 0 || spec !== undefined) {
        const rebuilt = fieldsToManagedFields(fields);
        let fieldsV1 = rebuilt;
        if (spec !== undefined && isRecord(original)) {
          fieldsV1 = {};
          for (const key of Object.keys(original)) {
            if (key === "f:spec") fieldsV1[key] = spec;
            else if (Object.hasOwn(rebuilt, key)) fieldsV1[key] = rebuilt[key];
          }
        }
        retained.push({ ...entry, fieldsV1 });
      }
    }
  }
  owned.push(...changed.filter((path) => afterKeys.has(fieldKey(path)) && getOwnedValue(updated, path, resource) !== undefined));
  if (owned.length > 0) {
    retained.push({
      manager, operation: "Update", apiVersion: resource.apiVersion,
      time: new Date().toISOString(), fieldsType: "FieldsV1", fieldsV1: fieldsToManagedFields(owned),
      ...(subresource === undefined ? {} : { subresource }),
    });
  }
  if (retained.length > 0) updated.metadata.managedFields = retained;
  else delete updated.metadata.managedFields;
}

export function applyServerSideApply(
  current: KubernetesObject | undefined,
  manifestValue: unknown,
  resource: ResourceDefinition,
  fieldManager: string,
  force: boolean,
  subresource?: string,
): KubernetesObject {
  if (!isRecord(manifestValue)) throw new ApiError("BadRequest", "server-side apply body must be an object");
  if (isRecord(manifestValue.metadata) && Object.hasOwn(manifestValue.metadata, "managedFields")) {
    throw new ApiError("BadRequest", "metadata.managedFields cannot be set in a server-side apply request");
  }
  if (manifestValue.apiVersion !== resource.apiVersion || manifestValue.kind !== resource.kind) {
    throw new ApiError("BadRequest", "server-side apply apiVersion and kind must match the request resource");
  }
  const manifest = cleanApplyManifest(manifestValue as unknown as KubernetesObject, resource, subresource);
  const appliedFields = collectOwnedFields(manifest, resource).filter((path) => path.length > 0 && !isResetField(resource, subresource, path));
  const ownedEntries = (current?.metadata.managedFields ?? []).filter((entry) =>
    entry.manager === fieldManager && entry.operation === "Apply" && entry.subresource === subresource,
  );
  const priorManagerFields = ownedEntries.flatMap((entry) => fieldsFromManagedFields(entry.fieldsV1))
    .filter((path) => !isResetField(resource, subresource, path));
  const otherEntries = (current?.metadata.managedFields ?? []).filter((entry) => !ownedEntries.includes(entry));
  const otherFields = otherEntries.flatMap((entry) => fieldsFromManagedFields(entry.fieldsV1));
  const otherKeys = pathKeys(otherFields);
  const original = current === undefined ? {} : structuredClone(current) as unknown as RecordValue;
  const merged = mergeAppliedValue(original, manifest, resource, []) as RecordValue;
  const conflicts = appliedFields.filter((field) =>
    otherKeys.has(fieldKey(field)) &&
    fieldChanged(field, getOwnedValue(original, field, resource), getOwnedValue(merged, field, resource), resource),
  );
  if (conflicts.length > 0 && !force) {
    const metadata = manifest.metadata as RecordValue;
    throw new ApiError("Conflict", "server-side apply conflicts with fields owned by another manager: " + conflicts.map((path) => path.map(fieldName).join(".")).join(", "), {
      name: typeof metadata.name === "string" ? metadata.name : undefined,
      kind: resource.kind,
      causes: conflicts.map((path) => ({ reason: "FieldManagerConflict", message: "field is managed by another field manager", field: path.map(fieldName).join(".") })),
    });
  }

  const conflictKeys = pathKeys(conflicts);
  const survivingOtherEntries = conflicts.length === 0
    ? otherEntries
    : otherEntries.flatMap((entry) => {
      const kept = fieldsFromManagedFields(entry.fieldsV1).filter((owner) => !conflictKeys.has(fieldKey(owner)));
      return kept.length === 0 ? [] : [{ ...entry, fieldsV1: fieldsToManagedFields(kept) }];
    });

  const retainedPrefixes = pathPrefixKeys([...appliedFields, ...otherFields]);
  for (const field of priorManagerFields) {
    if (retainedPrefixes.has(fieldKey(field))) continue;
    const itemIndex = field.findLastIndex(isListPathElement);
    if (itemIndex >= 0) {
      const itemPath = field.slice(0, itemIndex + 1);
      const itemIsRetained = retainedPrefixes.has(fieldKey(itemPath));
      if (!itemIsRetained) {
        removeOwnedValue(merged, itemPath, manifest, resource, otherKeys);
        continue;
      }
      if (field.length === itemIndex + 2) {
        try {
          const key = JSON.parse(field[itemIndex]!.slice(2)) as unknown;
          if (isRecord(key) && Object.hasOwn(key, field[itemIndex + 1]!)) continue;
        } catch { continue; }
      }
    }
    removeOwnedValue(merged, field, manifest, resource, otherKeys);
  }

  const retainedEntries: ManagedFieldsEntry[] = [...survivingOtherEntries];
  retainedEntries.push({
    manager: fieldManager,
    operation: "Apply",
    apiVersion: resource.apiVersion,
    time: new Date().toISOString(),
    fieldsType: "FieldsV1",
    fieldsV1: fieldsToManagedFields(appliedFields),
    ...(subresource === undefined ? {} : { subresource }),
  });
  const mergedMetadata = merged.metadata as RecordValue;
  merged.metadata = { ...mergedMetadata, managedFields: retainedEntries };
  return merged as unknown as KubernetesObject;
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
  const output = clonePlainObject(current);
  for (const [key, value] of Object.entries(changes)) {
    if (value === null) delete output[key];
    else setOwnValue(output, key, mergePatch(ownValue(output, key), value));
  }
  return output;
}

function pointerParts(pointer: string): string[] {
  if (pointer === "") return [];
  if (!pointer.startsWith("/")) throw new ApiError("BadRequest", "JSON Patch path must start with /");
  if (/~(?:[^01]|$)/.test(pointer)) throw new ApiError("BadRequest", "JSON Patch path has an invalid escape");
  return pointer.slice(1).split("/").map((part) => part.replaceAll("~1", "/").replaceAll("~0", "~"));
}

function pointerArrayIndex(part: string): number {
  if (!/^(0|[1-9][0-9]*)$/.test(part)) throw new ApiError("BadRequest", "JSON Patch array index is invalid");
  const index = Number(part);
  if (!Number.isSafeInteger(index)) throw new ApiError("BadRequest", "JSON Patch array index is invalid");
  return index;
}

function readPointer(root: unknown, parts: string[]): unknown {
  let value = root;
  for (const part of parts) {
    if (Array.isArray(value)) {
      const index = pointerArrayIndex(part);
      if (index >= value.length) throw new ApiError("BadRequest", "JSON Patch path does not exist");
      value = value[index];
    } else if (isRecord(value) && Object.hasOwn(value, part)) value = value[part];
    else throw new ApiError("BadRequest", "JSON Patch path does not exist");
  }
  return value;
}

function writePointer(root: unknown, parts: string[], value: unknown, mode: "add" | "replace" | "remove"): unknown {
  if (parts.length === 0) {
    if (mode === "remove") throw new ApiError("BadRequest", "the root object cannot be removed");
    return structuredClone(value);
  }
  const parent = readPointer(root, parts.slice(0, -1));
  const key = parts[parts.length - 1]!;
  if (Array.isArray(parent)) {
    const index = key === "-" && mode === "add" ? parent.length : pointerArrayIndex(key);
    if (!Number.isInteger(index) || index < 0 || index > parent.length) {
      throw new ApiError("BadRequest", "JSON Patch array index is invalid");
    }
    if (mode === "add") parent.splice(index, 0, structuredClone(value));
    else if (mode === "remove") {
      if (index >= parent.length) throw new ApiError("BadRequest", "JSON Patch array index is out of range");
      parent.splice(index, 1);
    } else {
      if (index >= parent.length) throw new ApiError("BadRequest", "JSON Patch array index is out of range");
      parent[index] = structuredClone(value);
    }
  } else if (isRecord(parent)) {
    if (mode === "remove") {
      if (!Object.hasOwn(parent, key)) throw new ApiError("BadRequest", "JSON Patch path does not exist");
      delete parent[key];
    } else {
      if (mode === "replace" && !Object.hasOwn(parent, key)) {
        throw new ApiError("BadRequest", "JSON Patch path does not exist");
      }
      setOwnValue(parent, key, structuredClone(value));
    }
  } else {
    throw new ApiError("BadRequest", "JSON Patch parent is not a container");
  }
  return root;
}

export function applyJsonPatch(target: unknown, patch: unknown): unknown {
  if (!Array.isArray(patch)) throw new ApiError("BadRequest", "JSON Patch body must be an array");
  let result = structuredClone(target);
  for (const rawOperation of patch) {
    if (!isRecord(rawOperation) || typeof rawOperation.op !== "string" || typeof rawOperation.path !== "string") {
      throw new ApiError("BadRequest", "JSON Patch operation requires op and path");
    }
    const path = pointerParts(rawOperation.path);
    switch (rawOperation.op) {
      case "add":
      case "replace":
        if (!("value" in rawOperation)) throw new ApiError("BadRequest", "JSON Patch operation requires value");
        result = writePointer(result, path, rawOperation.value, rawOperation.op);
        break;
      case "remove":
        result = writePointer(result, path, undefined, "remove");
        break;
      case "test":
        if (!isDeepStrictEqual(readPointer(result, path), rawOperation.value)) {
          throw new ApiError("Conflict", "JSON Patch test operation failed");
        }
        break;
      case "copy":
      case "move": {
        if (typeof rawOperation.from !== "string") {
          throw new ApiError("BadRequest", "JSON Patch operation requires from");
        }
        const from = pointerParts(rawOperation.from);
        const copied = structuredClone(readPointer(result, from));
        if (rawOperation.op === "move") result = writePointer(result, from, undefined, "remove");
        result = writePointer(result, path, copied, "add");
        break;
      }
      default:
        throw new ApiError("BadRequest", "unsupported JSON Patch operation " + rawOperation.op);
    }
  }
  return result;
}
