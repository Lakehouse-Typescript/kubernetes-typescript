import { copyPlainObject } from "../util/clone.js";
import type { FieldSchema } from "./field-schema.js";
import { displayElement, fieldSet, wholeField, type FieldSet } from "./field-set.js";
import { isRecord } from "./types.js";

// These functions follow sigs.k8s.io/structured-merge-diff, which decides in Kubernetes who owns a field after a write and
// what an apply changes. An absent value is undefined, as opposed to null, which is a value of its own.

type RecordValue = Record<string, unknown>;

export function setOwnValue(object: RecordValue, key: string, value: unknown): void {
  if (key === "__proto__") Object.defineProperty(object, key, { value, enumerable: true, configurable: true, writable: true });
  else object[key] = value;
}

function ownValue(object: RecordValue | undefined, key: string): unknown {
  return object !== undefined && Object.hasOwn(object, key) ? object[key] : undefined;
}

function asRecord(value: unknown): RecordValue | undefined {
  return isRecord(value) ? value : undefined;
}

function asList(value: unknown): unknown[] | undefined {
  return Array.isArray(value) ? value : undefined;
}

function isEmptyMap(value: RecordValue | undefined): boolean {
  if (value !== undefined) for (const key of Object.keys(value)) if (value[key] !== undefined) return false;
  return true;
}

export function equalValues(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (typeof left !== "object" || typeof right !== "object" || left === null || right === null) return false;
  if (Array.isArray(left)) {
    if (!Array.isArray(right) || left.length !== right.length) return false;
    for (let index = 0; index < left.length; index++) if (!equalValues(left[index], right[index])) return false;
    return true;
  }
  if (Array.isArray(right)) return false;
  const leftMap = left as RecordValue, rightMap = right as RecordValue;
  let fields = 0;
  for (const key of Object.keys(leftMap)) {
    if (leftMap[key] === undefined) continue;
    fields++;
    const other = ownValue(rightMap, key);
    if (other === undefined || !equalValues(leftMap[key], other)) return false;
  }
  for (const key of Object.keys(rightMap)) if (rightMap[key] !== undefined) fields--;
  return fields === 0;
}

/** What happened to one field and to the fields below it. A list item can be added and removed at once, see compareLists. */
export interface Change {
  added: boolean;
  modified: boolean;
  removed: boolean;
  children?: Map<string, Change>;
}

export function compareValues(before: unknown, after: unknown, schema: FieldSchema): Change | undefined {
  if (before === after) return undefined;
  const change: Change = { added: false, modified: false, removed: false };
  const kind = schema.kindOf(after === undefined ? before : after);
  if (before !== undefined && after !== undefined && schema.kindOf(before) !== kind) {
    compareKind(change, before, after, schema, schema.kindOf(before));
  }
  if (!compareKind(change, before, after, schema, kind)) {
    if (before === undefined) change.added = true;
    else if (after === undefined) change.removed = true;
  }
  return change.added || change.modified || change.removed || change.children !== undefined ? change : undefined;
}

/** Compares two values as one kind. Returns true when they count as a whole, without fields or items of their own. */
function compareKind(change: Change, before: unknown, after: unknown, schema: FieldSchema, kind: "map" | "scalar" | "list"): boolean {
  if (kind === "map") {
    const left = asRecord(before), right = asRecord(after);
    // Two empty values count as a whole, which tells an empty map from an absent one.
    if (!schema.atomicMap && !(isEmptyMap(left) && isEmptyMap(right))) {
      for (const name of Object.keys(left ?? {})) {
        const value = left![name];
        if (value !== undefined) addChange(change, "f:", name, compareValues(value, ownValue(right, name), schema.field(name)));
      }
      for (const name of Object.keys(right ?? {})) {
        const value = right![name];
        if (value !== undefined && ownValue(left, name) === undefined) {
          addChange(change, "f:", name, compareValues(undefined, value, schema.field(name)));
        }
      }
      return false;
    }
  } else if (kind === "list") {
    const left = asList(before), right = asList(after);
    if (!schema.atomicList && ((left?.length ?? 0) > 0 || (right?.length ?? 0) > 0)) {
      if (left === undefined || right === undefined || !equalValues(left, right)) compareLists(change, left ?? [], right ?? [], schema);
      return false;
    }
  }
  if (before === undefined) change.added = true;
  else if (after === undefined) change.removed = true;
  else if (!equalValues(before, after)) change.modified = true;
  return true;
}

function addChange(change: Change, prefix: string, element: string, child: Change | undefined): void {
  if (child !== undefined) (change.children ??= new Map()).set(prefix + element, child);
}

/** Several items of one list with the same path element. */
class RepeatedItem {
  constructor(readonly items: unknown[]) {}
}

function itemsByElement(list: unknown[], schema: FieldSchema): Map<string, unknown> {
  const items = new Map<string, unknown>();
  for (const item of list) {
    const element = schema.itemElement(item);
    if (element === undefined) continue;
    const known = items.get(element);
    if (known === undefined) items.set(element, item);
    else if (known instanceof RepeatedItem) known.items.push(item);
    else items.set(element, new RepeatedItem([known, item]));
  }
  return items;
}

/** Items with the same path element count as one value without fields of its own. */
function compareLists(change: Change, before: unknown[], after: unknown[], schema: FieldSchema): void {
  const left = itemsByElement(before, schema), right = itemsByElement(after, schema);
  const compare = (element: string, old: unknown, value: unknown): void => {
    if (!(old instanceof RepeatedItem) && !(value instanceof RepeatedItem)) {
      addChange(change, "", element, compareValues(old, value, schema.item));
    } else if (old instanceof RepeatedItem && value instanceof RepeatedItem) {
      if (!equalValues(old.items, value.items)) addChange(change, "", element, { added: false, modified: true, removed: false });
    } else if (old instanceof RepeatedItem) {
      const added = value === undefined ? undefined : compareValues(undefined, value, schema.item);
      addChange(change, "", element, { added: false, modified: false, ...added, removed: true });
    } else {
      const removed = old === undefined ? undefined : compareValues(old, undefined, schema.item);
      addChange(change, "", element, { modified: false, removed: false, ...removed, added: true });
    }
  };
  for (const [element, item] of left) compare(element, item, right.get(element));
  for (const [element, item] of right) if (!left.has(element)) compare(element, undefined, item);
}

/** The fields that a comparison added or modified. */
export function writtenFields(change: Change | undefined): FieldSet | undefined {
  if (change === undefined) return undefined;
  const children = new Map<string, FieldSet>();
  for (const [element, child] of change.children ?? []) {
    const written = writtenFields(child);
    if (written !== undefined) children.set(element, written);
  }
  return fieldSet(change.added || change.modified, children);
}

/** The members of a set that a comparison left as they are. */
export function unchangedFields(set: FieldSet | undefined, change: Change | undefined): FieldSet | undefined {
  if (set === undefined || change === undefined) return set;
  const member = set.member && !change.added && !change.modified && !change.removed;
  if (set.children === undefined) return member ? set : undefined;
  if (change.children === undefined) return member === set.member ? set : { member, children: set.children };
  const children = new Map<string, FieldSet>();
  for (const [element, child] of set.children) {
    const kept = unchangedFields(child, change.children.get(element));
    if (kept !== undefined) children.set(element, kept);
  }
  return fieldSet(member, children);
}

/** The fields that a value consists of. The callback learns about lists that repeat an item or have one without any key. */
export function fieldsOf(value: unknown, schema: FieldSchema, invalidList?: () => never): FieldSet | undefined {
  const kind = schema.kindOf(value);
  if (kind === "scalar" || (kind === "map" ? schema.atomicMap : schema.atomicList)) return wholeField;
  const children = new Map<string, FieldSet>();
  if (kind === "map") {
    const map = asRecord(value);
    for (const name of Object.keys(map ?? {})) {
      const item = map![name];
      if (item === undefined) continue;
      const fields = fieldsOf(item, schema.field(name), invalidList);
      const member = item === null || isRecord(item) && isEmptyMap(item) || !schema.declares(name);
      if (member) children.set("f:" + name, fields?.children === undefined ? wholeField : { member, children: fields.children });
      else if (fields !== undefined) children.set("f:" + name, fields);
    }
    return fieldSet(false, children);
  }
  for (const item of asList(value) ?? []) {
    const element = schema.itemElement(item);
    if (element === undefined) {
      invalidList?.();
      continue;
    }
    if (children.has(element)) {
      invalidList?.();
      children.set(element, wholeField);
      continue;
    }
    const fields = fieldsOf(item, schema.item, invalidList)?.children;
    children.set(element, fields === undefined ? wholeField : { member: true, children: fields });
  }
  return fieldSet(false, children);
}

/** Describes the lists that cannot be applied, such as .spec.containers: duplicate entries for key [name="web"]. */
export function invalidLists(value: unknown, schema: FieldSchema, path = ""): string[] {
  const kind = schema.kindOf(value);
  if (kind === "map" && !schema.atomicMap) {
    return Object.entries(asRecord(value) ?? {}).flatMap(([name, item]) => invalidLists(item, schema.field(name), `${path}.${name}`));
  }
  if (kind !== "list" || schema.atomicList) return [];
  const known = new Set<string>();
  return (asList(value) ?? []).flatMap((item, index) => {
    const element = schema.itemElement(item);
    if (element === undefined) return [`${path}: element ${index}: ${schema.missingKeyProblem(item)}`];
    if (known.has(element)) return [`${path}: duplicate entries for key ${displayElement(element)}`];
    known.add(element);
    return invalidLists(item, schema.item, path + displayElement(element));
  });
}

/** Merges an applied value without invalid lists into the current one. The result shares nothing with either of them. */
export function mergeValues(current: unknown, applied: unknown, schema: FieldSchema): unknown {
  if (applied === undefined) return copyPlainObject(current);
  if (current === undefined) return copyPlainObject(applied);
  const kind = schema.kindOf(applied);
  if (kind === "map" && !schema.atomicMap) {
    const left = asRecord(current), right = asRecord(applied);
    if (isEmptyMap(left) && isEmptyMap(right)) return copyPlainObject(applied);
    const output: RecordValue = {};
    for (const name of Object.keys(left ?? {})) {
      const value = mergeValues(left![name], ownValue(right, name), schema.field(name));
      if (value !== undefined) setOwnValue(output, name, value);
    }
    for (const name of Object.keys(right ?? {})) {
      if (right![name] !== undefined && ownValue(left, name) === undefined) setOwnValue(output, name, copyPlainObject(right![name]));
    }
    return output;
  }
  if (kind === "list" && !schema.atomicList) {
    const left = asList(current) ?? [], right = asList(applied) ?? [];
    return left.length === 0 && right.length === 0 ? copyPlainObject(applied) : mergeLists(left, right, schema);
  }
  return copyPlainObject(applied);
}

/** Keeps the order of the applied items, and puts the other current items where they stood between them. */
function mergeLists(current: unknown[], applied: unknown[], schema: FieldSchema): unknown[] {
  const right = new Map<string, unknown>();
  for (const item of applied) {
    const element = schema.itemElement(item);
    if (element !== undefined) right.set(element, item);
  }
  const left = new Map<string, unknown>(), elements: Array<string | undefined> = [];
  for (const item of current) {
    const element = schema.itemElement(item);
    elements.push(element);
    // An applied item replaces all current items with its path element instead of merging with one of them.
    if (element !== undefined) left.set(element, left.has(element) ? null : item);
  }
  const names = [...right.keys()], shared = names.filter((name) => left.has(name));
  const output: unknown[] = [], merged = new Set<string>();
  let next = 0;
  const merge = (element: string): void => {
    merged.add(element);
    output.push(mergeValues(left.get(element), right.get(element), schema.item));
  };
  for (let index = 0, position = 0; index < elements.length || position < names.length;) {
    if (index < elements.length) {
      const element = elements[index];
      if (position < names.length && element !== undefined) {
        if (element === names[position]) {
          merge(element);
          index++;
          position++;
          next++;
          continue;
        }
        if (right.has(element) && next < shared.length && shared[next] !== element) {
          index++;
          continue;
        }
      }
      if (element === undefined || !right.has(element)) {
        output.push(copyPlainObject(current[index++]));
        continue;
      }
      if (merged.has(element)) index++;
    }
    if (position < names.length) {
      const element = names[position++]!;
      merge(element);
      if (shared[next] === element) next++;
    }
  }
  return output;
}

/**
 * Removes the members of a set from a value without changing the value itself. A map or list that loses everything it had
 * becomes the given empty value, where undefined leaves it out of the object or list that holds it.
 */
export function removeFields(value: unknown, removed: FieldSet, schema: FieldSchema, empty: null | undefined): unknown {
  const kind = schema.kindOf(value);
  if (kind === "scalar") return value;
  if (kind === "list") {
    if (!Array.isArray(value) || schema.atomicList) return empty;
    const items: unknown[] = [];
    let remaining = 0;
    for (const item of value) {
      const element = schema.itemElement(item), fields = element === undefined ? undefined : removed.children?.get(element);
      if (fields?.member === true) continue;
      remaining++;
      const kept = fields === undefined ? item as unknown : removeFields(item, fields, schema.item, empty);
      if (kept !== undefined) items.push(kept);
    }
    return remaining > 0 ? items : empty;
  }
  if (!isRecord(value) || schema.atomicMap) return empty;
  const output: RecordValue = {};
  let remaining = 0;
  for (const name of Object.keys(value)) {
    const fields = removed.children?.get("f:" + name);
    if (fields?.member === true || value[name] === undefined) continue;
    remaining++;
    const kept = fields === undefined ? value[name] : removeFields(value[name], fields, schema.field(name), empty);
    if (kept !== undefined) setOwnValue(output, name, kept);
  }
  return remaining > 0 ? output : empty;
}
