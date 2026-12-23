import { isListElement, type FieldSchema } from "./field-schema.js";
import { identityJson } from "./json.js";
import { isRecord } from "./types.js";

/**
 * A set of field paths shaped like FieldsV1. Children are keyed by path elements: f:<name>, k:<keys>, v:<value> or i:<index>.
 * Every node is a member or has a member below it, an empty set is undefined, and sets never change once they are built.
 */
export interface FieldSet {
  readonly member: boolean;
  readonly children?: ReadonlyMap<string, FieldSet>;
}

export const wholeField: FieldSet = { member: true };

export function fieldSet(member: boolean, children: ReadonlyMap<string, FieldSet>): FieldSet | undefined {
  if (children.size > 0) return { member, children };
  return member ? wholeField : undefined;
}

export function union(left: FieldSet | undefined, right: FieldSet | undefined): FieldSet | undefined {
  if (left === undefined || left === right) return right;
  if (right === undefined) return left;
  const member = left.member || right.member;
  if (left.children === undefined || right.children === undefined) {
    const children = left.children ?? right.children;
    return children === undefined ? wholeField : { member, children };
  }
  const children = new Map(left.children);
  for (const [element, child] of right.children) children.set(element, union(children.get(element), child)!);
  return { member, children };
}

/** The members of the first set that are not members of the second. Members below a removed member stay. */
export function difference(set: FieldSet | undefined, removed: FieldSet | undefined): FieldSet | undefined {
  if (set === undefined || removed === undefined) return set;
  const member = set.member && !removed.member;
  if (set.children === undefined) return member ? set : undefined;
  if (removed.children === undefined) return member === set.member ? set : { member, children: set.children };
  const children = new Map<string, FieldSet>();
  for (const [element, child] of set.children) {
    const kept = difference(child, removed.children.get(element));
    if (kept !== undefined) children.set(element, kept);
  }
  return fieldSet(member, children);
}

export function intersection(left: FieldSet | undefined, right: FieldSet | undefined): FieldSet | undefined {
  if (left === undefined || right === undefined) return undefined;
  const children = new Map<string, FieldSet>();
  for (const [element, child] of left.children ?? []) {
    const shared = intersection(child, right.children?.get(element));
    if (shared !== undefined) children.set(element, shared);
  }
  return fieldSet(left.member && right.member, children);
}

export function includes(set: FieldSet | undefined, part: FieldSet | undefined): boolean {
  if (part === undefined) return true;
  if (set === undefined || part.member && !set.member) return false;
  for (const [element, child] of part.children ?? []) if (!includes(set.children?.get(element), child)) return false;
  return true;
}

/** Adds the fields that the schema names and that have members below them. */
export function withNamedFields(set: FieldSet | undefined, schema: FieldSchema): FieldSet | undefined {
  if (set?.children === undefined) return set;
  const children = new Map<string, FieldSet>();
  for (const [element, child] of set.children) {
    const named = withNamedFields(child, schema.child(element))!;
    children.set(element, named.member || isListElement(element) || !schema.declares(element.slice(2)) ? named : { ...named, member: true });
  }
  return { member: set.member, children };
}

const plainElement = /^(?:f:|i:|[kv]:(?:\{"[^"\\]*":(?:"[^"\\]*"|\d{1,15}|true|false)\}|"[^"\\]*"|\d{1,15}|true|false)$)/;

/** Clients may send the keys of an item in any order and with any spacing. */
function canonicalElement(element: string): string {
  if (plainElement.test(element)) return element;
  try {
    return element.slice(0, 2) + identityJson(JSON.parse(element.slice(2)));
  } catch {
    return element;
  }
}

/** Reads FieldsV1. Fields that became atomic after they were recorded are owned as a whole now. */
export function parseFieldSet(value: unknown, schema: FieldSchema, root = true): FieldSet | undefined {
  if (!isRecord(value)) return undefined;
  const keys = Object.keys(value);
  if (keys.length === 0) return root ? undefined : wholeField;
  const children = new Map<string, FieldSet>();
  let member = false;
  for (const key of keys) {
    if (key === ".") { member = !root; continue; }
    if (!/^[fkvi]:/.test(key)) continue;
    const element = canonicalElement(key), child = parseFieldSet(value[key], schema.child(element), false);
    if (child !== undefined) children.set(element, union(children.get(element), child)!);
  }
  return children.size > 0 && !root && schema.ownedWhole ? wholeField : fieldSet(member, children);
}

export function formatFieldSet(set: FieldSet): Record<string, unknown> {
  const output: Record<string, unknown> = {};
  if (set.children === undefined) return output;
  if (set.member) output["."] = {};
  for (const [element, child] of set.children) output[element] = formatFieldSet(child);
  return output;
}

function elementOrder(left: string, right: string): number {
  const kinds = "fkvi", difference = kinds.indexOf(left[0]!) - kinds.indexOf(right[0]!);
  return difference !== 0 ? difference : left < right ? -1 : left > right ? 1 : 0;
}

/** Lists the members the way structured-merge-diff prints them, such as .spec.containers[name="web"].image. */
export function displayPaths(set: FieldSet | undefined, prefix = ""): string[] {
  const entries = [...set?.children ?? []].sort(([left], [right]) => elementOrder(left, right))
    .map(([element, child]) => ({ path: prefix + displayElement(element), child }));
  return [
    ...entries.filter(({ child }) => child.member).map(({ path }) => path),
    ...entries.flatMap(({ path, child }) => displayPaths(child, path)),
  ];
}

/** Prints one path element, such as .image or [name="web"]. */
export function displayElement(element: string): string {
  const payload = element.slice(2);
  if (element.startsWith("k:")) {
    const key: unknown = JSON.parse(payload);
    return "[" + Object.entries(isRecord(key) ? key : {}).map(([name, value]) => name + "=" + JSON.stringify(value)).join(",") + "]";
  }
  if (element.startsWith("v:")) return "[=" + payload + "]";
  return element.startsWith("i:") ? "[" + payload + "]" : "." + payload;
}
