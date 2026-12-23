import { isDeepStrictEqual } from "node:util";
import { Optional, type ASTNode, type Environment } from "@marcbachmann/cel-js";
import { Duration, UnsignedInt } from "@marcbachmann/cel-js/evaluator";
import { countCelVisits } from "./kubernetes-cel-cost.js";

export interface Evaluator {
  debugType(value: unknown): unknown;
  registry: { findBinaryOverload(operator: string, left: unknown, right: unknown): { handler: Handler } | undefined };
}

type Handler = (left: unknown, right: unknown, node: unknown, evaluator: Evaluator) => unknown;
type ListKind = { type: "set" } | { type: "map"; keys: string[] };

// Rules see plain arrays and objects. What the schema or the stored value adds to them is kept aside.
const listKinds = new WeakMap<unknown[], ListKind>();
const hiddenFields = new WeakMap<object, Record<string, unknown>>();

/** Marks a list whose schema is a set or a map, which changes what comparing and adding it means. */
export function markCelList<T>(list: T[], kind: ListKind): T[] {
  listKinds.set(list, kind);
  return list;
}

/** Remembers the fields of an object that its schema does not describe. Rules cannot read them, but comparisons see them. */
export function markCelHiddenFields(object: object, fields: Record<string, unknown>): void {
  if (Object.keys(fields).length > 0) hiddenFields.set(object, fields);
}

function isObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === null || prototype === Object.prototype;
}

function entriesOf(value: Record<string, unknown> | Map<unknown, unknown>): Map<unknown, unknown> {
  return value instanceof Map ? value : new Map(Object.entries(value));
}

function keyField(object: Record<string, unknown>, key: string): unknown {
  return object[key] ?? hiddenFields.get(object)?.[key];
}

function sameKey(left: unknown, right: unknown, keys: string[]): boolean {
  return isObject(left) && isObject(right) && keys.every((key) => celEquals(keyField(left, key), keyField(right, key)));
}

/** A text that equal values share and other values do not. Not every value has one. */
function identity(value: unknown): string | undefined {
  if (typeof value === "string") return "s" + value;
  if (typeof value === "boolean") return String(value);
  const number = value instanceof UnsignedInt ? value.value : value;
  return (typeof number === "number" || typeof number === "bigint") && Number.isSafeInteger(Number(number)) && Number(number) == number
    ? "n" + String(Number(number)) : undefined;
}

/** The identity of an entry of a set or a map list. */
function entryIdentity(entry: unknown, kind: ListKind): string | undefined {
  if (kind.type === "set") return identity(entry);
  if (!isObject(entry)) return undefined;
  const parts = kind.keys.map((key) => identity(keyField(entry, key)));
  return parts.includes(undefined) ? undefined : JSON.stringify(parts);
}

/** Finds the entries of a set or a map list that may stand for the same as another one, without comparing it with all of them. */
function entryIndex(values: unknown[], kind: ListKind): (value: unknown) => number[] {
  const known = new Map<string, number[]>(), other: number[] = [];
  values.forEach((value, index) => {
    const id = entryIdentity(value, kind), same = id === undefined ? other : known.get(id);
    if (same === undefined) known.set(id!, [index]);
    else same.push(index);
  });
  const all = values.map((_value, index) => index);
  return (value) => {
    const id = entryIdentity(value, kind);
    return id === undefined ? all : [...known.get(id) ?? [], ...other];
  };
}

function equalLists(left: unknown[], right: unknown[], evaluator?: Evaluator): boolean {
  if (left.length !== right.length) return false;
  const kind = listKinds.get(left);
  if (kind === undefined) {
    for (let index = 0; index < left.length; index++) if (!celEquals(left[index], right[index], evaluator)) return false;
    return true;
  }
  const match = (a: unknown, b: unknown): boolean => kind.type === "set" || sameKey(a, b, kind.keys);
  const covers = (some: unknown[], all: unknown[]): boolean => {
    const candidates = entryIndex(all, kind);
    return some.every((value) => candidates(value).some((index) => match(value, all[index]) && celEquals(value, all[index], evaluator)));
  };
  return covers(left, right) && covers(right, left);
}

const isEnumerable = Object.prototype.propertyIsEnumerable;

function equalObjects(left: Record<string, unknown>, right: Record<string, unknown>, evaluator?: Evaluator): boolean {
  const keys = Object.keys(left);
  if (keys.length !== Object.keys(right).length) return false;
  for (const key of keys) if (!isEnumerable.call(right, key) || !celEquals(left[key], right[key], evaluator)) return false;
  return true;
}

function isNumeric(value: unknown): value is number | bigint {
  return typeof value === "number" || typeof value === "bigint";
}

/** CEL equality at run time. Values of different types are not equal. */
export function celEquals(left: unknown, right: unknown, evaluator?: Evaluator): boolean {
  countCelVisits(typeof left === "string" && typeof right === "string" && left.length === right.length ? 1 + left.length / 50 : 1);
  if (left === right) return true;
  if (left instanceof UnsignedInt) left = left.value;
  if (right instanceof UnsignedInt) right = right.value;
  if (typeof left !== "object" || typeof right !== "object" || left === null || right === null) return isNumeric(left) && isNumeric(right) && left == right;
  if (Array.isArray(left)) return Array.isArray(right) && equalLists(left, right, evaluator);
  if (left instanceof Optional) {
    if (!(right instanceof Optional) || left.hasValue() !== right.hasValue()) return false;
    return !left.hasValue() || celEquals(left.value(), right.value(), evaluator);
  }
  if (left instanceof Map || isObject(left)) {
    if (!(right instanceof Map || isObject(right))) return false;
    if (left instanceof Map || right instanceof Map) {
      const a = entriesOf(left), b = entriesOf(right);
      return a.size === b.size && [...a].every(([key, value]) => b.has(key) && celEquals(value, b.get(key), evaluator));
    }
    const hiddenLeft = hiddenFields.get(left), hiddenRight = hiddenFields.get(right);
    return equalObjects(left, right, evaluator) && (hiddenLeft === hiddenRight || isDeepStrictEqual(hiddenLeft ?? {}, hiddenRight ?? {}));
  }
  if (left instanceof Uint8Array) return right instanceof Uint8Array && Buffer.compare(left, right) === 0;
  if (left instanceof Date) return right instanceof Date && left.getTime() === right.getTime();
  if (left instanceof Duration) return right instanceof Duration && left.seconds === right.seconds && left.nanos === right.nanos;
  if (evaluator === undefined || left.constructor !== right.constructor) return false;
  const type = evaluator.debugType(left);
  return evaluator.registry.findBinaryOverload("==", type, type)?.handler(left, right, undefined, evaluator) === true;
}

function isZero(value: unknown): boolean {
  if (value instanceof UnsignedInt) return value.value === 0n;
  if (value instanceof Duration) return value.seconds === 0n && value.nanos === 0;
  if (value instanceof Date) return value.getTime() === Date.parse("0001-01-01T00:00:00Z");
  if (Array.isArray(value) || value instanceof Uint8Array) return value.length === 0;
  if (value instanceof Map || isObject(value)) return entriesOf(value).size === 0;
  return value === null || value === false || value === 0 || value === 0n || value === "";
}

/** Adds to a set or a map list, which keeps its entries unique. */
function addToList(left: unknown[], right: unknown[], kind: ListKind): unknown[] {
  const result = [...left], candidates = entryIndex(left, kind), added = new Map<string, number>();
  const same = (value: unknown, other: unknown): boolean => kind.type === "set" ? celEquals(value, other) : sameKey(value, other, kind.keys);
  for (const value of right) {
    const id = entryIdentity(value, kind);
    let index = candidates(value).find((position) => same(value, result[position])) ?? (id === undefined ? undefined : added.get(id));
    if (index === undefined) index = result.findIndex((other, position) => position >= left.length && (id === undefined || entryIdentity(other, kind) === undefined) && same(value, other));
    if (index < 0) {
      if (id !== undefined) added.set(id, result.length);
      result.push(value);
    } else if (kind.type === "map") result[index] = value;
  }
  return markCelList(result, kind);
}

function operate(operator: string, left: unknown, right: unknown, evaluator: Evaluator): unknown {
  // The library waits for promises before it applies the operator.
  if (left instanceof Promise || right instanceof Promise) return undefined;
  if (operator === "==") return celEquals(left, right, evaluator);
  if (operator === "!=") return !celEquals(left, right, evaluator);
  if (operator === "in") return Array.isArray(right) ? right.some((value) => celEquals(value, left, evaluator)) : undefined;
  const kind = Array.isArray(left) && Array.isArray(right) ? listKinds.get(left) : undefined;
  return kind === undefined ? undefined : addToList(left as unknown[], right as unknown[], kind);
}

interface OperatorNode {
  handle: Handler;
  meta?: { check(checker: unknown, node: OperatorNode, context: unknown): unknown };
}

const operators = new Set<string>(["==", "!=", "in", "+"]);

/** Gives comparisons and list additions the semantics of custom resources: sets, map lists, unknown fields and optionals. */
export function adaptOperator(node: ASTNode): void {
  const { op } = node, meta = (node as unknown as OperatorNode).meta;
  if (!operators.has(op) || meta === undefined) return;
  const check = meta.check;
  meta.check = (checker, target, context) => {
    const type = check(checker, target, context), handle = target.handle;
    target.handle = (left, right, ast, evaluator) => operate(op, left, right, evaluator) ?? handle(left, right, ast, evaluator);
    return type;
  };
}

export function registerKubernetesValuesCel(environment: Environment): void {
  environment.registerOperator("optional<T> == optional<T>", (left: unknown, right: unknown) => celEquals(left, right))
    .registerFunction("OptionalNamespace.ofNonZeroValue(A): optional<A>", (_ns: unknown, value: unknown) =>
      isZero(value) ? Optional.none() : Optional.of(value));
}
