import type { Environment } from "@marcbachmann/cel-js";
import { Duration, UnsignedInt } from "@marcbachmann/cel-js/evaluator";
import { countCelVisits } from "./kubernetes-cel-cost.js";
import { celEquals, type Evaluator } from "./kubernetes-values-cel.js";

const comparable = ["int", "uint", "double", "bool", "google.protobuf.Duration", "google.protobuf.Timestamp", "string", "bytes"] as const;
const summable = ["int", "uint", "double", "google.protobuf.Duration"] as const;
const minInt = -(1n << 63n);
/** Upstream stops much larger lists with its cost limit. */
const maximumRange = 100_000n;
const maxInt = (1n << 63n) - 1n;

function codeUnitRank(unit: number): number {
  return unit >= 0xe000 ? unit - 0x800 : unit >= 0xd800 ? unit + 0x2000 : unit;
}

/** Orders texts like their UTF-8 encodings, where the characters outside of the basic plane come last. */
function compareCodePoints(a: string, b: string): number {
  const length = Math.min(a.length, b.length);
  for (let index = 0; index < length; index++) {
    const left = a.charCodeAt(index), right = b.charCodeAt(index);
    if (left !== right) return codeUnitRank(left) - codeUnitRank(right);
  }
  return a.length - b.length;
}

function compare(a: unknown, b: unknown): number {
  if (a instanceof UnsignedInt) a = a.value;
  if (b instanceof UnsignedInt) b = b.value;
  if ((typeof a === "bigint" || typeof a === "number") && (typeof b === "bigint" || typeof b === "number")) {
    if (Number.isNaN(a) || Number.isNaN(b)) return 0;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (typeof a === "boolean" && typeof b === "boolean") return a < b ? -1 : a > b ? 1 : 0;
  if (typeof a === "string" && typeof b === "string") return compareCodePoints(a, b);
  if (a instanceof Uint8Array && b instanceof Uint8Array) return Buffer.compare(a, b);
  if (a instanceof Date && b instanceof Date) return compare(a.getTime(), b.getTime());
  if (a instanceof Duration && b instanceof Duration) {
    return compare(a.seconds * 1_000_000_000n + BigInt(a.nanos), b.seconds * 1_000_000_000n + BigInt(b.nanos));
  }
  return 0;
}

/** Sorts values by keys of a single comparable type. */
export function sortByKeys<T>(values: T[], keys: unknown[]): T[] {
  if (keys.length > 0 && !isComparable(keys[0])) throw new Error("list elements must be comparable");
  const type = (value: unknown): unknown => typeof value === "object" && value !== null ? value.constructor : typeof value;
  if (keys.some((key) => type(key) !== type(keys[0]))) throw new Error("list elements must have the same type");
  countCelVisits(values.length * Math.log2(values.length + 1) * 4);
  return values.map((_value, index) => index).sort((a, b) => compare(keys[a], keys[b])).map((index) => values[index]!);
}

function flatten(values: unknown[], depth: bigint): unknown[] {
  if (depth < 0n) throw new Error("level must be non-negative");
  const result: unknown[] = [];
  const collect = (list: unknown[], remaining: bigint): void => {
    for (const value of list) {
      if (remaining > 0n && Array.isArray(value)) collect(value, remaining - 1n);
      else result.push(value);
    }
  };
  collect(values, depth);
  return result;
}

function slice(values: unknown[], start: bigint, end: bigint): unknown[] {
  const problem = start < 0n || end < 0n ? "negative indexes not supported"
    : start > end ? "start index must be less than or equal to end index"
    : BigInt(values.length) < end ? `list is length ${values.length}` : undefined;
  if (problem !== undefined) throw new Error(`cannot slice(${start}, ${end}), ${problem}`);
  return values.slice(Number(start), Number(end));
}

class ListsNamespace {}

function isComparable(value: unknown): boolean {
  return typeof value === "bigint" || typeof value === "number" || typeof value === "boolean" || typeof value === "string" ||
    value instanceof UnsignedInt || value instanceof Uint8Array || value instanceof Date || value instanceof Duration;
}

function sum(values: unknown[], type: typeof summable[number]): unknown {
  if (type === "int") {
    let total = 0n;
    for (const value of values) {
      if (typeof value !== "bigint") throw new Error("no matching overload for list sum");
      total += value;
      if (total < minInt || total > maxInt) throw new Error("integer overflow");
    }
    return total;
  }
  if (type === "uint") {
    let total = new UnsignedInt(0n);
    for (const value of values) {
      if (!(value instanceof UnsignedInt)) throw new Error("no matching overload for list sum");
      total = new UnsignedInt(total.value + value.value);
    }
    return total;
  }
  if (type === "double") {
    let total = 0;
    for (const value of values) {
      if (typeof value !== "number") throw new Error("no matching overload for list sum");
      total += value;
    }
    return total;
  }
  let nanos = 0n;
  for (const value of values) {
    if (!(value instanceof Duration)) throw new Error("no matching overload for list sum");
    nanos += value.seconds * 1_000_000_000n + BigInt(value.nanos);
    if (nanos < minInt || nanos > maxInt) throw new Error("duration overflow");
  }
  return new Duration(nanos / 1_000_000_000n, Number(nanos % 1_000_000_000n));
}

export function registerKubernetesListsCel(environment: Environment): void {
  environment.registerType("KubernetesListsNamespace", { ctor: ListsNamespace, fields: {} })
    .registerConstant("lists", "KubernetesListsNamespace", new ListsNamespace())
    .registerFunction("KubernetesListsNamespace.range(int): list<int>", (_ns: unknown, size: bigint) => {
      if (size < 0n) throw new Error(`lists.range: size must be non-negative, got ${size}`);
      if (size > maximumRange) throw new Error(`lists.range: size ${size} exceeds maximum allowed (${maximumRange})`);
      return Array.from({ length: Number(size) }, (_value, index) => BigInt(index));
    })
    .registerFunction("list<T>.reverse(): list<T>", (values: unknown[]) => [...values].reverse())
    .registerFunction("list<T>.slice(int, int): list<T>", slice)
    .registerFunction("list<T>.sort(): list<T>", (values: unknown[]) => sortByKeys(values, values))
    .registerFunction("list<T>.distinct(): list<T>", function (this: Evaluator, values: unknown[]) {
      return values.filter((value, index) => values.findIndex((other) => celEquals(value, other, this)) === index);
    })
    .registerFunction("list<dyn>.flatten(): list<dyn>", (values: unknown[]) => flatten(values, 1n))
    .registerFunction("list<dyn>.flatten(int): list<dyn>", flatten);
  for (const type of comparable) {
    environment.registerFunction(`list<${type}>.isSorted(): bool`, (values: unknown[]) => {
      if (values.some((value) => !isComparable(value))) throw new Error("no matching overload for list comparison");
      for (let i = 1; i < values.length; i++) if (compare(values[i - 1], values[i]) > 0) return false;
      return true;
    });
    for (const operation of ["min", "max"] as const) {
      environment.registerFunction(`list<${type}>.${operation}(): ${type}`, (values: unknown[]) => {
        if (values.length === 0) throw new Error(`${operation} called on empty list`);
        if (values.some((value) => !isComparable(value))) throw new Error("no matching overload for list comparison");
        let result = values[0];
        for (const value of values.slice(1)) {
          const order = compare(result, value);
          if (operation === "min" ? order > 0 : order < 0) result = value;
        }
        return result;
      });
    }
  }
  for (const type of summable) environment.registerFunction(`list<${type}>.sum(): ${type}`, (values: unknown[]) => sum(values, type));
  environment.registerFunction("list<T>.indexOf(T): int", function (this: Evaluator, values: unknown[], item: unknown) {
    return BigInt(values.findIndex((value) => celEquals(value, item, this)));
  });
  environment.registerFunction("list<T>.lastIndexOf(T): int", function (this: Evaluator, values: unknown[], item: unknown) {
    return BigInt(values.findLastIndex((value) => celEquals(value, item, this)));
  });
  environment.registerFunction("dyn.includes(dyn): bool", function (this: Evaluator, value: unknown, item: unknown) {
    return Array.isArray(value) ? value.some((entry: unknown) => celEquals(entry, item, this)) : celEquals(value, item, this);
  });
}
