import type { Environment } from "@marcbachmann/cel-js";
import { Duration, UnsignedInt } from "@marcbachmann/cel-js/evaluator";

const comparable = ["int", "uint", "double", "bool", "google.protobuf.Duration", "google.protobuf.Timestamp", "string", "bytes"] as const;
const summable = ["int", "uint", "double", "google.protobuf.Duration"] as const;
const minInt = -(1n << 63n);
const maxInt = (1n << 63n) - 1n;

function compare(a: unknown, b: unknown): number {
  if (a instanceof UnsignedInt) a = a.value;
  if (b instanceof UnsignedInt) b = b.value;
  if ((typeof a === "bigint" || typeof a === "number") && (typeof b === "bigint" || typeof b === "number")) {
    if (Number.isNaN(a) || Number.isNaN(b)) return 0;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (typeof a === "boolean" && typeof b === "boolean") return a < b ? -1 : a > b ? 1 : 0;
  if (typeof a === "string" && typeof b === "string") return Buffer.compare(Buffer.from(a), Buffer.from(b));
  if (a instanceof Uint8Array && b instanceof Uint8Array) return Buffer.compare(a, b);
  if (a instanceof Date && b instanceof Date) return compare(a.getTime(), b.getTime());
  if (a instanceof Duration && b instanceof Duration) {
    return compare(a.seconds * 1_000_000_000n + BigInt(a.nanos), b.seconds * 1_000_000_000n + BigInt(b.nanos));
  }
  return 0;
}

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
  const equal = environment.parse("left == right");
  const matches = (left: unknown, right: unknown): boolean => {
    try { return equal({ left, right }) === true; } catch { return false; }
  };
  environment.registerFunction("list<T>.indexOf(T): int", (values: unknown[], item: unknown) =>
    BigInt(values.findIndex((value) => matches(value, item))));
  environment.registerFunction("list<T>.lastIndexOf(T): int", (values: unknown[], item: unknown) =>
    BigInt(values.findLastIndex((value) => matches(value, item))));
  environment.registerFunction("dyn.includes(dyn): bool", (value: unknown, item: unknown) =>
    Array.isArray(value) ? value.some((entry: unknown) => matches(entry, item)) : matches(value, item));
}
