import type { ASTNode, Environment } from "@marcbachmann/cel-js";
import { Duration, UnsignedInt } from "@marcbachmann/cel-js/evaluator";
import { goQuote } from "../util/go-string.js";
import { countCelVisits } from "./kubernetes-cel-cost.js";
import { celEquals, type Evaluator } from "./kubernetes-values-cel.js";

const methods = new Set(["charAt", "indexOf", "lastIndexOf", "lowerAscii", "upperAscii", "replace", "split", "substring", "trim", "format"]);
const maxOutput = 4 * 1024 * 1024;
// eslint-disable-next-line no-control-regex
const space = /[\u0009-\u000d\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]/;
const surrogate = /[\ud800-\udbff]/;

/** The characters of a text. Most texts can be used as they are, because each of their characters takes a single unit. */
function characters(value: string): string | string[] {
  return surrogate.test(value) ? [...value] : value;
}

function text(value: string | string[]): string {
  return typeof value === "string" ? value : value.join("");
}

function trim(value: string): string {
  let start = 0, end = value.length;
  while (start < end && space.test(value[start]!)) start++;
  while (end > start && space.test(value[end - 1]!)) end--;
  return value.slice(start, end);
}

function checked(value: string): string {
  if (value.length > maxOutput) throw new Error("string result exceeds the size limit");
  return value;
}

function offset(value: bigint, length: number): number {
  if (value < 0n || value > BigInt(length)) throw new Error("index out of range");
  return Number(value);
}

function search(input: string, needle: string, start: bigint | undefined, last: boolean): bigint {
  const chars = characters(input), target = characters(needle);
  if (start !== undefined && start < 0n) throw new Error("index out of range");
  const pos = start === undefined ? (last && target.length !== 0 ? chars.length - 1 : last ? chars.length : 0) : Number(start > BigInt(chars.length) ? BigInt(chars.length) + 1n : start);
  if (target.length === 0) return BigInt(Math.min(pos < 0 ? chars.length : pos, chars.length));
  if (last && pos >= chars.length) return -1n;
  if (typeof chars === "string" && typeof target === "string") return BigInt(last ? chars.lastIndexOf(target, pos) : chars.indexOf(target, pos));
  const from = last ? Math.min(pos, chars.length - target.length) : pos;
  for (let i = from; last ? i >= 0 : i <= chars.length - target.length; i += last ? -1 : 1) {
    if ([...target].every((c, j) => chars[i + j] === c)) return BigInt(i);
  }
  return -1n;
}

function replace(input: string, old: string, replacement: string, limit = -1n): string {
  if (limit === 0n) return input;
  const pieces = old === "" ? [...input] : input.split(old);
  const count = old === "" ? pieces.length + 1 : pieces.length - 1;
  const n = limit < 0n || limit > BigInt(count) ? count : Number(limit);
  if (n === 0) return input;
  if (input.length + n * Math.max(0, replacement.length - old.length) > maxOutput) throw new Error("string result exceeds the size limit");
  if (old === "") return checked(replacement + pieces.slice(0, n - 1).join(replacement) +
    (n > 1 ? replacement : "") + pieces.slice(Math.max(0, n - 1)).join(""));
  return checked(pieces.slice(0, n).join(replacement) + replacement + pieces.slice(n).join(old));
}

function split(input: string, separator: string, limit = -1n): string[] {
  if (limit === 0n) return [];
  if (separator === "") {
    const chars = [...input];
    if (limit < 0n || limit >= BigInt(chars.length)) return chars;
    const n = Number(limit);
    return [...chars.slice(0, n - 1), chars.slice(n - 1).join("")];
  }
  if (limit < 0n) return input.split(separator);
  const parts = input.split(separator);
  if (limit >= BigInt(parts.length)) return parts;
  const n = Number(limit);
  return [...parts.slice(0, n - 1), parts.slice(n - 1).join(separator)];
}

function quote(input: string): string {
  const escapes: Record<string, string> = { "\x07": "\\a", "\b": "\\b", "\f": "\\f", "\n": "\\n", "\r": "\\r", "\t": "\\t", "\v": "\\v", "\\": "\\\\", '"': '\\"' };
  // eslint-disable-next-line no-control-regex
  return '"' + input.replace(/[\u0007\b\f\n\r\t\v\\"]/g, (c) => escapes[c] ?? c) + '"';
}

function durationText(value: Duration): string {
  let nanos = value.seconds * 1_000_000_000n + BigInt(value.nanos);
  const sign = nanos < 0n ? "-" : "";
  if (nanos < 0n) nanos = -nanos;
  const fraction = (nanos % 1_000_000_000n).toString().padStart(9, "0").replace(/0+$/, "");
  return sign + (nanos / 1_000_000_000n).toString() + (fraction === "" ? "" : "." + fraction) + "s";
}

function roundedDecimal(value: number, places: number): bigint {
  const view = new DataView(new ArrayBuffer(8));
  view.setFloat64(0, Math.abs(value));
  const bits = view.getBigUint64(0);
  const exponent = Number((bits >> 52n) & 0x7ffn);
  let numerator = bits & ((1n << 52n) - 1n);
  if (exponent !== 0) numerator |= 1n << 52n;
  const shift = (exponent === 0 ? 1 : exponent) - 1023 - 52;
  let denominator = 1n;
  if (shift >= 0) numerator <<= BigInt(shift);
  else denominator <<= BigInt(-shift);
  if (places >= 0) numerator *= 10n ** BigInt(places);
  else denominator *= 10n ** BigInt(-places);
  const quotient = numerator / denominator, remainder = numerator % denominator;
  return quotient + (remainder * 2n > denominator || (remainder * 2n === denominator && quotient % 2n !== 0n) ? 1n : 0n);
}

function fixedDecimal(value: number, places: number, grouped: boolean): string {
  const negative = value < 0 || (!grouped && Object.is(value, -0));
  const digits = roundedDecimal(value, places).toString().padStart(places + 1, "0");
  let whole = places === 0 ? digits : digits.slice(0, -places);
  if (grouped) whole = whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return (negative ? "-" : "") + whole + (places === 0 ? "" : "." + digits.slice(-places));
}

function doubleText(value: number): string {
  if (Number.isNaN(value)) return "NaN";
  if (!Number.isFinite(value)) return value < 0 ? "-Inf" : "+Inf";
  if (Object.is(value, -0)) return "-0";
  const [mantissa = "", exponent = "0"] = value.toExponential().split("e");
  const exp = Number(exponent);
  if (exp >= 6 || exp < -4) return mantissa + "e" + (exp < 0 ? "-" : "+") + String(Math.abs(exp)).padStart(2, "0");
  return String(value);
}

function stringValue(value: unknown, nested = false): string {
  countCelVisits(3);
  if (value === null) return "null";
  if (typeof value === "string") return nested ? goQuote(value) : value;
  if (typeof value === "boolean" || typeof value === "bigint") return String(value);
  if (typeof value === "number") {
    if (nested) return Number.isFinite(value) ? fixedDecimal(value, 6, false) : goQuote(doubleText(value));
    return doubleText(value);
  }
  if (value instanceof UnsignedInt) return value.value.toString();
  if (value instanceof Duration) {
    const text = durationText(value);
    return nested ? `duration(${goQuote(text)})` : text;
  }
  if (value instanceof Date) {
    const text = value.toISOString().replace(/\.000Z$/, "Z").replace(/(\.\d*?)0+Z$/, "$1Z");
    return nested ? `timestamp(${goQuote(text)})` : text;
  }
  if (value instanceof Uint8Array) {
    const text = Buffer.from(value).toString("utf8");
    return nested ? "b" + goQuote(text) : text;
  }
  if (Array.isArray(value)) return "[" + value.map((item: unknown) => stringValue(item, true)).join(", ") + "]";
  if (typeof value === "object" && value !== null) {
    const entries: Array<[unknown, unknown]> = value instanceof Map ? [...value.entries()] : Object.entries(value);
    const pairs = entries.map(([key, item]) => [stringValue(key, true), stringValue(item, true)] as const);
    pairs.sort(([a], [b]) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
    return "{" + pairs.map(([key, item]) => key + ":" + item).join(", ") + "}";
  }
  throw new Error("unsupported format argument");
}

function format(pattern: string, args: unknown[]): string {
  let index = 0;
  const result = pattern.replace(/%(%|(?:\.(\d+))?([sdfebxXo])|.?)/g, (_match: string, spec: string, precisionText: string | undefined, verb: string | undefined) => {
    if (spec === "%") return "%";
    if (verb === undefined || index >= args.length) throw new Error("invalid format clause");
    const value = args[index++];
    if (verb === "s") return stringValue(value);
    const integer = value instanceof UnsignedInt ? value.value : value;
    if (verb === "d" || verb === "b" || verb === "x" || verb === "X" || verb === "o") {
      let text: string;
      if (typeof integer === "bigint") text = integer.toString(verb === "d" ? 10 : verb === "b" ? 2 : verb === "o" ? 8 : 16);
      else if (verb === "b" && typeof value === "boolean") text = value ? "1" : "0";
      else if ((verb === "x" || verb === "X") && (typeof value === "string" || value instanceof Uint8Array)) text = Buffer.from(value).toString("hex");
      else throw new Error("invalid format argument");
      return verb === "X" ? text.toUpperCase() : text;
    }
    const numeric = typeof value === "number" ? value : value === "NaN" ? NaN : value === "Infinity" ? Infinity : value === "-Infinity" ? -Infinity : undefined;
    if (numeric === undefined) throw new Error("invalid format argument");
    const precision = precisionText === undefined ? 6 : Number(precisionText);
    if (precision > 100) throw new Error("format precision exceeds the size limit");
    if (!Number.isFinite(numeric)) {
      const text = Number.isNaN(numeric) ? "NaN" : numeric < 0 ? "-∞" : "∞";
      return verb === "e" ? text.padStart(precision, " ") : text;
    }
    if (verb === "f") return fixedDecimal(numeric, precision, true);
    const negative = numeric < 0;
    let exp = Number(Math.abs(numeric).toExponential().split("e")[1] ?? "0");
    let rounded = roundedDecimal(numeric, 6 - exp);
    if (rounded >= 10_000_000n) { rounded /= 10n; exp++; }
    const digits = rounded.toString().padStart(7, "0");
    const mantissa = (negative ? "-" : "") + digits.slice(0, -6) + "." + digits.slice(-6);
    const superscript = [...String(Math.abs(exp)).padStart(2, "0")].map((c) => "⁰¹²³⁴⁵⁶⁷⁸⁹"[Number(c)]).join("");
    return mantissa + "×10" + (exp < 0 ? "⁻" : "") + superscript;
  });
  return checked(result);
}

export function registerKubernetesStringsCel(environment: Environment): void {
  environment.registerFunction("string.kubernetesCharAt(int): string", (s: string, i: bigint) => {
    const chars = characters(s); return chars[offset(i, chars.length)] ?? "";
  });
  for (const [name, last] of [["IndexOf", false], ["LastIndexOf", true]] as const) {
    environment.registerFunction(`string.kubernetes${name}(string): int`, (s: string, sub: string) => search(s, sub, undefined, last))
      .registerFunction(`string.kubernetes${name}(string, int): int`, (s: string, sub: string, i: bigint) => search(s, sub, i, last));
    environment.registerFunction(`list<T>.kubernetes${name}(T): int`, function (this: Evaluator, values: unknown[], item: unknown) {
      const matches = (value: unknown): boolean => celEquals(value, item, this);
      return BigInt(last ? values.findLastIndex(matches) : values.findIndex(matches));
    });
  }
  environment.registerFunction("string.kubernetesLowerAscii(): string", (s: string) => s.replace(/[A-Z]/g, (c) => c.toLowerCase()))
    .registerFunction("string.kubernetesUpperAscii(): string", (s: string) => s.replace(/[a-z]/g, (c) => c.toUpperCase()))
    .registerFunction("string.kubernetesTrim(): string", trim)
    .registerFunction("string.kubernetesReplace(string, string): string", (s: string, a: string, b: string) => replace(s, a, b))
    .registerFunction("string.kubernetesReplace(string, string, int): string", replace)
    .registerFunction("string.kubernetesSplit(string): list<string>", (s: string, sep: string) => split(s, sep))
    .registerFunction("string.kubernetesSplit(string, int): list<string>", split)
    .registerFunction("string.kubernetesSubstring(int): string", (s: string, start: bigint) => {
      const chars = characters(s); return text(chars.slice(offset(start, chars.length)));
    })
    .registerFunction("string.kubernetesSubstring(int, int): string", (s: string, start: bigint, end: bigint) => {
      const chars = characters(s); if (start > end) throw new Error("invalid substring range");
      return text(chars.slice(offset(start, chars.length), offset(end, chars.length)));
    })
    .registerFunction("string.kubernetesFormat(list<dyn>): string", format);
  class StringsNamespace {}
  environment.registerType("KubernetesStringsNamespace", { ctor: StringsNamespace, fields: {} })
    .registerConstant("strings", "KubernetesStringsNamespace", new StringsNamespace())
    .registerFunction("KubernetesStringsNamespace.quote(string): string", (_ns: unknown, s: string) => quote(s));
}

interface SizeNode {
  handle: (values: unknown[], ...rest: unknown[]) => unknown;
  meta: { check(checker: unknown, node: SizeNode, context: unknown): unknown };
}

/** Counts the characters of a long text far faster than the library does. */
function adaptSize(node: ASTNode): void {
  if ((node.op !== "call" && node.op !== "rcall") || node.args[0] !== "size") return;
  const { meta } = node as unknown as SizeNode, check = meta.check;
  meta.check = (checker, target, context) => {
    const type = check(checker, target, context), handle = target.handle;
    target.handle = (values, ...rest) => Array.isArray(values) && typeof values[0] === "string" && !surrogate.test(values[0])
      ? BigInt(values[0].length) : handle(values, ...rest);
    return type;
  };
}

export function useKubernetesStrings(node: ASTNode): void {
  adaptSize(node);
  if (node.op === "rcall" && typeof node.args[0] === "string" && methods.has(node.args[0])) {
    const name = node.args[0];
    node.args[0] = "kubernetes" + name[0]?.toUpperCase() + name.slice(1);
  }
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) for (const entry of value) visit(entry);
    else if (typeof value === "object" && value !== null && "op" in value && "args" in value) useKubernetesStrings(value as ASTNode);
  };
  visit(node.args);
}
