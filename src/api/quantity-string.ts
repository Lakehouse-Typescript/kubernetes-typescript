// Mirrors apimachinery resource.ParseQuantity followed by Quantity.String(), which is how
// upstream printers render quantities (for example "1024Mi" prints as "1Gi").

type QuantityFormat = "DecimalExponent" | "BinarySI" | "DecimalSI";

interface ParsedQuantity {
  // value = unscaled * 10^-scale, matching inf.Dec; int64 amounts use the same encoding.
  unscaled: bigint;
  scale: number;
  format: QuantityFormat;
  cached?: string;
}

const maxInt64 = (1n << 63n) - 1n;
const minInt64 = -(1n << 63n);
const decimalSuffixes: Readonly<Record<string, number>> = { n: -9, u: -6, m: -3, "": 0, k: 3, M: 6, G: 9, T: 12, P: 15, E: 18 };
const binarySuffixes: Readonly<Record<string, number>> = { Ki: 10, Mi: 20, Gi: 30, Ti: 40, Pi: 50, Ei: 60 };
const decimalNames = new Map(Object.entries(decimalSuffixes).map(([name, exponent]) => [exponent, name]));
const binaryNames = new Map([[0, ""], ...Object.entries(binarySuffixes).map(([name, exponent]) => [exponent, name] as const)]);

const fitsInt64 = (value: bigint): boolean => value >= minInt64 && value <= maxInt64;
const abs = (value: bigint): bigint => value < 0n ? -value : value;

function splitQuantity(text: string): { positive: boolean; value: string; num: string; denom: string; suffix: string } | undefined {
  let position = 0;
  let positive = true;
  if (text[0] === "-" || text[0] === "+") {
    positive = text[0] === "+";
    position++;
  }
  while (position < text.length && text[position] === "0") position++;
  if (position >= text.length) return { positive, value: "0", num: "0", denom: "", suffix: "" };
  const start = position;
  while (position < text.length && /\d/.test(text[position]!)) position++;
  const num = text.slice(start, position) || "0";
  let denom = "";
  if (text[position] === ".") {
    const fraction = ++position;
    while (position < text.length && /\d/.test(text[position]!)) position++;
    denom = text.slice(fraction, position);
  }
  const value = text.slice(0, position);
  const suffix = text.slice(position);
  return /^[eEinumkKMGTP]*[-+]?\d*$/.test(suffix) ? { positive, value, num, denom, suffix } : undefined;
}

function interpretSuffix(suffix: string): { base: 2 | 10; exponent: number; format: QuantityFormat } | undefined {
  if (Object.hasOwn(decimalSuffixes, suffix)) return { base: 10, exponent: decimalSuffixes[suffix]!, format: "DecimalSI" };
  if (Object.hasOwn(binarySuffixes, suffix)) return { base: 2, exponent: binarySuffixes[suffix]!, format: "BinarySI" };
  if (suffix.length > 1 && (suffix[0] === "e" || suffix[0] === "E") && /^[-+]?\d+$/.test(suffix.slice(1))) {
    return { base: 10, exponent: Number(suffix.slice(1)), format: "DecimalExponent" };
  }
  return undefined;
}

// inf.Dec.SetString of the sign, digits and fraction that splitQuantity accepted; it rejects a bare ".".
function decimalValue(value: string): { unscaled: bigint; scale: number } | undefined {
  const [whole, fraction = ""] = value.replace(/^[-+]/, "").split(".") as [string, string?];
  if (whole === "" && fraction === "") return undefined;
  const unscaled = BigInt(whole + fraction);
  return { unscaled: value.startsWith("-") ? -unscaled : unscaled, scale: fraction.length };
}

function parseQuantity(text: string): ParsedQuantity | undefined {
  if (text === "") return undefined;
  if (text === "0") return { unscaled: 0n, scale: 0, format: "DecimalSI", cached: text };
  const parts = splitQuantity(text);
  if (parts === undefined) return undefined;
  const suffix = interpretSuffix(parts.suffix);
  // Go accepts any int32 exponent; beyond this bound the exact big-number arithmetic is not worth its cost.
  if (suffix === undefined || Math.abs(suffix.exponent) > 10_000) return undefined;
  const { num, denom } = parts;
  let scale = 0;
  let mantissa = 1n;
  let precision: number;
  if (suffix.format === "BinarySI") {
    if (suffix.exponent >= 0 && denom.length === 0) {
      mantissa = 1n << BigInt(suffix.exponent);
      precision = 15 - num.length - Math.trunc(suffix.exponent * 3 / 10) - 1;
    } else precision = -1;
  } else {
    scale = suffix.exponent;
    precision = 18 - (num.length + denom.length);
  }
  if (precision >= 0) {
    scale -= denom.length;
    if (scale >= -9) {
      const shifted = num + denom;
      const value = BigInt(shifted);
      const product = value * mantissa;
      if (fitsInt64(product)) {
        const result = parts.positive ? product : -product;
        const canonical = suffix.format === "BinarySI"
          ? suffix.exponent % 10 === 0 && (value & 7n) !== 0n
          : scale % 3 === 0 && !shifted.endsWith("000") && shifted[0] !== "0";
        return { unscaled: result, scale: -scale, format: suffix.format, ...(canonical ? { cached: text } : {}) };
      }
    }
  }
  const amount = decimalValue(parts.value);
  if (amount === undefined) return undefined;
  let unscaled = abs(amount.unscaled);
  let decimalScale = amount.scale;
  if (suffix.base === 10) decimalScale -= suffix.exponent;
  else unscaled <<= BigInt(suffix.exponent);
  let format = suffix.format;
  if (unscaled !== 0n) {
    // Round non-zero values up to whole nano units, as inf.Dec.Round(9, RoundUp) does.
    if (decimalScale > 9) {
      const divisor = 10n ** BigInt(decimalScale - 9);
      unscaled = (unscaled + divisor - 1n) / divisor;
    } else unscaled *= 10n ** BigInt(9 - decimalScale);
    decimalScale = 9;
  }
  if (format === "BinarySI" && unscaled > maxInt64 * 10n ** BigInt(Math.max(decimalScale, 0))) {
    unscaled = maxInt64;
    decimalScale = 0;
  }
  if (format === "BinarySI" && unscaled > 0n && unscaled < 10n ** BigInt(Math.max(decimalScale, 0))) format = "DecimalSI";
  return { unscaled: amount.unscaled < 0n ? -unscaled : unscaled, scale: decimalScale, format };
}

function removeFactors(value: bigint, factor: bigint): { amount: bigint; times: number } {
  let amount = value;
  let times = 0;
  while (amount !== 0n && amount % factor === 0n) {
    amount /= factor;
    times++;
  }
  return { amount, times };
}

function decimalCanonical(unscaled: bigint, scale: number): { number: bigint; exponent: number } {
  const removed = removeFactors(unscaled, 10n);
  let amount = removed.amount;
  let exponent = -scale + removed.times;
  while (exponent % 3 !== 0) {
    amount *= 10n;
    exponent--;
  }
  return { number: amount, exponent };
}

function canonicalQuantity(quantity: ParsedQuantity): string {
  if (quantity.cached !== undefined) return quantity.cached;
  if (quantity.unscaled === 0n) return "0";
  let format = quantity.format;
  let integer: bigint | undefined;
  if (format === "BinarySI") {
    // Binary amounts are whole numbers (scale 0), thousandths (scale 3) or nano-scaled decimals (scale 9).
    if (abs(quantity.unscaled) < 1024n * 10n ** BigInt(Math.max(quantity.scale, 0))) format = "DecimalSI";
    else if (quantity.scale <= 0) integer = quantity.unscaled * 10n ** BigInt(-quantity.scale);
    else if (quantity.unscaled % 10n ** BigInt(quantity.scale) === 0n) integer = quantity.unscaled / 10n ** BigInt(quantity.scale);
    else format = "DecimalSI";
  }
  if (format === "BinarySI" && integer !== undefined) {
    const { amount, times } = removeFactors(integer, 1024n);
    return String(amount) + binaryNames.get(times * 10)!;
  }
  const { number, exponent } = decimalCanonical(quantity.unscaled, quantity.scale);
  const suffix = format === "DecimalExponent" ? exponent === 0 ? "" : "e" + exponent : decimalNames.get(exponent) ?? "";
  return String(number) + suffix;
}

/** Formats an amount in thousandths the way Go's resource.NewMilliQuantity(value, format).String() does. */
export function milliQuantityString(value: bigint, format: "BinarySI" | "DecimalSI" = "DecimalSI"): string {
  return canonicalQuantity({ unscaled: value, scale: 3, format });
}

/** Formats a stored quantity the way Go's Quantity.String() does; absent quantities are zero. */
export function quantityString(value: unknown): string {
  if (typeof value !== "string" && typeof value !== "number") return "0";
  const text = String(value).trim();
  const parsed = parseQuantity(text);
  return parsed === undefined ? text : canonicalQuantity(parsed);
}

/** Formats a ResourceList value after rounding it up to thousandths, as API defaulting does for every ResourceList. */
export function resourceListQuantityString(value: string | number): string {
  const text = String(value).trim();
  const parsed = parseQuantity(text);
  if (parsed === undefined) return text;
  if (parsed.scale <= 3) return canonicalQuantity(parsed);
  const divisor = 10n ** BigInt(parsed.scale - 3);
  const magnitude = (abs(parsed.unscaled) + divisor - 1n) / divisor;
  return canonicalQuantity({ unscaled: parsed.unscaled < 0n ? -magnitude : magnitude, scale: 3, format: parsed.format });
}
