export type ResourceVector = Map<string, bigint>;
export type ResourceQuantityParser = (value: unknown, name: string) => bigint | undefined;

export const resourceQuantityScale = 1_000_000_000n;

export interface QuantityRatio {
  numerator: bigint;
  denominator: bigint;
}

function ceilDiv(value: bigint, divisor: bigint): bigint {
  if (value <= 0n) return 0n;
  return (value + divisor - 1n) / divisor;
}

export function parseResourceQuantity(value: unknown, resourceName: string): bigint | undefined {
  const ratio = parseQuantityRatio(value);
  if (ratio === undefined) return undefined;
  const scale = resourceName === "cpu" ? 1_000n : 1n;
  return ceilDiv(ratio.numerator * scale, ratio.denominator);
}

export function parseQuantityRatio(value: unknown): QuantityRatio | undefined {
  if (typeof value !== "string" && typeof value !== "number") return undefined;
  const match = /^([+]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?([a-zA-Z]*)$/.exec(String(value));
  if (match === null) return undefined;
  const whole = match[2] ?? "0";
  const fraction = match[3] ?? match[4] ?? "";
  const exponent = Number(match[5] ?? "0");
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 100) return undefined;
  const suffix = match[6] ?? "";
  const decimalSuffixes: Record<string, QuantityRatio> = {
    "": { numerator: 1n, denominator: 1n },
    n: { numerator: 1n, denominator: 1_000_000_000n },
    u: { numerator: 1n, denominator: 1_000_000n },
    m: { numerator: 1n, denominator: 1_000n },
    k: { numerator: 1_000n, denominator: 1n },
    K: { numerator: 1_000n, denominator: 1n },
    M: { numerator: 1_000_000n, denominator: 1n },
    G: { numerator: 1_000_000_000n, denominator: 1n },
    T: { numerator: 1_000_000_000_000n, denominator: 1n },
    P: { numerator: 1_000_000_000_000_000n, denominator: 1n },
    E: { numerator: 1_000_000_000_000_000_000n, denominator: 1n },
  };
  const binarySuffixes: Record<string, bigint> = {
    Ki: 1n << 10n,
    Mi: 1n << 20n,
    Gi: 1n << 30n,
    Ti: 1n << 40n,
    Pi: 1n << 50n,
    Ei: 1n << 60n,
  };
  const factor = decimalSuffixes[suffix];
  if (factor === undefined && binarySuffixes[suffix] === undefined) return undefined;
  let numerator = BigInt(whole + fraction);
  let denominator = 10n ** BigInt(fraction.length);
  numerator *= 10n ** BigInt(Math.max(0, exponent));
  denominator *= 10n ** BigInt(Math.max(0, -exponent));
  if (factor !== undefined) {
    numerator *= factor.numerator;
    denominator *= factor.denominator;
  } else {
    numerator *= binarySuffixes[suffix] as bigint;
  }
  return { numerator, denominator };
}

export function parseExactResourceQuantity(value: unknown): bigint | undefined {
  const ratio = parseQuantityRatio(value);
  if (ratio === undefined) return undefined;
  const scaled = ratio.numerator * resourceQuantityScale;
  const rounded = (scaled + ratio.denominator - 1n) / ratio.denominator;
  if (typeof value === "string" && /[KMGTPE]i$/.test(value)) {
    const maximum = ((1n << 63n) - 1n) * resourceQuantityScale;
    return rounded > maximum ? maximum : rounded;
  }
  return rounded;
}

export function formatExactResourceQuantity(value: bigint): string {
  const sign = value < 0n ? "-" : "";
  const magnitude = value < 0n ? -value : value;
  for (const [scale, suffix] of [
    [resourceQuantityScale, ""], [1_000_000n, "m"], [1_000n, "u"], [1n, "n"],
  ] as const) {
    if (magnitude % scale === 0n) return sign + (magnitude / scale).toString() + suffix;
  }
  return "0";
}

export function addResources(target: ResourceVector, source: ResourceVector): void {
  for (const [name, quantity] of source) {
    target.set(name, (target.get(name) ?? 0n) + quantity);
  }
}

export function maxResources(target: ResourceVector, source: ResourceVector): void {
  for (const [name, quantity] of source) {
    if (quantity > (target.get(name) ?? 0n)) target.set(name, quantity);
  }
}
