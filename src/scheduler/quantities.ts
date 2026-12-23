export type ResourceVector = Map<string, bigint>;
export type ResourceQuantityParser = (value: unknown, name: string) => bigint | undefined;

export const resourceQuantityScale = 1_000_000_000n;

export interface QuantityRatio {
  numerator: bigint;
  denominator: bigint;
}

const decimalSuffixes: Readonly<Record<string, QuantityRatio>> = {
  "": { numerator: 1n, denominator: 1n },
  n: { numerator: 1n, denominator: 1_000_000_000n },
  u: { numerator: 1n, denominator: 1_000_000n },
  m: { numerator: 1n, denominator: 1_000n },
  k: { numerator: 1_000n, denominator: 1n },
  M: { numerator: 1_000_000n, denominator: 1n },
  G: { numerator: 1_000_000_000n, denominator: 1n },
  T: { numerator: 1_000_000_000_000n, denominator: 1n },
  P: { numerator: 1_000_000_000_000_000n, denominator: 1n },
  E: { numerator: 1_000_000_000_000_000_000n, denominator: 1n },
};
const binarySuffixes: Readonly<Record<string, bigint>> = {
  Ki: 1n << 10n, Mi: 1n << 20n, Gi: 1n << 30n,
  Ti: 1n << 40n, Pi: 1n << 50n, Ei: 1n << 60n,
};

const quantityCacheSize = 256;
const cachedKeys = new Array<string | undefined>(quantityCacheSize);
const cachedRatios = new Array<QuantityRatio | undefined>(quantityCacheSize);
const observedHashes = new Uint32Array(quantityCacheSize);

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
  const key = String(value);
  if (key.length > 64) return parseUncachedQuantityRatio(key);
  let hash = 0;
  for (let i = 0; i < key.length; i++) hash = (Math.imul(hash, 31) + key.charCodeAt(i)) | 0;
  const slot = hash & (quantityCacheSize - 1);
  const cached = cachedKeys[slot] === key ? cachedRatios[slot] : undefined;
  if (cached !== undefined) return { numerator: cached.numerator, denominator: cached.denominator };
  const ratio = parseUncachedQuantityRatio(key);
  if (ratio !== undefined) {
    const fingerprint = hash >>> 0;
    // Admit repeated values to keep one-off quantities from churning the cache.
    if (observedHashes[slot] === fingerprint) {
      // Copy the key so a short quantity cannot retain a larger input string.
      cachedKeys[slot] = Buffer.from(key, "ascii").toString("ascii");
      cachedRatios[slot] = { numerator: ratio.numerator, denominator: ratio.denominator };
    } else observedHashes[slot] = fingerprint;
  }
  return ratio;
}

function parseUncachedQuantityRatio(value: string): QuantityRatio | undefined {
  // Like upstream, a quantity has either a decimal exponent or a suffix, never both.
  const match = /^([+]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+)|([a-zA-Z]*))$/.exec(value);
  if (match === null) return undefined;
  const whole = match[2] ?? "0";
  const fraction = match[3] ?? match[4] ?? "";
  const exponent = Number(match[5] ?? "0");
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 100) return undefined;
  const suffix = match[6] ?? "";
  const factor = Object.hasOwn(decimalSuffixes, suffix) ? decimalSuffixes[suffix] : undefined;
  const binaryFactor = Object.hasOwn(binarySuffixes, suffix) ? binarySuffixes[suffix] : undefined;
  if (factor === undefined && binaryFactor === undefined) return undefined;
  let numerator = BigInt(whole + fraction);
  let denominator = 10n ** BigInt(fraction.length);
  numerator *= 10n ** BigInt(Math.max(0, exponent));
  denominator *= 10n ** BigInt(Math.max(0, -exponent));
  if (factor !== undefined) {
    numerator *= factor.numerator;
    denominator *= factor.denominator;
  } else {
    numerator *= binaryFactor as bigint;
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
    [resourceQuantityScale, ""], [1_000_000n, "m"], [1_000n, "u"],
  ] as const) {
    if (magnitude % scale === 0n) return sign + (magnitude / scale).toString() + suffix;
  }
  return sign + magnitude.toString() + "n";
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
