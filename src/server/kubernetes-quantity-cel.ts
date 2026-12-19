import type { Environment } from "@marcbachmann/cel-js";

const nano = 1_000_000_000n;
const maxInt = (1n << 63n) - 1n;
const minInt = -(1n << 63n);
const decimalPowers: Record<string, number> = { "": 0, n: -9, u: -6, m: -3, k: 3, M: 6, G: 9, T: 12, P: 15, E: 18 };
const binaryPowers: Record<string, number> = { Ki: 10, Mi: 20, Gi: 30, Ti: 40, Pi: 50, Ei: 60 };
interface Amount { value: bigint; scale: number }

function int64(value: bigint): boolean { return value >= minInt && value <= maxInt; }

export class KubernetesQuantity {
  constructor(readonly nanos: bigint, readonly amount: Amount | undefined) {}

  static parse(input: string): KubernetesQuantity | undefined {
    if (input.length === 0 || input.length > 4096) return undefined;
    const match = /^([+-]?)(\d*)(?:\.(\d*))?([eE][+-]?\d+|[numkMGTPE]|[KMGTPE]i)?$/.exec(input);
    if (match === null) return undefined;
    const negative = match[1] === "-";
    const whole = match[2] ?? "";
    const fraction = match[3] ?? "";
    const suffix = match[4] ?? "";
    const binary = binaryPowers[suffix];
    const exponent = binary === undefined
      ? decimalPowers[suffix] ?? (/^[eE][+-]?\d+$/.test(suffix) ? Number(suffix.slice(1)) : NaN) : 0;
    if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > 1000) return undefined;
    const digits = BigInt((whole + fraction) || "0");
    const factor = binary === undefined ? 1n : 1n << BigInt(binary);
    const scale = exponent - fraction.length;
    const magnitude = digits * factor;
    const nanoPower = scale + 9;
    let nanos = nanoPower >= 0 ? magnitude * 10n ** BigInt(nanoPower)
      : (magnitude + 10n ** BigInt(-nanoPower) - 1n) / 10n ** BigInt(-nanoPower);
    if (binary !== undefined && nanos > maxInt * nano) nanos = maxInt * nano;
    if (negative) nanos = -nanos;
    const significantWhole = whole.replace(/^0+/, "") || "0";
    const precision = binary === undefined ? 18 - significantWhole.length - fraction.length
      : fraction.length === 0 ? 14 - significantWhole.length - Math.floor(binary * 3 / 10) : -1;
    const value = magnitude * (negative ? -1n : 1n);
    const amount = precision >= 0 && scale >= -9 && int64(digits) && int64(magnitude)
      ? { value, scale } : undefined;
    return new KubernetesQuantity(nanos, amount);
  }

  integer(): bigint | undefined {
    if (this.amount === undefined || this.amount.scale < 0) return undefined;
    const result = this.amount.value * 10n ** BigInt(this.amount.scale);
    return int64(result) ? result : undefined;
  }

  add(other: KubernetesQuantity | bigint, subtract = false): KubernetesQuantity {
    const rhs = typeof other === "bigint" ? new KubernetesQuantity(other * nano, { value: other, scale: 0 }) : other;
    let amount: Amount | undefined;
    if (this.amount !== undefined && rhs.amount !== undefined) {
      const left = this.amount;
      const right = { value: rhs.amount.value * (subtract ? -1n : 1n), scale: rhs.amount.scale };
      if (right.value === 0n) amount = { ...left };
      else if (left.value === 0n) amount = right;
      else {
        const scale = Math.min(left.scale, right.scale);
        const a = left.value * 10n ** BigInt(left.scale - scale);
        const b = right.value * 10n ** BigInt(right.scale - scale);
        if (int64(a) && int64(b) && int64(a + b)) amount = { value: a + b, scale };
      }
    }
    return new KubernetesQuantity(this.nanos + (subtract ? -rhs.nanos : rhs.nanos), amount);
  }
}

export function registerKubernetesQuantityCel(environment: Environment): void {
  environment.registerType("KubernetesQuantity", { ctor: KubernetesQuantity, fields: {} })
    .registerFunction("quantity(string): KubernetesQuantity", (value) => {
      const result = KubernetesQuantity.parse(value);
      if (result === undefined) throw new Error("invalid quantity");
      return result;
    })
    .registerFunction("isQuantity(string): bool", (value) => KubernetesQuantity.parse(value) !== undefined)
    .registerFunction("sign(KubernetesQuantity): int", (value) => value.nanos < 0n ? -1n : value.nanos > 0n ? 1n : 0n)
    .registerFunction("KubernetesQuantity.isInteger(): bool", (value) => value.integer() !== undefined)
    .registerFunction("KubernetesQuantity.asInteger(): int", (value) => {
      const result = value.integer();
      if (result === undefined) throw new Error("cannot convert value to integer");
      return result;
    })
    .registerFunction("KubernetesQuantity.asApproximateFloat(): double", (value) => Number(String(value.nanos) + "e-9"))
    .registerFunction("KubernetesQuantity.isLessThan(KubernetesQuantity): bool", (a, b) => a.nanos < b.nanos)
    .registerFunction("KubernetesQuantity.isGreaterThan(KubernetesQuantity): bool", (a, b) => a.nanos > b.nanos)
    .registerFunction("KubernetesQuantity.compareTo(KubernetesQuantity): int", (a, b) => a.nanos < b.nanos ? -1n : a.nanos > b.nanos ? 1n : 0n)
    .registerFunction("KubernetesQuantity.add(KubernetesQuantity): KubernetesQuantity", (a, b) => a.add(b))
    .registerFunction("KubernetesQuantity.add(int): KubernetesQuantity", (a, b) => a.add(b))
    .registerFunction("KubernetesQuantity.sub(KubernetesQuantity): KubernetesQuantity", (a, b) => a.add(b, true))
    .registerFunction("KubernetesQuantity.sub(int): KubernetesQuantity", (a, b) => a.add(b, true))
    .registerOperator("KubernetesQuantity == KubernetesQuantity: bool", (a, b) => a.nanos === b.nanos);
}
