import assert from "node:assert/strict";
import test from "node:test";
import { formatExactResourceQuantity, parseExactResourceQuantity, parseQuantityRatio, parseResourceQuantity } from "../src/scheduler/quantities.js";

test("quantity parsing preserves decimal, binary, fractional and exponent values", () => {
  for (const [suffix, numerator, denominator] of [
    ["", 1n, 1n], ["n", 1n, 1_000_000_000n], ["u", 1n, 1_000_000n], ["m", 1n, 1_000n],
    ["k", 1_000n, 1n], ["K", 1_000n, 1n], ["M", 1_000_000n, 1n], ["G", 1_000_000_000n, 1n],
    ["T", 1_000_000_000_000n, 1n], ["P", 1_000_000_000_000_000n, 1n], ["E", 1_000_000_000_000_000_000n, 1n],
    ["Ki", 1n << 10n, 1n], ["Mi", 1n << 20n, 1n], ["Gi", 1n << 30n, 1n],
    ["Ti", 1n << 40n, 1n], ["Pi", 1n << 50n, 1n], ["Ei", 1n << 60n, 1n],
  ] as const) {
    assert.deepEqual(parseQuantityRatio("1" + suffix), { numerator, denominator });
  }
  assert.deepEqual(parseQuantityRatio("+1.5Gi"), { numerator: 15n << 30n, denominator: 10n });
  assert.deepEqual(parseQuantityRatio(".5"), { numerator: 5n, denominator: 10n });
  assert.deepEqual(parseQuantityRatio("1e-3"), { numerator: 1n, denominator: 1_000n });
  assert.equal(parseResourceQuantity("0.1", "cpu"), 100n);
  assert.equal(parseResourceQuantity("0.1", "memory"), 1n);
  assert.equal(parseExactResourceQuantity("9Ei"), ((1n << 63n) - 1n) * 1_000_000_000n);
});

test("quantity cache keeps returned values independent across collisions", () => {
  parseQuantityRatio("100m");
  const first = parseQuantityRatio("100m");
  assert.ok(first);
  first.numerator = 999n;
  for (let i = 1; i <= 1024; i++) {
    const ratio = parseQuantityRatio(`${i}m`);
    assert.deepEqual(ratio, { numerator: BigInt(i), denominator: 1_000n });
    if (ratio !== undefined) ratio.denominator = 0n;
  }
  assert.deepEqual(parseQuantityRatio("100m"), { numerator: 100n, denominator: 1_000n });
  assert.deepEqual(parseQuantityRatio(2), parseQuantityRatio("2"));
  assert.deepEqual(parseQuantityRatio("1".repeat(70)), { numerator: BigInt("1".repeat(70)), denominator: 1n });
});

test("quantity parsing rejects unknown suffixes and invalid values", () => {
  for (const value of ["1constructor", "1toString", "1valueOf", "1hasOwnProperty", "1Z", "1e101", "-1", "", null, {}]) {
    assert.equal(parseQuantityRatio(value), undefined);
  }
});

test("exact quantities format positive and negative decimal scales", () => {
  assert.equal(formatExactResourceQuantity(0n), "0");
  assert.equal(formatExactResourceQuantity(1_000_000_000n), "1");
  assert.equal(formatExactResourceQuantity(1_000_000n), "1m");
  assert.equal(formatExactResourceQuantity(1_000n), "1u");
  assert.equal(formatExactResourceQuantity(1n), "1n");
  assert.equal(formatExactResourceQuantity(-1_000_000_000n), "-1");
  assert.equal(formatExactResourceQuantity(-1_000n), "-1u");
  assert.equal(formatExactResourceQuantity(123n), "123n");
});
