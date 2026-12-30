import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parseAdmissionCondition } from "../../../src/server/admission-cel.js";
import { KubernetesQuantity } from "../../../src/server/kubernetes-quantity-cel.js";

function decimalNanos(input: string): bigint {
  const negative = input.startsWith("-");
  const [whole = "0", fraction = ""] = input.replace(/^-/, "").split(".");
  const value = BigInt(whole) * 1_000_000_000n + BigInt(fraction.slice(0, 9).padEnd(9, "0"));
  return negative ? -value : value;
}

test("quantity parsing matches Kubernetes v1.37", () => {
  const fixture = JSON.parse(readFileSync(new URL("../../fixtures/quantity-v1.37.json", import.meta.url), "utf8")) as {
    cases: Array<[string, [string, boolean] | null]>;
  };
  for (const [input, expected] of fixture.cases) {
    const quantity = KubernetesQuantity.parse(input);
    assert.equal(quantity !== undefined, expected !== null, input);
    if (quantity === undefined || expected === null) continue;
    assert.equal(quantity.nanos, decimalNanos(expected[0]), input);
    assert.equal(quantity.integer() !== undefined, expected[1], input);
  }
});

test("quantity CEL supports comparison, arithmetic and conversion", async () => {
  const expressions = [
    'quantity("200M") == quantity("0.2G")',
    'quantity("1Mi").isGreaterThan(quantity("1M"))',
    'quantity("50M").isLessThan(quantity("100M"))',
    'quantity("50k").add(20).sub(quantity("100k")).sub(-50000) == quantity("20")',
    'quantity("200M").compareTo(quantity("0.2G")) == 0',
    'quantity("1").asInteger() == 1 && !quantity("1.0").isInteger()',
    'quantity("1").asApproximateFloat() == 1.0 && sign(quantity("-1m")) == -1',
    'isQuantity("1.3Gi") && !isQuantity("1K")',
    'quantity("1m") != quantity("2m")',
  ];
  for (const expression of expressions) assert.equal(await parseAdmissionCondition(expression)({}), true, expression);
  await assert.rejects(async () => parseAdmissionCondition('quantity("1.0").asInteger()')({}));
  await assert.rejects(async () => parseAdmissionCondition('quantity("invalid")')({}));
});
