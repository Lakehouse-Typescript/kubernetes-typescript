import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { checkAdmissionPolicyExpression, evaluateAdmissionCondition, parseAdmissionCondition } from "../../../src/server/admission-cel.js";

test("Kubernetes list CEL matches the upstream library", async () => {
  const fixture = JSON.parse(readFileSync(new URL("../../fixtures/lists-v1.37.json", import.meta.url), "utf8")) as {
    cases: Array<{ expression: string; value?: string; error?: string }>;
  };
  for (const { expression, value, error } of fixture.cases) {
    const check = checkAdmissionPolicyExpression(expression);
    if (error === "compile") {
      assert.equal(check.valid, false, expression);
    } else if (error !== undefined) {
      await assert.rejects(async () => parseAdmissionCondition(expression)({}), () => true, expression);
    } else {
      assert.equal(check.valid, true, expression);
      assert.equal(String(await parseAdmissionCondition(expression)({})), value, expression);
    }
  }
});

test("list search type checks its argument and handles dynamic values", async () => {
  assert.equal(checkAdmissionPolicyExpression('[1, 2].indexOf("1")').valid, false);
  assert.equal(await parseAdmissionCondition('object.values.lastIndexOf(2)')({ object: { values: [2n, 1n, 2n] } }), 2n);
  assert.equal(await parseAdmissionCondition('[1, 2u].isSorted()')({}), true);
  assert.equal(await parseAdmissionCondition('[2u, 1].isSorted()')({}), false);
  await assert.rejects(async () => parseAdmissionCondition('[null].isSorted()')({}));
});

test("admission conditions return booleans and reject other result types", () => {
  assert.equal(evaluateAdmissionCondition("true", {}), true);
  assert.throws(() => evaluateAdmissionCondition("1", {}), /must evaluate to a boolean/);
});
