import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { checkAdmissionPolicyExpression, parseAdmissionCondition } from "../src/server/admission-cel.js";

function display(value: unknown): string {
  return Array.isArray(value) ? "[" + value.map(display).join(", ") + "]" : String(value);
}

test("Kubernetes string and set extensions match upstream CEL", async () => {
  const fixture = JSON.parse(readFileSync(new URL("./fixtures/strings-sets-v1.37.json", import.meta.url), "utf8")) as {
    cases: Array<{ expression: string; value?: string; error?: string }>;
  };
  for (const { expression, value, error } of fixture.cases) {
    const check = checkAdmissionPolicyExpression(expression);
    if (error === "compile") {
      assert.equal(check.valid, false, expression);
    } else if (error !== undefined) {
      assert.equal(check.valid, true, expression);
      await assert.rejects(async () => parseAdmissionCondition(expression)({}), undefined, expression);
    } else {
      assert.equal(check.valid, true, expression);
      assert.equal(display(await parseAdmissionCondition(expression)({})), value, expression);
    }
  }
});

test("string operations and sets work with dynamic request data", async () => {
  assert.equal(await parseAdmissionCondition('object.name.substring(1, 3)')({ object: { name: "a😀éz" } }), "😀é");
  assert.equal(await parseAdmissionCondition('sets.equivalent(object.a, object.b)')({ object: { a: [1n, 2n], b: [2n, 1n, 1n] } }), true);
  assert.equal(await parseAdmissionCondition('sets.contains(object.a, object.b)')({ object: { a: [1n], b: ["1"] } }), false);
  await assert.rejects(async () => parseAdmissionCondition('object.text.replace("", object.replacement)')({
    object: { text: "a".repeat(2000), replacement: "x".repeat(3000) },
  }));
});

test("CEL string formatting serializes protobuf durations canonically", async () => {
  const cases = [
    ['"%s".format([duration("1s")])', "1s"],
    ['"%s".format([duration("1.250000000s")])', "1.25s"],
    ['"%s".format([duration("-0.000000001s")])', "-0.000000001s"],
  ] as const;
  for (const [expression, expected] of cases) {
    assert.equal(await parseAdmissionCondition(expression)({}), expected, expression);
  }
});
