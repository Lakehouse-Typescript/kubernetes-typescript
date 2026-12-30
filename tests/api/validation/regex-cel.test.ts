import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parseAdmissionCondition } from "../../../src/server/admission-cel.js";
import { compileRE2, findAllRE2 } from "../../../src/util/re2.js";

test("Kubernetes regex CEL matches upstream RE2 behavior", async () => {
  const fixture = JSON.parse(readFileSync(new URL("../../fixtures/regex-v1.37.json", import.meta.url), "utf8")) as {
    cases: Array<{ expression: string; value?: string; error?: string }>;
  };
  for (const { expression, value, error } of fixture.cases) {
    if (error !== undefined) {
      await assert.rejects(async () => parseAdmissionCondition(expression)({}), () => true, expression);
    } else {
      assert.equal(String(await parseAdmissionCondition(expression)({})), value, expression);
    }
  }
});

test("regex matching handles nested expressions and expensive patterns", async () => {
  assert.equal(await parseAdmissionCondition('["abc", "abd"].all(x, x.matches("^ab"))')({}), true);
  assert.equal(await parseAdmissionCondition('value.matches("^(a+)+$")')({ value: "a".repeat(100_000) + "!" }), false);
  assert.throws(() => compileRE2("(?=a)"));
  assert.deepEqual(findAllRE2("😀aé😃b", "."), ["😀", "a", "é", "😃", "b"]);
  assert.throws(() => findAllRE2("a".repeat(4096), ""), /regular expression cost limit exceeded/);
});

test("regular expressions that are too large fail without breaking later ones", () => {
  const large = "^([\\p{L}]{0,500}[\\p{S}]{0,500})$";
  assert.equal(compileRE2("^before$").test("before"), true);
  const before = compileRE2("^kept$");
  assert.throws(() => compileRE2(large), /regular expression is too large/);
  assert.throws(() => compileRE2(large), /regular expression is too large/);
  assert.equal(before.test("kept"), true);
  assert.equal(compileRE2("^after$").test("after"), true);
});

test("a value that is too long for a regular expression does not affect other values", () => {
  const expression = compileRE2("^[a-z]+$");
  assert.equal(expression.test("a".repeat(1_000_000)), true);
  assert.throws(() => expression.test("a".repeat(12_000_000)), /value is too long for a regular expression/);
  assert.equal(expression.test("abc"), true);
  assert.equal(compileRE2("^[a-z]+$").test("ABC"), false);
});

test("RE2 frees expressions that it no longer needs", () => {
  // Without freeing them, these would exhaust the memory of the engine several times.
  for (let index = 0; index < 1200; index += 1) compileRE2(`^[a-z]{1,${index % 50 + 1}}-${index}$`);
  assert.equal(compileRE2("^[a-z]+-(\\d+)$").exec("item-42")?.[1], "42");
  assert.equal(compileRE2("b+", true).exec("abcabb", 2)?.index, 4);
});

test("RE2 compilation evicts old expressions after the cache limit", () => {
  for (let index = 0; index < 257; index += 1) {
    assert.equal(compileRE2(`^cache-${index}$`).test(`cache-${index}`), true);
  }
});
