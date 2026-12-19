import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parseAdmissionCondition } from "../src/server/admission-cel.js";
import { compileRE2, findAllRE2 } from "../src/util/re2.js";

test("Kubernetes regex CEL matches upstream RE2 behavior", async () => {
  const fixture = JSON.parse(readFileSync(new URL("./fixtures/regex-v1.37.json", import.meta.url), "utf8")) as {
    cases: Array<{ expression: string; value?: string; error?: string }>;
  };
  for (const { expression, value, error } of fixture.cases) {
    if (error !== undefined) {
      await assert.rejects(async () => parseAdmissionCondition(expression)({}), undefined, expression);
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
});
