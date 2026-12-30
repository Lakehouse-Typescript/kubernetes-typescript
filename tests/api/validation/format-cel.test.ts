import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parseAdmissionCondition } from "../../../src/server/admission-cel.js";

test("Kubernetes format CEL matches upstream validation messages", async () => {
  const fixture = JSON.parse(readFileSync(new URL("../../fixtures/format-v1.37.json", import.meta.url), "utf8")) as {
    cases: Array<{ expression: string; value: string }>;
  };
  for (const { expression, value } of fixture.cases) {
    assert.equal(String(await parseAdmissionCondition(expression)({})), value, expression);
  }
});

test("named formats expose optional validation results", async () => {
  assert.equal(await parseAdmissionCondition('format.named("dns1123Label").value().validate("valid-name").hasValue()')({}), false);
  assert.equal(await parseAdmissionCondition('format.named("dns1123Label").value().validate("Bad Name").hasValue()')({}), true);
  assert.equal(await parseAdmissionCondition('format.named("unknown").orValue(format.dns1123Label()) == format.dns1123Label()')({}), true);
});
