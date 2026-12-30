import assert from "node:assert/strict";
import test from "node:test";
import type { StatusCause } from "../../../src/api/types.js";
import { labelSelectorMatches, validateLabelSelector } from "../../../src/api/label-selector-validation.js";

function validate(value: unknown, allowInvalidValues = false): StatusCause[] {
  const causes: StatusCause[] = [];
  validateLabelSelector(value, "selector", causes, allowInvalidValues);
  return causes;
}

test("label selectors require an object and validate match-label keys and values", () => {
  assert.deepEqual(validate(null).map((cause) => cause.field), ["selector"]);
  assert.deepEqual(validate({ matchLabels: [], matchExpressions: "invalid" }), []);
  const causes = validate({ matchLabels: {
    "example.com/valid_key": "valid-value",
    empty: "",
    "bad key": "invalid value!",
    "trailing-": 5,
    ["x".repeat(64)]: "a",
  } });
  assert.equal(causes.filter((cause) => cause.field === "selector.matchLabels").length, 5);
  assert.ok(validate({ matchLabels: { valid: "not valid!" } }, true).length === 0);
});

test("label selector expressions validate keys, operators, required values, and value shapes", () => {
  const causes = validate({ matchExpressions: [
    null,
    { key: "example.com/zone", operator: "In", values: ["west", "east"] },
    { key: "team", operator: "NotIn", values: ["" ] },
    { key: "team", operator: "In", values: [] },
    { key: "team", operator: "NotIn", values: "invalid" },
    { key: "team", operator: "Exists", values: [] },
    { key: "team", operator: "DoesNotExist", values: ["present"] },
    { key: "bad key", operator: "Unknown", values: ["!invalid", 1, "x".repeat(64)] },
  ] });
  const fields = causes.map((cause) => cause.field);
  assert.ok(fields.includes("selector.matchExpressions[0].key"));
  assert.ok(fields.includes("selector.matchExpressions[0].operator"));
  assert.ok(fields.includes("selector.matchExpressions[3].values"));
  assert.ok(fields.includes("selector.matchExpressions[4].values"));
  assert.ok(fields.includes("selector.matchExpressions[6].values"));
  assert.ok(fields.includes("selector.matchExpressions[7].key"));
  assert.ok(fields.includes("selector.matchExpressions[7].operator"));
  assert.ok(fields.includes("selector.matchExpressions[7].values[0]"));
  assert.ok(fields.includes("selector.matchExpressions[7].values[1]"));
  assert.ok(fields.includes("selector.matchExpressions[7].values[2]"));
  assert.equal(causes.find((cause) => cause.field === "selector.matchExpressions[3].values")?.reason, "FieldValueRequired");
  assert.equal(causes.find((cause) => cause.field === "selector.matchExpressions[6].values")?.reason, "FieldValueForbidden");
});

test("allowInvalidValues skips value checks but retains selector structure validation", () => {
  const causes = validate({
    matchLabels: { "invalid key": "invalid value!" },
    matchExpressions: [{ key: "bad key", operator: "In", values: ["invalid value!", 3] }],
  }, true);
  assert.deepEqual(causes.map((cause) => cause.field), [
    "selector.matchLabels", "selector.matchExpressions[0].key",
  ]);
});

test("selector expressions distinguish absent labels from empty values and inherited methods", () => {
  for (const key of ["constructor", "toString", "hasOwnProperty"]) {
    const inherited = {};
    const matches = (operator: string, labels: Record<string, string>) =>
      labelSelectorMatches({ matchExpressions: [{ key, operator, values: ["", "green"] }] }, labels);
    for (const operator of ["In", "Exists", "NotIn", "DoesNotExist"]) {
      const wantsPresent = operator === "In" || operator === "Exists";
      assert.equal(matches(operator, inherited), !wantsPresent, key + " " + operator);
      assert.equal(matches(operator, { [key]: "" }), wantsPresent, key + " " + operator);
    }
    assert.equal(labelSelectorMatches({ matchLabels: { [key]: "green" } }, inherited), false);
    assert.equal(labelSelectorMatches({ matchLabels: { [key]: "green" } }, { [key]: "green" }), true);
  }
});
