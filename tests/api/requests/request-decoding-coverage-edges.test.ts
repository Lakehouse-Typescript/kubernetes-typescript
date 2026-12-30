import assert from "node:assert/strict";
import test from "node:test";
import { duplicateFields, recordJsonDuplicates } from "../../../src/api/request-decoding.js";

test("JSON duplicate tracking reports nested paths and leaves unrelated values empty", () => {
  const source = ' {\n  "name" : "first", "name" : "second",\n  "spec" : { "labels" : { "team" : "one", "team" : "two" } }\n} ';
  const value = JSON.parse(source) as Record<string, unknown>;
  recordJsonDuplicates(source, value);
  assert.deepEqual(duplicateFields(value), ["name", "spec.labels.team"]);
  assert.deepEqual(duplicateFields({}), []);
  assert.deepEqual(duplicateFields(null), []);
  assert.deepEqual(duplicateFields(undefined), []);
  recordJsonDuplicates("null", null);
  recordJsonDuplicates("false", false);
});

test("JSON duplicate tracking rejects bodies nested beyond its scan limit", () => {
  let value: unknown = 0;
  for (let depth = 0; depth < 257; depth += 1) value = [value];
  const source = "[".repeat(257) + "0" + "]".repeat(257);
  assert.throws(() => recordJsonDuplicates(source, value), /request body nesting exceeds the limit/);
});
