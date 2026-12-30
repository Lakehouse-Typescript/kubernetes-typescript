import assert from "node:assert/strict";
import test from "node:test";
import { dropDisabledEmptyDirModes, validateEmptyDirModes } from "../../../src/api/empty-dir-mode.js";

test("emptyDir mode validation reports invalid values and accepts supported permissions", () => {
  const causes: Array<{ reason: string; message: string; field: string }> = [];
  validateEmptyDirModes({ volumes: [
    { name: "minimum", emptyDir: { mode: 0 } },
    { name: "maximum", emptyDir: { mode: 0o1777 } },
    { name: "string", emptyDir: { mode: "0755" } },
    { name: "fraction", emptyDir: { mode: 1.5 } },
    { name: "negative", emptyDir: { mode: -1 } },
    { name: "too-large", emptyDir: { mode: 0o2000 } },
    { name: "plain" },
  ] }, "spec", causes);

  assert.deepEqual(causes, [
    { reason: "FieldValueInvalid", message: "must be a number between 0 and 01777 (octal), both inclusive",
      field: "spec.volumes[2].emptyDir.mode" },
    { reason: "FieldValueInvalid", message: "must be a number between 0 and 01777 (octal), both inclusive",
      field: "spec.volumes[3].emptyDir.mode" },
    { reason: "FieldValueInvalid", message: "must be a number between 0 and 01777 (octal), both inclusive",
      field: "spec.volumes[4].emptyDir.mode" },
    { reason: "FieldValueInvalid", message: "must be a number between 0 and 01777 (octal), both inclusive",
      field: "spec.volumes[5].emptyDir.mode" },
  ]);
});

test("disabled emptyDir mode defaults are dropped while existing modes remain intact", () => {
  const previous = { apiVersion: "v1", kind: "Pod", metadata: { name: "app" }, spec: {
    containers: [{ name: "app" }], volumes: [{ name: "data", emptyDir: { mode: 0o700 } }],
  } };
  const updated = structuredClone(previous);
  updated.spec.volumes[0]!.emptyDir.mode = 0o755;
  dropDisabledEmptyDirModes(updated, previous);
  assert.equal(updated.spec.volumes[0]!.emptyDir.mode, 0o755);

  const created = structuredClone(previous);
  dropDisabledEmptyDirModes(created);
  assert.equal(Object.hasOwn(created.spec.volumes[0]!.emptyDir, "mode"), false);
});
