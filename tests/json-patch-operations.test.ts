import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../src/api/errors.js";
import { applyJsonPatch, mergePatch } from "../src/api/patch.js";

test("JSON Patch moves, copies and edits array entries without changing the input", () => {
  const original = { items: [{ name: "a" }, { name: "b" }, { name: "c" }], "a/b": { "~key": "value" } };
  const result = applyJsonPatch(original, [
    { op: "test", path: "/a~1b/~0key", value: "value" },
    { op: "move", from: "/items/0", path: "/items/2" },
    { op: "copy", from: "/items/0", path: "/items/-" },
    { op: "replace", path: "/items/3/name", value: "copy" },
    { op: "remove", path: "/items/1" },
    { op: "add", path: "/items/1", value: { name: "new" } },
  ]);
  assert.deepEqual(result, { items: [{ name: "b" }, { name: "new" }, { name: "a" }, { name: "copy" }],
    "a/b": { "~key": "value" } });
  assert.deepEqual(original.items, [{ name: "a" }, { name: "b" }, { name: "c" }]);
});

test("JSON Patch supports root replacement and reports operation errors", () => {
  assert.deepEqual(applyJsonPatch({ old: true }, [{ op: "replace", path: "", value: { next: true } }]), { next: true });
  assert.deepEqual(applyJsonPatch({ old: true }, [{ op: "copy", from: "", path: "/snapshot" }]),
    { old: true, snapshot: { old: true } });
  const badRequest = (error: unknown) => error instanceof ApiError && error.reason === "BadRequest";
  const conflict = (error: unknown) => error instanceof ApiError && error.reason === "Conflict";
  for (const patch of [null, [{}], [{ op: "add", path: "/a" }], [{ op: "move", path: "/a" }],
    [{ op: "remove", path: "" }], [{ op: "remove", path: "/list/1" }],
    [{ op: "replace", path: "/missing", value: 1 }], [{ op: "add", path: "/value/child", value: 1 }],
    [{ op: "other", path: "/a" }]]) {
    assert.throws(() => applyJsonPatch({ list: [1], value: 2 }, patch), badRequest);
  }
  assert.throws(() => applyJsonPatch({ value: 1 }, [{ op: "test", path: "/value", value: 2 }]), conflict);
});

test("merge patch removes nested values and replaces arrays and scalar roots", () => {
  const original = { config: { enabled: true, obsolete: "old" }, list: [1, 2] };
  assert.deepEqual(mergePatch(original, { config: { obsolete: null, count: 3 }, list: [4] }),
    { config: { enabled: true, count: 3 }, list: [4] });
  assert.deepEqual(original, { config: { enabled: true, obsolete: "old" }, list: [1, 2] });
  assert.equal(mergePatch(original, null), null);
  assert.deepEqual(mergePatch("old", { nested: { value: 1 } }), { nested: { value: 1 } });
});
