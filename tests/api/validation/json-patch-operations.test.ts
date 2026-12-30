import assert from "node:assert/strict";
import test from "node:test";
import { ApiError } from "../../../src/api/errors.js";
import { applyJsonPatch, mergePatch } from "../../../src/api/patch.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";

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
  const rejected = (reason: string, code: number) => (error: unknown) =>
    error instanceof ApiError && error.reason === reason && error.code === code;
  for (const patch of [null, { op: "add", path: "/a", value: 1 }, [1], [null], [[]]]) {
    assert.throws(() => applyJsonPatch({ list: [1], value: 2 }, patch), rejected("BadRequest", 400));
  }
  for (const patch of [[{}], [{ op: "add", path: "/a" }], [{ op: "move", path: "/a" }],
    [{ op: "remove", path: "" }], [{ op: "remove", path: "/list/1" }],
    [{ op: "replace", path: "/missing", value: 1 }], [{ op: "add", path: "/value/child", value: 1 }],
    [{ op: "other", path: "/a" }], [{ op: "test", path: "/value", value: 3 }]]) {
    assert.throws(() => applyJsonPatch({ list: [1], value: 2 }, patch), rejected("Invalid", 422));
  }
  const tooMany = Array.from({ length: 10_001 }, () => ({ op: "test", path: "/value", value: 2 }));
  assert.throws(() => applyJsonPatch({ value: 2 }, tooMany), rejected("RequestEntityTooLarge", 413));
  assert.deepEqual(applyJsonPatch({ value: 2 }, tooMany.slice(1)), { value: 2 });
});

test("the API server rejects unappliable JSON Patches as invalid without changing the object", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "test" });
  await server.listen();
  const port = (server as unknown as { server: { address(): { port: number } } }).server.address().port;
  const item = `http://127.0.0.1:${port}/api/v1/namespaces/default/configmaps/settings`;
  const send = (url: string, method: string, body: unknown, contentType = "application/json") => fetch(url, {
    method, headers: { authorization: "Bearer test", "content-type": contentType }, body: JSON.stringify(body) });
  try {
    const created = await send(item.slice(0, item.lastIndexOf("/")), "POST",
      { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "settings" }, data: { mode: "a" } });
    assert.equal(created.status, 201, await created.clone().text());
    for (const [patch, code] of [
      [[{ op: "test", path: "/data/mode", value: "b" }, { op: "replace", path: "/data/mode", value: "c" }], 422],
      [[{ op: "remove", path: "/data/missing" }], 422],
      [{ op: "replace" }, 400],
    ] as const) {
      const response = await send(item, "PATCH", patch, "application/json-patch+json");
      const status = await response.json() as { reason: string; code: number };
      assert.equal(response.status, code);
      assert.equal(status.reason, code === 422 ? "Invalid" : "BadRequest");
    }
    const unchanged = await (await fetch(item, { headers: { authorization: "Bearer test" } })).json() as { data: unknown };
    assert.deepEqual(unchanged.data, { mode: "a" });
  } finally { await server.close(); }
});

test("merge patch removes nested values and replaces arrays and scalar roots", () => {
  const original = { config: { enabled: true, obsolete: "old" }, list: [1, 2] };
  assert.deepEqual(mergePatch(original, { config: { obsolete: null, count: 3 }, list: [4] }),
    { config: { enabled: true, count: 3 }, list: [4] });
  assert.deepEqual(original, { config: { enabled: true, obsolete: "old" }, list: [1, 2] });
  assert.equal(mergePatch(original, null), null);
  assert.deepEqual(mergePatch("old", { nested: { value: 1 } }), { nested: { value: 1 } });
});
