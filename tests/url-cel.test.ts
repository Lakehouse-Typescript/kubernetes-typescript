import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { parseAdmissionCondition } from "../src/server/admission-cel.js";

test("Kubernetes URL CEL matches upstream parsing and accessors", async () => {
  const fixture = JSON.parse(readFileSync(new URL("./fixtures/url-v1.37.json", import.meta.url), "utf8")) as {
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

test("URL equality preserves escaping and normalizes schemes and user information", async () => {
  for (const [expression, expected] of [
    ['url("http://x") == url("http://x?")', false],
    ['url("HTTP://X/a") == url("http://X/a")', true],
    ['url("http://x/%61") == url("http://x/a")', false],
    ['url("http://u%73er@x") == url("http://user@x")', true],
    ['url("http://x/a#%61") == url("http://x/a#a")', false],
    ['url("a:") == url("a://")', true],
    ['url("http:/") == url("http:///")', false],
  ] as const) assert.equal(await parseAdmissionCondition(expression)({}), expected, expression);
});
