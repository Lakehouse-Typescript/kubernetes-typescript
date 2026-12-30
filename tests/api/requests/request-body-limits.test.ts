import assert from "node:assert/strict";
import { request as httpRequest } from "node:http";
import test from "node:test";
import { decodeJson, decodeYaml, duplicateFields } from "../../../src/api/request-decoding.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { KubeApiServer } from "../../../src/server/kube-api-server.js";
import { copyPlainObject } from "../../../src/util/clone.js";
import { parseGoYaml, parseGoYamlConfiguration, parseGoYamlDocuments } from "../../../src/util/go-yaml.js";

const yaml = (text: string): unknown => parseGoYaml(text).value;

test("YAML has the values that the Go library of Kubernetes reads", () => {
  const scalars: Array<[string, unknown]> = [
    ["0644", 420], ["0o644", 420], ["-0644", -420], ["0x1F", 31], ["0X1f", 31], ["0b101", 5], ["1_000", 1000], ["08", 8], ["+1", 1], ["-1", -1],
    ["yes", true], ["No", false], ["ON", true], ["off", false], ["y", true], ["N", false], ["TRUE", true], ["nO", "nO"], ["~", null], ["Null", null], ["", null],
    ["1e3", 1000], [".5", 0.5], ["5.", 5], ["1e400", "1e400"], ["12:30", "12:30"], ["2001:db8::1", "2001:db8::1"], ["100m", "100m"], ["_1", "_1"], ["0x", "0x"],
    ["2026-12-23", "2026-12-23"], ["2026-12-23T10:00:00Z", "2026-12-23T10:00:00Z"], ["'0644'", "0644"], ['"yes"', "yes"], ["!!str 0644", "0644"],
    ['!!int "12"', 12], ["!!binary aGVsbG8=", "hello"], ["[a, 0644, yes]", ["a", 420, true]], ["=", "="],
  ];
  for (const [text, value] of scalars) assert.deepEqual(yaml("a: " + text), { a: value }, text);
  assert.deepEqual(yaml("a: &x {b: 1, d: 2}\nc:\n  <<: *x\n  b: 3"), { a: { b: 1, d: 2 }, c: { b: 3, d: 2 } });
  assert.deepEqual(yaml("c:\n  <<: [{a: 1}, {a: 2, b: 2}]\n  z: 1"), { c: { a: 1, b: 2, z: 1 } });
  assert.deepEqual(yaml("yes: a\n0644: b\n1.5: c"), { true: "a", 420: "b", 1.5: "c" });
  assert.deepEqual(yaml("a: 1\n---\nb: 2"), { a: 1 });
  assert.equal(yaml(""), null);
  assert.equal(yaml("# only"), null);
  for (const text of ["a: .inf", "a: [", "a: *missing", "a: 1\n b: 2", "? [a]\n: 2", "~: d", "a: @x"]) assert.throws(() => yaml(text), text);
});

test("repeated YAML keys have the line of their value, inner maps first", () => {
  const repeated = (text: string): string[] => parseGoYaml(text).duplicateKeys;
  assert.deepEqual(repeated("a: 1\nb:\n  c: 1\n  c: 2\n  d:\n    - e: 1\n      e: 2\na: 3"), [
    'line 4: key "c" already set in map', 'line 7: key "e" already set in map', 'line 8: key "a" already set in map',
  ]);
  assert.deepEqual(repeated("a:\n  b: 1\na:\n  c: 2"), ['line 4: key "a" already set in map']);
  assert.deepEqual(repeated("1: a\n1: b\nyes: 1\ntrue: 2"), ["line 2: key 1 already set in map", "line 4: key true already set in map"]);
  assert.deepEqual(repeated("a: 1\nb: {a: 1}\nc: [{a: 1}, {a: 2}]"), []);
});

test("configuration files and manifests are read like Go reads them, without repeated keys", () => {
  assert.deepEqual(parseGoYamlConfiguration("mode: 0644\nenabled: yes"), { mode: 420, enabled: true });
  assert.throws(() => parseGoYamlConfiguration("a: 1\na: 2"), /line 2: key "a" already set in map/);
  assert.deepEqual(parseGoYamlDocuments("# first\n---\na: 0400\ntext: |\n  ---\n  b\n--- # second\nb: off\n---\n"),
    [null, { a: 256, text: "---\nb\n" }, { b: false }, null]);
  assert.deepEqual(parseGoYamlDocuments('{"a": 1}'), [{ a: 1 }]);
  assert.throws(() => parseGoYamlDocuments("a: 1\n---\nb: ["));
});

test("repeated JSON fields are found where text looks like a field too", () => {
  const repeated = (text: string): string[] => duplicateFields(decodeJson(text, "Record"));
  assert.deepEqual(repeated('{"a":"x\\":y","b":{"c" : 1,"d":[{"e":1,"e":2}],"c":2}}'), ["b.d[0].e", "b.c"]);
  assert.deepEqual(repeated('{"a":"x\\":y","b":"\\"k\\": 1"}'), []);
  for (const key of ["file\\", "file\\\\", 'part":key', 'part\\":key']) {
    const name = JSON.stringify(key);
    const source = '{"data":{' + name + ' : "one", ' + name + '\t: "two"}}';
    assert.deepEqual(repeated(source), ["data." + key]);
    const yaml = decodeYaml(source, "Record");
    assert.equal(duplicateFields(yaml).length, 1);
    assert.deepEqual(yaml, { data: { [key]: "two" } });
  }
  assert.deepEqual(repeated('{"\\u0061":1,"a":2}'), ["a"]);
  assert.deepEqual(duplicateFields(decodeJson('{"a":1,"a":2}', "Ignore")), []);
  assert.deepEqual(duplicateFields(decodeYaml('{"a":1,\n"a":2}', "Record")), ['line 2: key "a" already set in map']);
  assert.deepEqual(decodeYaml('{"a":0644}', "Record"), { a: 420 });
});

test("hostile bodies are refused quickly", () => {
  const size = 1_000_000;
  for (const text of ["[".repeat(size), "[".repeat(size) + "]".repeat(size), '{"a":'.repeat(size), "- ".repeat(size), "? ".repeat(size), "{a: ".repeat(size)]) {
    for (const decode of [decodeJson, decodeYaml]) {
      const started = process.cpuUsage();
      for (const mode of ["Ignore", "Record"] as const) assert.throws(() => decode(text, mode));
      assert.ok(process.cpuUsage(started).user < 5_000_000, text.slice(0, 8) + " must not hold up other requests");
    }
  }
  const pairs = Array.from({ length: 1_000 }, (_, index) => `k${index}: ${index}`).join(", ");
  assert.equal(Object.keys((decodeYaml(`a: {${pairs}}`, "Record") as { a: object }).a).length, 1_000);
  assert.equal(Object.keys(decodeYaml(`{${pairs}}`, "Record") as object).length, 1_000, "a wide line is not a deep one");
  const nested = (depth: number): string => "[".repeat(depth) + "]".repeat(depth);
  assert.doesNotThrow(() => decodeJson(nested(256), "Record"));
  assert.throws(() => decodeJson(nested(258), "Ignore"), /nesting exceeds the limit/);
  const brackets = JSON.stringify({ text: "[".repeat(100_000) + '\\"[' });
  assert.deepEqual(decodeJson(brackets, "Record"), JSON.parse(brackets));
});

test("copies of decoded objects keep shared parts and special keys", () => {
  const shared = { value: 1 }, source: Record<string, unknown> = { first: shared, second: [shared], special: JSON.parse('{"__proto__":{"a":1}}') as unknown };
  source.self = source;
  const copy = copyPlainObject(source) as { first: object; second: object[]; self: unknown; special: object };
  assert.deepEqual(copy, source);
  assert.notEqual(copy.first, shared);
  assert.equal(copy.second[0], copy.first);
  assert.equal(copy.self, copy);
  assert.ok(Object.hasOwn(copy.special, "__proto__"));
  assert.deepEqual(copyPlainObject({ at: new Date(0) }), { at: new Date(0) });
  assert.throws(() => copyPlainObject({ fn: () => undefined }), { name: "DataCloneError" });
});

test("the server reports repeated YAML keys, reads octal modes and limits the size of a body", async () => {
  const server = new KubeApiServer({ host: "127.0.0.1", port: 0, bearerToken: "admin-token" });
  await server.listen();
  const { port } = (server as unknown as { server: { address(): { port: number } } }).server.address();
  const send = async (method: string, path: string, body: string, type: string) => {
    const response = await fetch(`http://127.0.0.1:${port}/api/v1/namespaces/default/${path}`,
      { method, headers: { authorization: "Bearer admin-token", "content-type": type }, body });
    return { status: response.status, warning: response.headers.get("warning"), body: await response.json() as KubernetesObject & { message: string } };
  };
  try {
    const pod = (name: string) => `apiVersion: v1\nkind: Pod\nmetadata:\n  name: first\n  name: ${name}\nspec:\n  unknown1: x\n  containers:\n  - {name: app, image: nginx}\n` +
      "  volumes:\n  - name: keys\n    secret: {secretName: keys, defaultMode: 0600}\n";
    const warned = await send("POST", "pods", pod("yaml"), "application/yaml");
    assert.equal(warned.status, 201, warned.body.message);
    assert.match(warned.warning ?? "", /299 - "line 5: key \\"name\\" already set in map", 299 - "unknown field \\"spec\.unknown1\\""$/);
    assert.equal((warned.body.spec as { volumes: Array<{ secret?: { defaultMode: number } }> }).volumes[0]?.secret?.defaultMode, 0o600);
    const strict = await send("POST", "pods?fieldValidation=Strict", pod("strict"), "application/yaml");
    assert.equal(strict.status, 400);
    assert.match(strict.body.message, /^strict decoding error: yaml: unmarshal errors:\n {2}line 5: key "name" already set in map, unknown field "spec\.unknown1"/);
    assert.equal((await send("POST", "pods?fieldValidation=Ignore", pod("ignored"), "application/yaml")).warning, null);

    const map = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: applied\ndata:\n  a: one\n  a: two\n", apply = "application/apply-patch+yaml";
    for (const expected of [201, 200]) {
      const refused = await send("PATCH", "configmaps/applied?fieldManager=test&fieldValidation=Strict", map, apply);
      assert.equal(refused.status, 400);
      assert.equal(refused.body.message, 'error strict decoding patch: error converting YAML to JSON: yaml: unmarshal errors:\n  line 7: key "a" already set in map');
      const applied = await send("PATCH", "configmaps/applied?fieldManager=test", map, apply);
      assert.equal(applied.status, expected, applied.body.message);
      assert.equal(applied.warning, '299 - "line 7: key \\"a\\" already set in map"');
      assert.deepEqual(applied.body.data, { a: "two" });
    }

    const large = JSON.stringify({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "large" }, data: { a: "x".repeat(3 * 1024 * 1024) } });
    const declared = await send("POST", "configmaps", large, "application/json");
    assert.deepEqual([declared.status, declared.body.message], [413, "Request entity too large: limit is 3145728"]);
    const chunked = await new Promise<number | undefined>((resolve, reject) => {
      const request = httpRequest({ port, host: "127.0.0.1", method: "POST", path: "/api/v1/namespaces/default/configmaps",
        headers: { authorization: "Bearer admin-token", "content-type": "application/json", "transfer-encoding": "chunked" } },
      (response) => { response.resume(); resolve(response.statusCode); });
      request.on("error", reject);
      request.end(large);
    });
    assert.equal(chunked, 413);
  } finally { await server.close(); }
});
