import assert from "node:assert/strict";
import test from "node:test";
import { parseKubernetesExpression } from "../../src/server/kubernetes-cel-expression.js";
import { kubernetesCELEnvironment } from "../../src/server/kubernetes-cel-environment.js";

const environment = kubernetesCELEnvironment();
const run = (expression: string, context: Record<string, unknown> = {}): unknown => parseKubernetesExpression(environment, expression)(context);

function assertTrue(expressions: string[], context: Record<string, unknown> = {}): void {
  for (const expression of expressions) assert.equal(run(expression, context), true, expression);
}

test("CEL lists and maps can have optional elements", () => {
  assertTrue([
    "[?optional.none(), 'a', ? optional.of('b')] == ['a', 'b']",
    "{?'a': optional.none(), ?'b': optional.of([?optional.of(1)]), 'c': 2} == {'b': [1], 'c': 2}",
    "[?true ? optional.of(1) : optional.none(), 2] == [1, 2]",
    "[(1), ?(optional.of(2)),] == [1, 2]",
    "['[?', ?optional.of('{?')].size() == 2",
    "[?x.?a, ?x.?b] == [1]",
    "[{?'a': x.?a}, {?'b': x.?b}] == [{'a': 1}, {}]",
  ], { x: { a: 1n } });
  assert.throws(() => run("[?1]"), /optional value, got 'int'/);
  assert.throws(() => run("[?x]", { x: 1n }), /must have an optional value/);
  for (const expression of ["{'a': ?optional.of(1)}", "size(?x)", "[size(1, ?x), 2]", "[?]", "?x", `[${"?x,".repeat(300)}]`]) {
    assert.throws(() => run(expression), expression);
  }
});

test("CEL optional elements wait for asynchronous values", async () => {
  const asynchronous = kubernetesCELEnvironment();
  asynchronous.registerFunction("later(int): optional<int>", async (value: bigint) =>
    parseKubernetesExpression(environment, value > 0n ? "optional.of(value)" : "optional.none()")({ value }) as Promise<unknown>);
  assert.deepEqual(await parseKubernetesExpression(asynchronous, "[?later(1), ?later(0)]")({}), [1n]);
  assert.deepEqual(await parseKubernetesExpression(asynchronous, "{?'a': later(1), ?'b': later(0)}")({}), { a: 1n });
});

test("CEL macros with one and two variables", () => {
  assertTrue([
    "[1, 2, 3].existsOne(x, x > 2)", "![1, 2, 3].existsOne(x, x > 1)", "{'a': 1}.existsOne(key, key == 'a')",
    "[1, 2].all(i, v, v == i + 1)", "[1, 2].exists(i, v, i == 1 && v == 2)", "{'a': 1}.exists(k, v, k == 'a' && v == 1)",
    "[1, 2].exists_one(i, v, v > 1)", "[1, 2].existsOne(i, v, v > 1)", "![1, 2].all(i, v, v == 1)",
    "[3, 4].transformList(i, v, v * i) == [0, 4]", "[3, 4].transformList(i, v, i > 0, v) == [4]",
    "{'a': 1, 'b': 2}.transformMap(k, v, v + 1) == {'a': 2, 'b': 3}", "{'a': 1, 'b': 2}.transformMap(k, v, v > 1, k) == {'b': 'b'}",
    "{'a': 'x'}.transformMapEntry(k, v, {v: k}) == {'x': 'a'}", "['a'].transformMapEntry(i, v, i > 0, {v: i}) == {}",
    "[3, 1, 2].sortBy(x, -x) == [3, 2, 1]", "[{'n': 'b'}, {'n': 'a'}].sortBy(x, x.n)[0].n == 'a'",
    "optional.of(1).optMap(x, x + 1) == optional.of(2)", "optional.none().optMap(x, x) == optional.none()",
    "optional.of(1).optFlatMap(x, optional.of(x + 1)).value() == 2",
    // An error does not matter when another element decides the result.
    "[0, 1].exists(i, v, 1 / v == 1)", "![0, 2].all(i, v, 1 / v == 1)",
  ]);
  for (const expression of ["[1].existsOne(x, x)", "1.existsOne(x, true)", "[1].existsOne(1, true)", "[1].all(x, x, true)", "[1].all(1, x, true)",
    "1.all(x, y, true)", "[1].all(x, y, 1)", "[{}].sortBy(x, x)", "1.sortBy(x, x)", "1.optMap(x, x)", "optional.of(1).optFlatMap(x, x)",
    "['a', 'a'].transformMapEntry(i, v, {v: i})", "[0].all(i, v, 1 / v == 1)", "[1, 'a'].sortBy(x, x)"]) {
    assert.throws(() => run(expression), expression);
  }
  for (const expression of ["x.all(i, v, true)", "x.existsOne(v, true)", "x.sortBy(v, v)", "x.optMap(v, v)"]) {
    assert.throws(() => run(expression, { x: 1n }), expression);
  }
});

test("CEL has() accepts a field of any expression", () => {
  const context = { self: { items: [{ name: "a" }], map: { key: { value: 1n } } } };
  assertTrue(["has(self.items[0].name)", "!has(self.items[0].other)", "has(self.map['key'].value)", "has({'a': 1}.a)", "!has(self.missing)",
    "self.items.all(item, has(item.name))", "has(self.?map.key)"], context);
  assert.throws(() => run("has(self.items[0])", context));
  assert.throws(() => run("has(self.items[5].name)", context));
});

test("CEL compares values of any type", () => {
  const context = { a: { x: [1n, { y: 2 }] }, b: { x: [1, { y: 2n }] }, u: "text" };
  assertTrue(["a == b", "!(a != b)", "a != u", "u != a.x", "a.x in [b.x]", "!(u in [a, b])", "[1, 'a'] == [1.0, 'a']", "[1] != [1, 2]",
    "optional.of(a) == optional.of(b)", "optional.of(1) != optional.none()", "optional.none() == optional.none()", "b'ab' == b'ab'", "b'a' != b'b'",
    "timestamp('2024-01-01T00:00:00Z') == timestamp('2024-01-01T01:00:00+01:00')", "duration('60s') == duration('1m')",
    "quantity('1k') == quantity('1000')", "[quantity('1k')] == [quantity('1000')]", "{'a': 1} != {'b': 1}", "uint(1) == 1u"], context);
});

test("CEL optional.ofNonZeroValue() treats empty values as absent", () => {
  assertTrue(["0", "0u", "0.0", "''", "false", "null", "b''", "[]", "{}", "duration('0s')", "timestamp('0001-01-01T00:00:00Z')"]
    .map((value) => `!optional.ofNonZeroValue(${value}).hasValue()`));
  assertTrue(["1", "1u", "0.5", "'a'", "true", "b'a'", "[0]", "{'a': 0}", "duration('1ns')", "timestamp('1970-01-01T00:00:00Z')"]
    .map((value) => `optional.ofNonZeroValue(${value}).hasValue()`));
});

test("CEL times use Go's syntax", () => {
  assertTrue([
    "string(duration('1h30m')) == '5400s'", "string(duration('-1.5s')) == '-1.5s'", "string(duration('1ns')) == '0.000000001s'",
    "duration('0') == duration(0)", "duration(duration('1m')) == duration('60s')", "duration('1.5h') == duration('90m')",
    "string(timestamp('2024-01-02T03:04:05Z')) == '2024-01-02T03:04:05Z'", "string(timestamp('2024-01-02T03:04:05.120Z')) == '2024-01-02T03:04:05.12Z'",
    "timestamp('2024-01-02T23:30:00Z').getHours('01:00') == 0", "timestamp('2024-01-02T23:30:00Z').getDate('+01:00') == 3",
    "timestamp('2024-01-02T03:30:00Z').getHours('-8:30') == 19", "timestamp('2024-07-02T03:30:00Z').getHours('Europe/Berlin') == 5",
    "timestamp('2024-01-02T03:30:00Z').getHours('') == 3", "timestamp('2024-01-02T03:30:00Z').getFullYear() == 2024",
  ]);
});

test("CEL rejects literals that can never work when it parses them", () => {
  for (const [expression, message] of [["duration('1 day')", /invalid duration argument/], ["timestamp('yesterday')", /invalid timestamp argument/],
    ["'a'.matches('(')", /invalid matches argument/]] as const) {
    const checked = parseKubernetesExpression(environment, `x || ${expression} == null`).check();
    assert.equal(checked.valid, false, expression);
    assert.match(checked.error?.message ?? "", message);
  }
  assert.equal(parseKubernetesExpression(environment, "duration('1h') < duration(x)").check().valid, true);
});

test("CEL type names can be compared", () => {
  assertTrue(["type(ip('1.2.3.4')) == net.IP", "type(cidr('1.2.3.0/24')) == net.CIDR", "type(quantity('1')) == kubernetes.Quantity",
    "type(url('http://a.b')) == kubernetes.URL", "type(semver('1.2.3')) == kubernetes.Semver"]);
});
