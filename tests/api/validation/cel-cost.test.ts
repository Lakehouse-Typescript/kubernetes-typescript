import assert from "node:assert/strict";
import test from "node:test";
import type { ResourceDefinition } from "../../../src/api/resources.js";
import { ApiError } from "../../../src/api/errors.js";
import type { KubernetesObject } from "../../../src/api/types.js";
import { evaluatePolicyExpression } from "../../../src/server/admission-cel.js";
import { validateCustomResourceCEL } from "../../../src/server/custom-resource-cel.js";
import { CelCostBudget, CelCostError, celCost, celCostBudget, shareCelBudget } from "../../../src/server/kubernetes-cel-cost.js";
import { kubernetesCELEnvironment } from "../../../src/server/kubernetes-cel-environment.js";
import { parseKubernetesExpression } from "../../../src/server/kubernetes-cel-expression.js";

const environment = kubernetesCELEnvironment();
const range = (size: number): bigint[] => Array.from({ length: size }, (_value, index) => BigInt(index));

const self = {
  i: 5n, j: 7n, b: true, s: "hello world", long: "abcdefghij".repeat(30), l: [1n, 2n, 3n, 4n, 5n], lu: [3n, 1n, 2n, 3n],
  m: { a: 1n, b: 2n, c: 3n }, o: { x: { y: { z: 1n } }, name: "n" }, n: [[1n, 2n], [3n], [4n, 5n, 6n]],
  items: [{ name: "a", v: 1n }, { name: "b", v: 2n }, { name: "c", v: 3n }], q: "100Mi", cidr: "10.0.0.0/8",
};

/** What the CEL library of the API server v0.37.2 reports for these expressions and values. */
const upstreamCosts: Array<[string, number]> = [
  ["self.i == 5", 3],
  ["self.i + self.j == 12", 6],
  ["self.b ? self.i : self.j", 3],
  ["self.i in [1, 2, 5]", 2],
  ["self.i in self.l", 5],
  ["self.s == \"hello world\"", 4],
  ["self.s.contains(\"lo w\")", 4],
  ["self.long.contains(\"jabcdefghijabcdefgh\")", 62],
  ["self.long.matches(\"^([a-j]+)$\")", 95],
  ["has(self.o.x.y.z)", 4],
  ["self.items[0].name == \"a\"", 5],
  ["self.l.all(x, x > 0)", 28],
  ["self.l.exists(x, x > 100)", 33],
  ["self.l.exists_one(x, x == 5)", 16],
  ["self.l.map(x, x * 2) == [2,4,6,8,10]", 74],
  ["self.l.filter(x, x > 2) == [3,4,5]", 53],
  ["self.items.all(a, self.items.filter(b, a.name == b.name).size() == 1)", 111],
  ["self.l.all(i, v, v > 0)", 28],
  ["self.l.transformList(i, v, v > 2, v * 2) == [6,8,10]", 56],
  ["self.m.transformMap(k, v, v * 2) == {\"a\":2,\"b\":4,\"c\":6}", 19],
  ["self.items.sortBy(x, x.name).size() == 3", 50],
  ["self.lu.distinct() == [3,1,2]", 46],
  ["self.n.flatten(2) == [1,2,3,4,5,6]", 20],
  ["self.l.sum() == 15", 8],
  ["self.s.replace(\"l\", \"L\") == \"heLLo worLd\"", 7],
  ["self.items.map(a, a.name).join(\",\") == \"a,b,c\"", 47],
  ["quantity(self.q).add(quantity(\"1\")).isGreaterThan(quantity(\"1Mi\"))", 7],
  ["cidr(self.cidr).containsCIDR(\"10.1.0.0/16\")", 8],
  ["sets.equivalent(self.l, [1,2])", 23],
  ["!format.dns1123Label().validate(self.s).hasValue()", 21],
  ["duration(\"1h\") < duration(\"2h\")", 1],
  ["self.?missing.orValue(3) == 3", 2],
  ["self.?i.optMap(x, x + 1).orValue(0) == 6", 10],
  ["self.l.map(x, self.l.map(y, x * y)).size() == 5", 455],
];

test("CEL expressions cost what they cost upstream", () => {
  for (const [expression, cost] of upstreamCosts) {
    assert.equal(celCost(parseKubernetesExpression(environment, expression), { self }), cost, expression);
  }
});

function assertCancelled(run: () => unknown, message: RegExp = /operation cancelled: actual cost limit exceeded/): void {
  const started = process.cpuUsage();
  assert.throws(run, (error: unknown) => error instanceof CelCostError && message.test(error.message));
  assert.ok(process.cpuUsage(started).user < 20_000_000, "the limit must take effect in time");
}

test("an expression stops once it costs too much, even where operators hide errors", () => {
  const numbers = { self: { l: range(400), s: "x".repeat(100_000) } };
  for (const expression of [
    "self.l.all(a, self.l.all(b, self.l.all(c, self.l.all(d, a + b + c + d >= 0))))",
    "self.l.all(a, self.l.all(b, self.l.all(c, a + b + c >= 0))) || true",
    "self.l.exists(a, self.l.exists(b, self.l.exists(c, a.missing == b && c > 0) || false)) || true",
    "self.l.all(i, a, self.l.all(j, b, self.l.all(k, c, a + b + c >= 0) || true) || true) || true",
    "self.l.filter(a, self.l.filter(b, self.l.filter(c, false).size() > 0).size() > 0).size() == 0",
    "self.l.all(a, self.l.all(b, self.s.replace('x', 'yy').size() > 0))",
    "lists.range(1000).distinct().size() == 1000",
  ]) assertCancelled(() => parseKubernetesExpression(environment, expression)(numbers));
});

test("an asynchronous expression has the same limit, and does not charge others that run in between", async () => {
  const asynchronous = kubernetesCELEnvironment();
  asynchronous.registerFunction("later(int): int", (value: bigint) => Promise.resolve(value));
  const parse = (expression: string) => parseKubernetesExpression(asynchronous, expression);
  const budgets = [new CelCostBudget(celCostBudget), new CelCostBudget(celCostBudget)];
  const results = await Promise.allSettled([
    parse("self.l.all(a, self.l.all(b, self.l.all(c, a + b + c + later(0) >= 0)))")(shareCelBudget({ self: { l: range(100) } }, budgets[0]!)) as Promise<unknown>,
    parse("self.l.all(a, later(a) >= 0)")(shareCelBudget({ self: { l: range(10) } }, budgets[1]!)) as Promise<unknown>,
  ]);
  assert.ok(results[0]!.status === "rejected" && results[0]!.reason instanceof CelCostError);
  assert.deepEqual(results[1], { status: "fulfilled", value: true });
  assert.ok(celCostBudget - budgets[1]!.remaining < 100);
});

test("quantifiers inside of each other can wait for values", async () => {
  const asynchronous = kubernetesCELEnvironment();
  asynchronous.registerFunction("later(int): int", (value: bigint) => Promise.resolve(value));
  for (const [expression, expected] of [
    ["[1, 2, 3].all(a, [1, 2].all(b, later(a) + b > 0))", true], ["[1, 2, 3].all(a, [1, 2].all(b, later(a) + b < 5))", false],
    ["[1, 2, 3].exists(a, [1, 2].exists(b, later(a) + b == 5))", true], ["[1, 2, 3].exists(a, [1, 2].exists(b, later(a) + b == 6))", false],
    ["[[1], [], []].all(a, a.all(b, later(b) > 0))", true], ["[[1], [], []].exists(a, a.exists(b, later(b) > 1))", false],
  ] as const) assert.equal(await parseKubernetesExpression(asynchronous, expression)({}), expected, expression);
});

test("expressions that share a budget stop once it is spent", () => {
  const budget = new CelCostBudget(3_000), context = shareCelBudget({ object: { l: range(300).map(Number) } }, budget);
  assert.equal(evaluatePolicyExpression("object.l.all(x, x >= 0)", context), true);
  assert.equal(budget.remaining, 3_000 - 1_503);
  assertCancelled(() => evaluatePolicyExpression("object.l.all(x, x >= 0) && object.l.all(x, x >= 0)", context), /running out of cost budget/);
  assertCancelled(() => evaluatePolicyExpression("true", context), /running out of cost budget/);
});

test("the rules of a custom resource share a budget and end with its first excess", () => {
  const list = { type: "array", items: { type: "integer" } };
  const definition = (rules: string[]): ResourceDefinition => ({ kind: "Widget", customResourceDefinition: {}, openApiSchema: {
    type: "object", properties: { spec: { type: "object", properties: { l: list }, "x-kubernetes-validations": rules.map((rule) => ({ rule })) } },
  } }) as unknown as ResourceDefinition;
  const widget = { apiVersion: "example.com/v1", kind: "Widget", metadata: { name: "w" }, spec: { l: range(100).map(Number) } } as KubernetesObject;
  const messages = (rules: string[], budget?: CelCostBudget): string[] => {
    try { validateCustomResourceCEL(definition(rules), widget, undefined, budget); return []; } catch (error) {
      assert.ok(error instanceof ApiError);
      return ((error.details as { causes: Array<{ message: string }> }).causes).map((cause) => cause.message);
    }
  };
  const expensive = "self.l.all(a, self.l.all(b, self.l.all(c, self.l.all(d, a + b + c + d >= 0))))";
  assert.deepEqual(messages([expensive, "false"]), [
    `'operation cancelled: actual cost limit exceeded': no further validation rules will be run due to call cost exceeds limit for rule: ${expensive}`,
  ]);
  assert.deepEqual(messages(["self.l.all(x, x >= 0)", "self.l.all(x, x < 1000)", "false"], new CelCostBudget(600)), [
    "validation failed due to running out of cost budget, no further validation rules will be run",
  ]);
  assert.deepEqual(messages(["self.l.all(x, x >= 0)"]), []);
});

test("sets, map lists and sorting treat values like upstream", () => {
  const run = (expression: string): unknown => parseKubernetesExpression(environment, expression)({ self: { ...self, z: ["\ud83d\ude00", "\uffee", "a"] } });
  for (const expression of [
    "[quantity('1'), quantity('2')].indexOf(quantity('2')) == 1", "sets.contains([quantity('1')], [quantity('1')])", "[1, 'a', 2.0].includes(2)",
    "sets.contains([1, 'a'], ['a'])", "!sets.intersects(self.l, self.z)", "self.z.sort() == ['a', '\uffee', '\ud83d\ude00']",
    "'  a b\\t '.trim() == 'a b'", "'a\ud83d\ude00b'.size() == 3", "'a\ud83d\ude00b'.substring(1, 2) == '\ud83d\ude00'", "'a\ud83d\ude00b'.indexOf('b') == 2",
    "'abcabc'.lastIndexOf('c', 4) == 2", "'abc'.indexOf('', 2) == 2", "'abc'.substring(1, 2) == 'b'",
  ]) assert.equal(run(expression), true, expression);
});
