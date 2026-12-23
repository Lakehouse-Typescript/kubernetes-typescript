import { Optional, type ASTNode, type ParseResult } from "@marcbachmann/cel-js";

/** The most that a single expression can cost. These limits and the costs below are those of the API server. */
export const celExpressionCostLimit = 1_000_000;
/** The most that all expressions of a policy can cost for a request, and all rules of a custom resource for an object. */
export const celCostBudget = 10_000_000;
export const celMatchConditionCostBudget = 2_500_000;

const listCreation = 10;
const mapCreation = 30;
const structCreation = 40;
const authorizationCheck = 350_000;
/**
 * Work that upstream does not charge for, because the time limit of a request ends it there. It is counted apart from the
 * cost, and with the same limits, so that it only matters for expressions that do little else. A unit is about a microsecond.
 */
const work = { element: 1, visit: 0.1, text: 0.01, list: 0.03, hiddenError: 100 };

/** How long upstream takes the regular expressions behind the named formats to be. */
const formatPatternSizes: Record<string, number> = {
  dns1123Label: 30, dns1123LabelPrefix: 30, dns1035Label: 30, dns1035LabelPrefix: 30, dns1123Subdomain: 60, dns1123SubdomainPrefix: 60,
  qualifiedName: 60, labelValue: 40, uri: 1103, uuid: 70, byte: 84, date: 71, datetime: 71,
};

const budgetKey = Symbol("CEL cost budget");
const trackerKey = Symbol("CEL cost tracker");

type Context = Record<string | symbol, unknown>;

/** @internal Reports that evaluating expressions was stopped because it became too expensive. */
export class CelCostError extends Error {
  /** With an exhausted budget, no other expression that shares it can run. */
  constructor(readonly budgetExhausted: boolean) {
    super(budgetExhausted ? "validation failed due to running out of cost budget, no further validation rules will be run"
      : "operation cancelled: actual cost limit exceeded");
  }
}

/** What a group of expressions can still cost together. */
export class CelCostBudget {
  constructor(public remaining: number) {}
}

/** Lets all expressions that are evaluated with a context share a budget. */
export function shareCelBudget<T extends object>(context: T, budget: CelCostBudget): T {
  return Object.assign(context, { [budgetKey]: budget });
}

class CostTracker {
  private cost = 0;
  private work = 0;
  private readonly limit: number;
  private failure: CelCostError | undefined;

  constructor(private readonly budget: CelCostBudget | undefined, readonly typed: boolean) {
    if (budget !== undefined && budget.remaining <= 0) throw new CelCostError(true);
    this.limit = Math.min(celExpressionCostLimit, budget?.remaining ?? celExpressionCostLimit);
  }

  charge(cost: number, extraWork = 0): void {
    this.cost += cost;
    this.work += extraWork;
    if (this.cost > this.limit || this.work > this.limit) throw this.failure ??= new CelCostError(this.limit < celExpressionCostLimit);
  }

  /** Operators such as || can hide an error, so an exceeded limit is reported again once the evaluation ends. */
  settle(): void {
    if (this.budget !== undefined) {
      this.budget.remaining -= Math.max(this.cost, Math.floor(this.work));
      if (this.budget.remaining < 0) this.failure = new CelCostError(true);
    }
    if (this.failure !== undefined) throw this.failure;
  }
}

interface Scope {
  getValue(key: unknown): unknown;
}

interface Evaluator {
  run(node: ASTNode, scope: Scope): unknown;
}

type Evaluate = (evaluator: Evaluator, node: MeteredNode, scope: Scope) => unknown;

interface MeteredNode {
  op: string;
  args: unknown;
  evaluate: Evaluate;
  handle: (...values: unknown[]) => unknown;
  checkedType?: { kind: string };
  meta: {
    evaluate: Evaluate;
    alternate?: MeteredNode;
    macro?: { evaluate: (evaluator: Evaluator, macro: unknown, scope: Scope) => unknown; macroHasProps?: unknown[] };
  };
}

/** The evaluation that runs now. Once it waits for a promise, only its scope tells which one it is. */
let current: CostTracker | undefined;

function trackerOf(scope: object): CostTracker | undefined {
  return current ?? (scope as Scope).getValue(trackerKey) as CostTracker | undefined;
}

/** Charges the evaluation that a scope belongs to. */
export function chargeCel(scope: object, cost: number, extraWork = 0): void {
  trackerOf(scope)?.charge(cost, extraWork);
}

/** Charges for an error that another operand or element can hide, which takes far longer to report than a result. */
export function chargeCelError(scope: object): void {
  chargeCel(scope, 0, work.hiddenError);
}

/** Charges for sorting by keys. As with other overloaded functions, it costs the least if the types are unknown. */
export function chargeCelSort(scope: object, keys: unknown[], typed: boolean): void {
  const tracker = trackerOf(scope);
  tracker?.charge(celMacroCosts.sortBy.once + keys.length * celMacroCosts.sortBy.match + (typed || tracker.typed ? selfComparison(keys) - 1 : 0));
}

let visits = 0;

/** Counts what an operation on nested values looks at, which the size of the outermost value does not tell. */
export function countCelVisits(count: number): void {
  visits += count;
}

function sizeOf(value: unknown): number {
  if (typeof value === "string" || Array.isArray(value) || value instanceof Uint8Array) return value.length;
  if (value instanceof Map) return value.size;
  if (typeof value !== "object" || value === null) return 1;
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === null || prototype === Object.prototype ? Object.keys(value).length : 1;
}

/** The work of reading or creating a value, as far as its size is known without visiting it. */
function valueWork(value: unknown): number {
  if (typeof value === "string" || value instanceof Uint8Array) return value.length * work.text;
  return Array.isArray(value) ? value.length * work.list : 0;
}

function traversal(size: number, passes = 1): number {
  return Math.ceil(size * passes * 0.1);
}

function deepTraversal(value: unknown): number {
  if (typeof value === "string" || value instanceof Uint8Array) return Math.floor(value.length * 0.1);
  if (Array.isArray(value)) return value.reduce((cost: number, entry) => cost + deepTraversal(entry), 0);
  if (value instanceof Map) return [...value].reduce((cost, [key, entry]) => cost + deepTraversal(key) + deepTraversal(entry), 0);
  return 1;
}

function regularExpression(input: unknown, patternSize: number): number {
  return traversal(1 + sizeOf(input)) * Math.ceil(patternSize * 0.25);
}

function selfComparison(list: unknown): number {
  if (!Array.isArray(list)) return 1;
  const first: unknown = list[0];
  return Math.floor(list.length ** 2 * (typeof first === "string" || first instanceof Uint8Array ? 2.1 : 2)) + 1 + listCreation;
}

function prefixSize(cidr: unknown): number {
  return Math.ceil(((cidr as { prefix?: number }).prefix ?? 128) / 8);
}

/** Without knowing the types, upstream cannot tell which of several overloads runs, and charges the least. */
function binaryCost(operator: string, left: unknown, right: unknown, untyped: boolean): number {
  if (untyped && operator !== "==" && operator !== "!=") return 1;
  const text = (typeof left === "string" && typeof right === "string") || (left instanceof Uint8Array && right instanceof Uint8Array);
  switch (operator) {
    case "==": case "!=": return traversal(Math.min(sizeOf(left), sizeOf(right)));
    case "<": case "<=": case ">": case ">=": return text ? traversal(Math.min(sizeOf(left), sizeOf(right))) : 1;
    case "+": return text ? traversal(sizeOf(left) + sizeOf(right)) : 1;
    case "in": return Array.isArray(right) ? right.length : 1;
    default: return 1;
  }
}

/** What a function costs, as far as its arguments tell. Functions of a namespace have its name in front of theirs. */
function callCost(name: string, [value, argument]: unknown[], untyped: boolean): number {
  if (untyped && (name === "bytes" || name === "string" || name === "sort")) return 1;
  switch (name) {
    case "check": return authorizationCheck;
    case "fieldSelector": case "labelSelector":
      return listCreation + traversal(sizeOf(argument)) + Math.ceil(Math.ceil(sizeOf(argument) * 0.5) * (listCreation + structCreation));
    case "isSorted": case "sum": case "max": case "min": case "indexOf": case "lastIndexOf": case "includes": return deepTraversal(value);
    case "url": case "lowerAscii": case "upperAscii": case "substring": case "trim": case "escapeJsonPatchKey":
    case "cidr": case "isIP": case "isCIDR": case "quantity": case "isQuantity": case "semver": case "isSemver":
    case "strings.quote": case "format": return traversal(sizeOf(value));
    case "ip": return typeof value === "string" ? traversal(value.length) : 1;
    case "bytes": case "string": return typeof value === "string" || value instanceof Uint8Array ? traversal(value.length) : 1;
    case "replace": case "split": case "ip.isCanonical": return traversal(sizeOf(value), 2);
    case "find": case "findAll": case "matches": return regularExpression(value, sizeOf(argument));
    case "validate": return regularExpression(argument, formatPatternSizes[(value as { name?: string }).name ?? ""] ?? 0);
    case "containsIP": case "containsCIDR": {
      const prefix = prefixSize(value);
      return traversal(prefix, 2) + (typeof argument === "string" ? traversal(argument.length) : 0) +
        (name === "containsCIDR" ? traversal(prefix) + 1 : 0);
    }
    case "contains": return traversal(sizeOf(value)) * traversal(sizeOf(argument));
    case "startsWith": case "endsWith": return traversal(sizeOf(argument));
    case "sets.contains": case "sets.intersects": return 1 + sizeOf(value) * sizeOf(argument);
    case "sets.equivalent": return 1 + 2 * sizeOf(value) * sizeOf(argument);
    case "distinct": case "sort": return selfComparison(value);
    case "flatten": return Math.max(0, Math.floor(sizeOf(value) * (typeof argument === "bigint" ? Number(argument) : 1))) + 1 + listCreation;
    case "lists.range": return Math.max(0, Number(value)) + 1 + listCreation;
    case "join": case "slice": case "reverse": return 0;
    default: return 1;
  }
}

/** The costs that depend on the size of the result. */
function resultCost(name: string, result: unknown): number {
  if (name === "join") return traversal(sizeOf(result), 2);
  return name === "slice" || name === "reverse" ? sizeOf(result) + 1 + listCreation : 0;
}

function chargeVisits(scope: Scope, cost: number, extraWork: number): void {
  chargeCel(scope, cost, extraWork + visits * work.visit);
}

function evaluateAll(evaluator: Evaluator, nodes: ASTNode[], scope: Scope, use: (values: unknown[]) => unknown): unknown {
  let pending = false;
  const values = new Array<unknown>(nodes.length);
  for (let index = nodes.length - 1; index >= 0; index--) {
    if ((values[index] = evaluator.run(nodes[index]!, scope)) instanceof Promise) pending = true;
  }
  return pending ? Promise.all(values).then(use) : use(values);
}

const binaryOperators = new Set(["!=", "==", "in", "+", "-", "*", "/", "%", "<", "<=", ">", ">="]);
const selections = new Set([".", ".?", "[]", "[?]"]);

const conversions = new Set(["bool", "bytes", "double", "duration", "dyn", "int", "string", "timestamp", "uint"]);

/** Upstream evaluates constants only once, when it compiles an expression. */
function isConstant(value: unknown): boolean {
  if (Array.isArray(value)) return value.every(isConstant);
  const { op, args } = value as MeteredNode;
  if (op === "call") {
    const [name, operands] = args as [string, unknown[]];
    return operands.length === 1 && conversions.has(plainName(name)) && isConstant(operands[0]);
  }
  return op === "value" || ((op === "list" || op === "map" || op === "-_") && isConstant(args));
}

/**
 * What the steps cost that upstream adds around the condition or the result of a macro:
 * once, for every element, and for every element that contributes to the result.
 */
export const celMacroCosts = {
  all: { once: 1, element: 3, match: 0 },
  exists: { once: 1, element: 4, match: 0 },
  exists_one: { once: 2, element: 0, match: 2 },
  map: { once: 1, element: 0, match: listCreation + 2 },
  filter: { once: 1, element: 0, match: listCreation + 2 },
  transformMap: { once: 1, element: 0, match: 3 },
  transformMapEntry: { once: 1, element: 0, match: 2 },
  sortBy: { once: 4, element: 0, match: listCreation + 2 },
  optMap: { once: 2, element: 0, match: 3 },
  optFlatMap: { once: 2, element: 0, match: 2 },
};

function evaluateOriginal(evaluator: Evaluator, node: MeteredNode, scope: Scope): unknown {
  const { alternate, macro, evaluate } = node.meta;
  if (alternate !== undefined) return alternate.evaluate(evaluator, alternate, scope);
  return macro === undefined ? evaluate(evaluator, node, scope) : macro.evaluate(evaluator, macro, scope);
}

function chargeBefore(node: MeteredNode, cost: number, extraWork = 0): void {
  node.evaluate = (evaluator, target, scope) => {
    chargeCel(scope, cost, extraWork);
    return evaluateOriginal(evaluator, target, scope);
  };
}

function chargeErrors(node: MeteredNode): void {
  const evaluate = node.evaluate;
  node.evaluate = (evaluator, target, scope) => {
    try {
      return evaluate.call(node, evaluator, target, scope);
    } catch (error) {
      chargeCelError(scope);
      throw error;
    }
  };
}

/** Meters the nodes that the library puts in place of a macro. The condition and the result are part of the original call too. */
function meterMacro(name: keyof typeof celMacroCosts, comprehension: MeteredNode, parts: Set<unknown>): void {
  const costs = celMacroCosts[name];
  chargeBefore(comprehension, costs.once);
  const meterStep = (node: MeteredNode): void => {
    if (parts.has(node)) return;
    if (node.op === "?:") (node.args as MeteredNode[]).forEach(meterStep);
    else if (node.op === "id") chargeBefore(node, 1);
    else if (node.op === "accuPush" || node.op === "accuInc") {
      chargeBefore(node, costs.match);
      if (node.op === "accuPush") meterStep(node.args as MeteredNode);
    }
  };
  const { step } = comprehension.args as { step: MeteredNode };
  meterStep(step);
  // The step may be the result itself, which has its own cost.
  if (!parts.has(step) && step.op === "?:") chargeBefore(step, costs.element, work.element);
  if (name === "all" || name === "exists") chargeErrors(step);
}

function plainName(name: string): string {
  return /^kubernetes[A-Z]/.test(name) ? name[10]!.toLowerCase() + name.slice(11) : name;
}

function meterCall(node: MeteredNode, typed: boolean): void {
  const method = node.op === "rcall";
  const [name, ...rest] = node.args as [string, ...unknown[]];
  const receiver = method ? rest[0] as MeteredNode : undefined, args = (method ? rest[1] : rest[0]) as ASTNode[];
  const { alternate, macro } = node.meta;
  if (alternate !== undefined) { meterMacro(name as keyof typeof celMacroCosts, alternate, new Set<unknown>(args)); return; }
  if (macro !== undefined) {
    if (name !== "has") return;
    // Testing for a field is free. Getting there costs as much as any other selection.
    node.evaluate = (evaluator, target, scope) => {
      chargeCel(scope, Math.max(0, (macro.macroHasProps?.length ?? 0) - 2));
      return evaluateOriginal(evaluator, target, scope);
    };
    return;
  }
  if (isConstant(node)) return;
  const nodes = receiver === undefined ? args : [receiver as unknown as ASTNode, ...args], plain = plainName(name);
  node.evaluate = (evaluator, target, scope) => {
    const namespace = receiver?.op === "id" && receiver.meta.alternate !== undefined;
    const full = namespace ? `${String(receiver.args)}.${plain}` : plain;
    const untyped = !typed && (nodes[0] as unknown as MeteredNode | undefined)?.checkedType?.kind === "dyn";
    return evaluateAll(evaluator, nodes, scope, (values) => {
      const operands = namespace ? values.slice(1) : values;
      chargeCel(scope, callCost(full, operands, untyped));
      visits = 0;
      const result = method ? target.handle(values, evaluator, target) : target.handle(values, target, evaluator);
      if (!(result instanceof Promise)) {
        chargeVisits(scope, resultCost(full, result), operands.reduce((sum: number, value) => sum + valueWork(value), valueWork(result)));
      }
      return result;
    });
  };
}

function meterBinary(node: MeteredNode, typed: boolean): void {
  const { op } = node, [first, second] = node.args as [MeteredNode, MeteredNode];
  // Looking for a value in a constant list takes a single step upstream, which is free.
  const constant = op === "in" && isConstant(second);
  const operate = (evaluator: Evaluator, target: MeteredNode, scope: Scope, left: unknown, right: unknown): unknown => {
    const untyped = !typed && second.checkedType?.kind === "dyn" && (op === "in" || first.checkedType?.kind === "dyn");
    chargeCel(scope, constant ? 0 : binaryCost(op, left, right, untyped));
    visits = 0;
    const result = target.handle(left, right, target, evaluator);
    if (op === "+") chargeCel(scope, 0, valueWork(result));
    else if (visits > 1) chargeVisits(scope, 0, 0);
    return result;
  };
  node.evaluate = (evaluator, target, scope) => {
    const left = evaluator.run(first as unknown as ASTNode, scope), right = evaluator.run(second as unknown as ASTNode, scope);
    return left instanceof Promise || right instanceof Promise
      ? Promise.all([left, right]).then((values) => operate(evaluator, target, scope, values[0], values[1]))
      : operate(evaluator, target, scope, left, right);
  };
}

function meterSelection(node: MeteredNode): void {
  const optional = node.op === ".?" || node.op === "[?]";
  if (!optional) { chargeBefore(node, 1); return; }
  node.evaluate = (evaluator, target, scope) => {
    const result = evaluateOriginal(evaluator, target, scope);
    if (!(result instanceof Optional) || result.hasValue()) chargeCel(scope, 1);
    return result;
  };
}

/** Adds the costs to the nodes of an expression. If the types are known upstream, they need not be known here. */
function meter(value: unknown, typed: boolean): void {
  if (Array.isArray(value)) { for (const entry of value) meter(entry, typed); return; }
  if (typeof value !== "object" || value === null || !("op" in value && "args" in value)) return;
  const node = value as MeteredNode, { op } = node;
  meter(node.args, typed);
  if (op === "call" || op === "rcall") meterCall(node, typed);
  else if (op === "list" || op === "map") chargeBefore(node, isConstant(node) ? 0 : op === "list" ? listCreation : mapCreation);
  else if (selections.has(op)) meterSelection(node);
  else if (op === "!_" || op === "-_") chargeBefore(node, isConstant(node) ? 0 : 1);
  else if (op === "id") {
    node.evaluate = (evaluator, target, scope) => {
      // Names of types and of function libraries are constants.
      if (target.meta.alternate === undefined) chargeCel(scope, 1);
      return evaluateOriginal(evaluator, target, scope);
    };
  } else if (op === "?:") {
    // The variable that a branch starts from is free.
    for (const branch of (node.args as MeteredNode[]).slice(1)) {
      if (branch.op !== "id" && !selections.has(branch.op)) continue;
      const evaluate = branch.evaluate;
      branch.evaluate = (evaluator, target, scope) => {
        chargeCel(scope, -1);
        return evaluate(evaluator, target, scope);
      };
    }
  } else if (op === "&&" || op === "||") chargeErrors((node.args as MeteredNode[])[0]!);
  else if (binaryOperators.has(op)) meterBinary(node, typed);
}

/** Stops an expression that costs more than the API server allows, or more than what is left of the budget in its context. */
export function limitCelCost(parsed: ParseResult, typed: boolean): ParseResult {
  meter(parsed.ast, typed);
  const evaluate = (context: Context = {}): unknown => {
    const tracker = new CostTracker(context[budgetKey] as CelCostBudget | undefined, typed);
    const run = parsed as unknown as (scope: object) => unknown;
    const outer = current;
    let result: unknown;
    try {
      current = tracker;
      result = run(Object.create(context, { [trackerKey]: { value: tracker } }) as object);
    } catch (error) {
      tracker.settle();
      throw error;
    } finally {
      current = outer;
    }
    if (result instanceof Promise) {
      return result.then((value: unknown) => { tracker.settle(); return value; }, (error: unknown) => { tracker.settle(); throw error; });
    }
    tracker.settle();
    return result;
  };
  return Object.assign(evaluate, { ast: parsed.ast, check: parsed.check }) as unknown as ParseResult;
}

/** What evaluating an expression costs. */
export function celCost(parsed: ParseResult, context: Record<string, unknown>): number {
  const budget = new CelCostBudget(celCostBudget);
  parsed(shareCelBudget({ ...context }, budget));
  return celCostBudget - budget.remaining;
}
