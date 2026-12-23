import { Optional, type ASTNode, type Environment } from "@marcbachmann/cel-js";
import { celMacroCosts, chargeCel, chargeCelError, chargeCelSort } from "./kubernetes-cel-cost.js";
import { sortByKeys } from "./kubernetes-lists-cel.js";

interface CelType {
  kind: string;
  name: string;
  keyType?: CelType;
  valueType?: CelType;
}

interface Scope {
  forkWithVariable(name: string, type: CelType): Scope;
  reuse(parent: Scope): Scope;
  setIterValue(value: unknown, evaluator: Evaluator): Scope;
}

interface Checker {
  check(node: ASTNode, scope: Scope): CelType;
  createError(code: string, message: string, node: ASTNode): Error;
  dynType: CelType;
  intType: CelType;
  boolType: CelType;
  mapType: CelType;
  registry: { getListType(type: CelType): CelType; getMapType(key: CelType, value: CelType): CelType; getOptionalType(type: CelType): CelType };
}

interface Evaluator {
  run(node: ASTNode, scope: Scope): unknown;
}

interface Macro {
  async: false;
  typeCheck(checker: Checker, macro: Macro, scope: Scope): CelType;
  evaluate(evaluator: Evaluator, macro: Macro, scope: Scope): unknown;
}

interface MacroCall {
  ast: ASTNode;
  args: ASTNode[];
  receiver: ASTNode;
}

const comparableTypes = new Set(["int", "uint", "double", "bool", "string", "bytes", "google.protobuf.Duration", "google.protobuf.Timestamp", "dyn"]);

function variable(node: ASTNode | undefined, macro: string): string {
  if (node?.op === "id") return node.args;
  throw new Error(`${macro} requires a variable name as its argument`);
}

/** Runs an expression that must produce its value at once, because collections cannot wait for one. */
function run(evaluator: Evaluator, node: ASTNode, scope: Scope): unknown {
  const value = evaluator.run(node, scope);
  if (value instanceof Promise) throw new Error("asynchronous functions are unavailable here");
  return value;
}

function runCondition(evaluator: Evaluator, node: ASTNode, scope: Scope): boolean {
  const value = run(evaluator, node, scope);
  if (typeof value !== "boolean") throw new Error("the condition must be a boolean");
  return value;
}

function checkCondition(checker: Checker, node: ASTNode, scope: Scope): void {
  const type = checker.check(node, scope);
  if (type.kind !== "dyn" && type.name !== "bool") throw checker.createError("predicate_must_return_bool", `the condition must be a boolean, got '${type.name}'`, node);
}

/** The entries of a map, or the indexes and the elements of a list. */
function entries(value: unknown): Array<[unknown, unknown]> {
  if (Array.isArray(value)) return value.map((element: unknown, index) => [BigInt(index), element]);
  if (value instanceof Map) return [...value];
  if (typeof value === "object" && value !== null) return Object.entries(value);
  throw new Error("the range of a comprehension must be a list or a map");
}

type MacroCosts = { once: number; element: number; match: number };
type Collect = (items: Iterable<{ key: unknown; matches: () => boolean; result: () => unknown; fail: () => void }>) => unknown;

/** A macro that visits the keys and the values of a collection. The last argument is the result, or the condition if there is no result. */
function twoVariableMacro(name: string, filtered: boolean, resultType: ((checker: Checker, key: CelType, result: CelType) => CelType) | undefined,
  collect: Collect, costs: MacroCosts): (call: MacroCall) => Macro {
  return ({ args, receiver, ast }) => {
    const keyName = variable(args[0], name), valueName = variable(args[1], name);
    if (keyName === valueName) throw new Error(`${name} requires two different variable names`);
    const condition = filtered || resultType === undefined ? args[2]! : undefined;
    const result = resultType === undefined ? undefined : args.at(-1)!;
    let keyScope: Scope, valueScope: Scope;
    return {
      async: false,
      typeCheck(checker, _macro, scope) {
        const range = checker.check(receiver, scope);
        if (!["list", "map", "dyn"].includes(range.kind)) {
          throw checker.createError("invalid_comprehension_range", `Expression of type '${range.name}' cannot be range of a comprehension (must be list, map, or dynamic).`, ast);
        }
        const keyType = range.kind === "list" ? checker.intType : range.kind === "map" ? range.keyType! : checker.dynType;
        keyScope = scope.forkWithVariable(keyName, keyType);
        valueScope = keyScope.forkWithVariable(valueName, range.kind === "dyn" ? checker.dynType : range.valueType!);
        if (condition !== undefined) checkCondition(checker, condition, valueScope);
        return result === undefined || resultType === undefined ? checker.boolType : resultType(checker, keyType, checker.check(result, valueScope));
      },
      evaluate(evaluator, _macro, scope) {
        const outer = keyScope.reuse(scope), inner = valueScope.reuse(outer);
        chargeCel(scope, costs.once);
        return collect((function* () {
          for (const [key, value] of entries(run(evaluator, receiver, scope))) {
            chargeCel(scope, costs.element, 1);
            outer.setIterValue(key, evaluator);
            inner.setIterValue(value, evaluator);
            yield {
              key,
              matches: () => {
                const matches = condition === undefined || runCondition(evaluator, condition, inner);
                if (matches && result === undefined) chargeCel(scope, costs.match);
                return matches;
              },
              result: () => {
                chargeCel(scope, costs.match);
                return run(evaluator, result!, inner);
              },
              fail: () => { chargeCelError(scope); },
            };
          }
        })());
      },
    };
  };
}

/** Like the && and || operators, all() and exists() ignore an error when another element decides the result. */
function quantifier(decisive: boolean): Collect {
  return (items) => {
    let failure: unknown;
    for (const item of items) {
      try {
        if (item.matches() === decisive) return decisive;
      } catch (error) {
        item.fail();
        failure ??= error;
      }
    }
    if (failure !== undefined) throw failure as Error;
    return !decisive;
  };
}

function insert(target: Map<unknown, unknown>, key: unknown, value: unknown): void {
  if (target.has(key)) throw new Error(`insert failed: key ${String(key)} already exists`);
  target.set(key, value);
}

const existsOne: Collect = (items) => {
  let count = 0;
  for (const item of items) if (item.matches()) count += 1;
  return count === 1;
};

const transformList: Collect = (items) => {
  const result: unknown[] = [];
  for (const item of items) if (item.matches()) result.push(item.result());
  return result;
};

const transformMap: Collect = (items) => {
  const result = new Map<unknown, unknown>();
  for (const item of items) if (item.matches()) insert(result, item.key, item.result());
  return result;
};

const transformMapEntry: Collect = (items) => {
  const result = new Map<unknown, unknown>();
  for (const item of items) if (item.matches()) for (const [key, value] of entries(item.result())) insert(result, key, value);
  return result;
};

/** The spelling that cel-go gives to exists_one() in its later versions. */
function oneVariableExistsOne({ args, receiver }: MacroCall): Macro {
  const name = variable(args[0], "existsOne"), condition = args[1]!;
  let itemScope: Scope;
  return {
    async: false,
    typeCheck(checker, _macro, scope) {
      const range = checker.check(receiver, scope);
      if (!["list", "map", "dyn"].includes(range.kind)) {
        throw checker.createError("invalid_comprehension_range", `existsOne requires a list or a map, got '${range.name}'`, receiver);
      }
      itemScope = scope.forkWithVariable(name, range.kind === "list" ? range.valueType! : range.kind === "map" ? range.keyType! : checker.dynType);
      checkCondition(checker, condition, itemScope);
      return checker.boolType;
    },
    evaluate(evaluator, _macro, scope) {
      const range = run(evaluator, receiver, scope), item = itemScope.reuse(scope), costs = celMacroCosts.exists_one;
      const matches = entries(range).filter(([key, value]) =>
        runCondition(evaluator, condition, item.setIterValue(Array.isArray(range) ? value : key, evaluator))).length;
      chargeCel(scope, costs.once + matches * costs.match);
      return matches === 1;
    },
  };
}

function sortBy({ args, receiver }: MacroCall): Macro {
  const name = variable(args[0], "sortBy"), key = args[1]!;
  let itemScope: Scope, typed = false;
  return {
    async: false,
    typeCheck(checker, _macro, scope) {
      const list = checker.check(receiver, scope);
      if (list.kind !== "list" && list.kind !== "dyn") throw checker.createError("no_matching_overload", `sortBy requires a list, got '${list.name}'`, receiver);
      itemScope = scope.forkWithVariable(name, list.kind === "list" ? list.valueType! : checker.dynType);
      const type = checker.check(key, itemScope);
      typed = list.kind === "list" && type.kind !== "dyn";
      // The type of the elements of an empty list is open.
      if (!comparableTypes.has(type.name) && type.kind !== "param") {
        throw checker.createError("no_matching_overload", `sortBy requires comparable keys, got '${type.name}'`, key);
      }
      return list;
    },
    evaluate(evaluator, _macro, scope) {
      const values = run(evaluator, receiver, scope), item = itemScope.reuse(scope);
      if (!Array.isArray(values)) throw new Error("sortBy requires a list");
      const keys = values.map((value) => run(evaluator, key, item.setIterValue(value, evaluator)));
      chargeCelSort(scope, keys, typed);
      return sortByKeys(values, keys);
    },
  };
}

function optionalMap(flat: boolean): (call: MacroCall) => Macro {
  return ({ args, receiver }) => {
    const macro = flat ? "optFlatMap" : "optMap", name = variable(args[0], macro), transform = args[1]!;
    let valueScope: Scope;
    return {
      async: false,
      typeCheck(checker, _macro, scope) {
        const optional = checker.check(receiver, scope);
        if (optional.kind !== "optional" && optional.kind !== "dyn") {
          throw checker.createError("optional_expected", `${macro} receiver must be optional, got '${optional.name}'`, receiver);
        }
        valueScope = scope.forkWithVariable(name, optional.kind === "optional" ? optional.valueType! : checker.dynType);
        const type = checker.check(transform, valueScope);
        if (flat && type.kind !== "optional" && type.kind !== "dyn") {
          throw checker.createError("optional_expected", `optFlatMap result must be optional, got '${type.name}'`, transform);
        }
        return flat ? type : checker.registry.getOptionalType(type);
      },
      evaluate(evaluator, _macro, scope) {
        const optional = run(evaluator, receiver, scope);
        if (!(optional instanceof Optional)) throw new Error(`${macro} receiver must be optional`);
        chargeCel(scope, celMacroCosts[macro].once + (optional.hasValue() ? celMacroCosts[macro].match : 0));
        if (!optional.hasValue()) return optional;
        const value = run(evaluator, transform, valueScope.reuse(scope).setIterValue(optional.value(), evaluator));
        if (flat && !(value instanceof Optional)) throw new Error("optFlatMap result must be optional");
        return flat ? value : Optional.of(value);
      },
    };
  };
}

interface Quantifier {
  condition(result: unknown): boolean;
  result(result: unknown): boolean;
}

/**
 * Lets all() and exists() run inside of each other when they wait for a value, such as a decision of the authorizer.
 * From the second time on, the library then starts without a result, which it takes for the end of the loop.
 */
export function adaptQuantifier(node: ASTNode): void {
  const name: unknown = node.op === "rcall" ? node.args[0] : undefined;
  const alternate = (node as unknown as { meta?: { alternate?: { op: string; args: Quantifier } } }).meta?.alternate;
  if (alternate?.op !== "comprehension" || (name !== "all" && name !== "exists")) return;
  const undecided = name === "all" ? (result: unknown): boolean => result !== false : (result: unknown): boolean => result !== true;
  alternate.args.condition = undecided;
  alternate.args.result = name === "all" ? undecided : (result) => result === true;
}

/** Adds the macros of cel-go that Kubernetes enables and the CEL library lacks. */
export function registerKubernetesMacrosCel(environment: Environment): void {
  const register = (signature: string, macro: (call: MacroCall) => Macro): void => {
    environment.registerFunction(signature, macro as (...args: unknown[]) => unknown);
  };
  const list = (checker: Checker, _key: CelType, result: CelType): CelType => checker.registry.getListType(result);
  const map = (checker: Checker, key: CelType, result: CelType): CelType => checker.registry.getMapType(key, result);
  const merged = (checker: Checker, _key: CelType, result: CelType): CelType => result.kind === "map" ? result : checker.mapType;
  register("dyn.all(ast, ast, ast): bool", twoVariableMacro("all", false, undefined, quantifier(false), celMacroCosts.all));
  register("dyn.exists(ast, ast, ast): bool", twoVariableMacro("exists", false, undefined, quantifier(true), celMacroCosts.exists));
  register("dyn.existsOne(ast, ast): bool", oneVariableExistsOne);
  register("dyn.existsOne(ast, ast, ast): bool", twoVariableMacro("existsOne", false, undefined, existsOne, celMacroCosts.exists_one));
  register("dyn.exists_one(ast, ast, ast): bool", twoVariableMacro("exists_one", false, undefined, existsOne, celMacroCosts.exists_one));
  for (const filtered of [false, true]) {
    const parameters = filtered ? "ast, ast, ast, ast" : "ast, ast, ast";
    register(`dyn.transformList(${parameters}): list<dyn>`, twoVariableMacro("transformList", filtered, list, transformList, celMacroCosts.map));
    register(`dyn.transformMap(${parameters}): map<dyn, dyn>`, twoVariableMacro("transformMap", filtered, map, transformMap, celMacroCosts.transformMap));
    register(`dyn.transformMapEntry(${parameters}): map<dyn, dyn>`, twoVariableMacro("transformMapEntry", filtered, merged, transformMapEntry, celMacroCosts.transformMapEntry));
  }
  register("dyn.sortBy(ast, ast): list<dyn>", sortBy);
  register("dyn.optMap(ast, ast): optional<dyn>", optionalMap(false));
  register("dyn.optFlatMap(ast, ast): optional<dyn>", optionalMap(true));
}
