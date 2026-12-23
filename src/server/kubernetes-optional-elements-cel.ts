import { Optional, ParseError, type ASTNode, type Environment, type ParseResult } from "@marcbachmann/cel-js";

interface CelType {
  kind: string;
  name: string;
  valueType?: CelType;
}

interface Checker {
  check(node: ASTNode, scope: unknown): CelType;
  createError(code: string, message: string, node: ASTNode): Error;
}

interface Evaluator {
  run(node: ASTNode, scope: unknown): unknown;
}

type Evaluate = (evaluator: Evaluator, node: ASTNode, scope: unknown) => unknown;
type LiteralNode = ASTNode & { meta: { evaluate: Evaluate } };

const maximumMarkers = 256;
const absent = Symbol("absent element");

function isNode(value: unknown): value is ASTNode {
  return typeof value === "object" && value !== null && "op" in value && "args" in value;
}

function encloses(node: ASTNode, position: number): boolean {
  return node.start <= position && position < node.end;
}

/** The smallest list or map literal around a position. */
function literalAround(value: unknown, position: number): LiteralNode | undefined {
  if (Array.isArray(value)) {
    for (const entry of value) {
      const found = literalAround(entry, position);
      if (found !== undefined) return found;
    }
    return undefined;
  }
  if (!isNode(value)) return undefined;
  const inner = literalAround(value.args, position);
  if (inner !== undefined) return inner;
  return (value.op === "list" || value.op === "map") && encloses(value, position) ? value as LiteralNode : undefined;
}

/** Replaces an element by one that has the type of the optional value, and that is absent if there is no value. */
function optionalElement(element: ASTNode): ASTNode {
  const wrapper = {
    op: "optional", args: [element], pos: element.pos, start: element.start, end: element.end, input: element.input,
    maybeAsync: (element as unknown as { maybeAsync: boolean }).maybeAsync,
    check(checker: Checker, _node: ASTNode, scope: unknown): CelType {
      const type = checker.check(element, scope);
      if (type.kind === "optional") return type.valueType!;
      if (type.kind === "dyn") return type;
      throw checker.createError("optional_expected", `an optional element must have an optional value, got '${type.name}'`, element);
    },
    evaluate(evaluator: Evaluator, _node: ASTNode, scope: unknown): unknown {
      const unwrap = (value: unknown): unknown => {
        if (!(value instanceof Optional)) throw new Error("an optional element must have an optional value");
        return value.hasValue() ? value.value() : absent;
      };
      const value = evaluator.run(element, scope);
      return value instanceof Promise ? value.then(unwrap) : unwrap(value);
    },
  };
  return wrapper as unknown as ASTNode;
}

function withoutAbsent(literal: unknown): unknown {
  if (Array.isArray(literal)) return literal.filter((element) => element !== absent);
  return Object.fromEntries(Object.entries(literal as Record<string, unknown>).filter(([, value]) => value !== absent));
}

/** Marks the element after a question mark. Returns false if the question mark is not in front of an element. */
function markElement(root: ASTNode, position: number, adapted: Set<ASTNode>): boolean {
  const literal = literalAround(root, position);
  if (literal === undefined) return false;
  const elements = literal.args as Array<ASTNode | [ASTNode, ASTNode]>;
  if (elements.some((element) => (Array.isArray(element) ? element : [element]).some((node) => encloses(node, position)))) return false;
  const index = elements.findIndex((element) => (Array.isArray(element) ? element[0] : element).start > position);
  const element = elements[index];
  if (element === undefined) return false;
  if (Array.isArray(element)) element[1] = optionalElement(element[1]);
  else elements[index] = optionalElement(element);
  if (!adapted.has(literal)) {
    adapted.add(literal);
    const evaluate = literal.meta.evaluate;
    literal.meta.evaluate = (evaluator, node, scope) => {
      const value = evaluate(evaluator, node, scope);
      return value instanceof Promise ? value.then(withoutAbsent) : withoutAbsent(value);
    };
  }
  return true;
}

/** Parses an expression that may have optional elements, as in [?a, b] and {?"key": a}, which the CEL library lacks. */
export function parseOptionalElements(environment: Environment, expression: string): ParseResult {
  const markers: number[] = [];
  let source = expression, failure: unknown;
  while (true) {
    try {
      const parsed = environment.parse(source), adapted = new Set<ASTNode>();
      if (!markers.every((marker) => markElement(parsed.ast, marker, adapted))) throw failure;
      return parsed;
    } catch (error) {
      const position = error instanceof ParseError ? error.range?.start : undefined;
      if (position === undefined || source[position] !== "?" || markers.length >= maximumMarkers ||
        !/[[{,]\s*$/.test(source.slice(0, position))) throw error;
      failure ??= error;
      markers.push(position);
      source = source.slice(0, position) + " " + source.slice(position + 1);
    }
  }
}
