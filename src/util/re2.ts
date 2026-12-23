import { createRequire } from "node:module";
import type { RE2 } from "re2-wasm";

export interface RegularExpression {
  test(input: string): boolean;
  /** Finds the first match, at or after a position if the expression is global. */
  exec(input: string, position?: number): (string[] & { index: number }) | null;
}

const maximumExpressions = 256;
const require = createRequire(import.meta.url);
const expressions = new Map<string, RE2>();
const oversized = new Set<string>();
let engine: typeof RE2 | undefined;

function loadEngine(): typeof RE2 {
  for (const file of Object.keys(require.cache)) {
    if (/[\\/]re2-wasm[\\/]/.test(file)) delete require.cache[file];
  }
  return (require("re2-wasm") as { RE2: typeof RE2 }).RE2;
}

function remember(expression: string): void {
  oversized.add(expression);
  if (oversized.size > maximumExpressions) oversized.delete(oversized.values().next().value!);
}

/** Frees the memory of an expression, which the garbage collector cannot do. */
function release(expression: RE2): void {
  (expression as unknown as { wrapper: { delete(): void } }).wrapper.delete();
}

function compiled(key: string, pattern: string, global: boolean): RE2 {
  let expression = expressions.get(key);
  if (expression === undefined) {
    engine ??= loadEngine();
    expression = new engine(pattern, global ? "gu" : "u");
    const oldest = expressions.size < maximumExpressions ? undefined : expressions.entries().next().value;
    if (oldest !== undefined) {
      expressions.delete(oldest[0]);
      release(oldest[1]);
    }
  } else {
    expressions.delete(key);
  }
  expressions.set(key, expression);
  return expression;
}

/**
 * Uses an expression. The engine has a fixed amount of memory and stays unusable once that is exhausted,
 * so this then starts again with a new engine. Expressions that do not fit in an empty one are rejected.
 * An input that does not fit says nothing about the expression, which must keep working for other inputs.
 */
function withExpression<T>(pattern: string, global: boolean, use: (expression: RE2) => T): T {
  const key = (global ? "g" : "") + "\0" + pattern;
  while (!oversized.has(key)) {
    const shared = expressions.size > (expressions.has(key) ? 1 : 0);
    let expression: RE2 | undefined;
    try {
      expression = compiled(key, pattern, global);
      return use(expression);
    } catch (error) {
      if (!(error instanceof WebAssembly.RuntimeError)) throw error;
      expressions.clear();
      engine = undefined;
      if (shared) continue;
      if (expression !== undefined) throw new Error("value is too long for a regular expression", { cause: error });
      remember(key);
    }
  }
  throw new Error("regular expression is too large");
}

export function compileRE2(pattern: string, global = false): RegularExpression {
  if (pattern.length > 8192 || /(^|[^\\])(?:\\\\)*\\C/.test(pattern)) throw new Error("invalid regular expression");
  withExpression(pattern, global, () => undefined);
  return {
    test: (input) => withExpression(pattern, global, (expression) => {
      expression.lastIndex = 0;
      return expression.test(input);
    }),
    exec: (input, position = 0) => withExpression(pattern, global, (expression) => {
      expression.lastIndex = position;
      return expression.exec(input) as ReturnType<RegularExpression["exec"]>;
    }),
  };
}

export function findAllRE2(input: string, pattern: string, limit = -1n): string[] {
  const expression = compileRE2(pattern, true);
  const characters = [...input];
  const matches: string[] = [];
  let position = 0;
  let previousEnd = -1;
  let work = 0;
  while (position <= characters.length && (limit < 0n || BigInt(matches.length) < limit)) {
    work += input.length;
    if (work > 16_000_000) throw new Error("regular expression cost limit exceeded");
    const match = expression.exec(input, position);
    if (match === null || match[0] === undefined) break;
    const end = match.index + [...match[0]].length;
    let accept = true;
    if (end === position) {
      if (match.index === previousEnd) accept = false;
      position++;
    } else {
      position = end;
    }
    previousEnd = end;
    if (accept) matches.push(match[0]);
  }
  return matches;
}
