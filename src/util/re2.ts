import { RE2 } from "re2-wasm";

const expressions = new Map<string, RE2>();

export function compileRE2(pattern: string, global = false): RE2 {
  if (pattern.length > 8192 || /(^|[^\\])(?:\\\\)*\\C/.test(pattern)) throw new Error("invalid regular expression");
  const key = (global ? "g" : "") + "\0" + pattern;
  let expression = expressions.get(key);
  if (expression === undefined) {
    expression = new RE2(pattern, global ? "gu" : "u");
    expressions.set(key, expression);
    if (expressions.size > 256) {
      const oldest = expressions.keys().next().value;
      if (oldest !== undefined) expressions.delete(oldest);
    }
  }
  expression.lastIndex = 0;
  return expression;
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
    expression.lastIndex = position;
    const match = expression.exec(input);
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
