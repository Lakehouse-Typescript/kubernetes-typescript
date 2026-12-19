import { checkAdmissionPolicyExpression, evaluatePolicyExpression } from "./admission-cel.js";

interface Frame { close: string; constructor: boolean; field: boolean }

export function mutationExpression(expression: string): string {
  const frames: Frame[] = [];
  let output = "";
  let index = 0;
  while (index < expression.length) {
    const char = expression[index] ?? "";
    if (char === "'" || char === '"') {
      const start = index++;
      while (index < expression.length) {
        const current = expression[index++];
        if (current === "\\") index++;
        else if (current === char) break;
      }
      output += expression.slice(start, index);
      continue;
    }
    if (char === "/" && expression[index + 1] === "/") {
      const end = expression.indexOf("\n", index);
      if (end < 0) return output + expression.slice(index);
      output += expression.slice(index, end);
      index = end;
      continue;
    }
    const previous = expression[index - 1] ?? "";
    if (!/[\w.]/.test(previous)) {
      const remaining = expression.slice(index);
      const constructor = /^(?:Object(?:\.[A-Za-z_][\w]*)*|JSONPatch)\s*\{/.exec(remaining);
      if (constructor !== null) {
        output += "{";
        index += constructor[0].length;
        frames.push({ close: "}", constructor: true, field: true });
        continue;
      }
      const escape = /^jsonpatch\.escapeKey\b/.exec(remaining);
      if (escape !== null) {
        output += "escapeJsonPatchKey";
        index += escape[0].length;
        continue;
      }
    }
    const frame = frames.at(-1);
    if (frame?.constructor && frame.field && /[A-Za-z_]/.test(char)) {
      const field = /^[A-Za-z_][\w]*(?=\s*:)/.exec(expression.slice(index));
      if (field !== null) {
        output += JSON.stringify(field[0]);
        index += field[0].length;
        frame.field = false;
        continue;
      }
    }
    if (char === "{" || char === "[" || char === "(") {
      frames.push({ close: char === "{" ? "}" : char === "[" ? "]" : ")", constructor: false, field: false });
    } else if (frame !== undefined && char === frame.close) {
      frames.pop();
    } else if (char === "," && frame?.constructor) {
      frame.field = true;
    }
    output += char;
    index++;
  }
  return output;
}

export function checkMutationExpression(expression: string): { valid: boolean; type?: string; error?: Error } {
  return checkAdmissionPolicyExpression(mutationExpression(expression));
}

export function evaluateMutationExpression(expression: string, context: Record<string, unknown>): unknown {
  return evaluatePolicyExpression(mutationExpression(expression), context);
}
