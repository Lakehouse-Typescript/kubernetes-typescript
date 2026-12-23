import { parseGoDuration } from "../api/cron-schedule.js";
import { compileRE2 } from "../util/re2.js";
import { TypeError as CELTypeError, type ASTNode, type Environment, type ParseResult } from "@marcbachmann/cel-js";

function expressionType(node: ASTNode, environment: Environment): string | undefined {
  return environment.check(node.input.slice(node.start, node.end)).type;
}

function listElementType(node: ASTNode, environment: Environment): string | undefined {
  if (node.op !== "list") {
    const type = expressionType(node, environment);
    return type?.startsWith("list<") ? type.slice(5, -1) : undefined;
  }
  const types = new Set(node.args.map((item) => expressionType(item, environment)).filter((type) => type !== undefined));
  return types.size === 1 ? [...types][0] : undefined;
}

/** Finds arguments that can never work, so that a policy or a definition with them is rejected when it is written. */
function invalidLiteral(node: ASTNode, environment: Environment): string | undefined {
  const name = node.op === "call" || node.op === "rcall" ? node.args[0] : "";
  const argument = node.op === "call" ? node.args[1][0] : node.op === "rcall" ? node.args[2][0] : undefined;
  if (argument?.op !== "value" || typeof argument.args !== "string") return undefined;
  try {
    if (node.op === "call" && name === "kubernetesDuration") parseGoDuration(argument.args);
    if (node.op === "call" && name === "timestamp") environment.parse(node.input.slice(node.start, node.end))({});
    if (node.op === "rcall" && name === "kubernetesMatches") compileRE2(argument.args);
    return undefined;
  } catch {
    return `invalid ${name === "timestamp" ? name : name === "kubernetesDuration" ? "duration" : "matches"} argument`;
  }
}

function validate(node: ASTNode, environment: Environment): string | undefined {
  const literal = invalidLiteral(node, environment);
  if (literal !== undefined) return literal;
  if (node.op === "rcall") {
    const [name, receiver, args] = node.args;
    if (receiver.op === "id" && receiver.args === "sets" && ["contains", "equivalent", "intersects"].includes(name) && args.length === 2) {
      const a = listElementType(args[0]!, environment), b = listElementType(args[1]!, environment);
      if (a !== undefined && b !== undefined && a !== "dyn" && b !== "dyn" && a !== b) return "set arguments must have compatible element types";
    }
    if (name === "kubernetesFormat" && receiver.op === "value" && typeof receiver.args === "string" && args.length === 1 && args[0]?.op === "list") {
      const values = args[0].args;
      let index = 0;
      for (let i = 0; i < receiver.args.length; i++) {
        if (receiver.args[i] !== "%") continue;
        if (receiver.args[i + 1] === "%") { i++; continue; }
        const clause = /^(?:\.[0-9]+)?([sdfebxXo])/.exec(receiver.args.slice(i + 1));
        if (clause === null || index >= values.length) return "invalid format clause";
        const type = expressionType(values[index++]!, environment);
        const allowed: Record<string, string[]> = {
          d: ["int", "uint"], f: ["double", "string"], e: ["double", "string"],
          b: ["int", "uint", "bool"], x: ["int", "uint", "string", "bytes"],
          X: ["int", "uint", "string", "bytes"], o: ["int", "uint"],
        };
        if (type !== undefined && type !== "dyn" && allowed[clause[1] ?? ""] !== undefined && !allowed[clause[1] ?? ""]!.includes(type)) {
          return "invalid format argument type";
        }
        i += clause[0].length;
      }
      if (index !== values.length) return "unused format arguments";
    }
  }
  const visit = (value: unknown): string | undefined => {
    if (Array.isArray(value)) {
      for (const entry of value) { const error = visit(entry); if (error !== undefined) return error; }
    } else if (typeof value === "object" && value !== null && "op" in value && "args" in value) return validate(value as ASTNode, environment);
    return undefined;
  };
  return visit(node.args);
}

export function validateKubernetesLiterals(parsed: ParseResult, environment: Environment): ParseResult {
  const error = validate(parsed.ast, environment);
  if (error === undefined) return parsed;
  return Object.assign(() => { throw new Error(error); }, {
    ast: parsed.ast,
    check: () => ({ valid: false, error: new CELTypeError(error) }),
  });
}
