import type { ASTNode, Environment } from "@marcbachmann/cel-js";
import { compileRE2, findAllRE2 } from "../util/re2.js";

export function registerKubernetesRegexCel(environment: Environment): void {
  environment.registerFunction("string.kubernetesMatches(string): bool", (input: string, pattern: string) => compileRE2(pattern).test(input));
  environment.registerFunction("string.find(string): string", (input: string, pattern: string) => compileRE2(pattern).exec(input)?.[0] ?? "");
  environment.registerFunction("string.findAll(string): list<string>", (input: string, pattern: string) => findAllRE2(input, pattern));
  environment.registerFunction("string.findAll(string, int): list<string>", (input: string, pattern: string, limit: bigint) => findAllRE2(input, pattern, limit));
}

export function useKubernetesRegex(node: ASTNode): void {
  if (node.op === "rcall" && node.args[0] === "matches") node.args[0] = "kubernetesMatches";
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) {
      for (const entry of value) visit(entry);
    } else if (typeof value === "object" && value !== null && "op" in value && "args" in value) {
      useKubernetesRegex(value as ASTNode);
    }
  };
  visit(node.args);
}
