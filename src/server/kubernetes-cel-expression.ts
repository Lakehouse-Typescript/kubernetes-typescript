import type { ASTNode, Environment, ParseResult } from "@marcbachmann/cel-js";
import { limitCelCost } from "./kubernetes-cel-cost.js";
import { validateKubernetesLiterals } from "./kubernetes-cel-validation.js";
import { adaptHas } from "./kubernetes-has-cel.js";
import { adaptQuantifier } from "./kubernetes-macros-cel.js";
import { parseOptionalElements } from "./kubernetes-optional-elements-cel.js";
import { useKubernetesRegex } from "./kubernetes-regex-cel.js";
import { useKubernetesStrings } from "./kubernetes-strings-cel.js";
import { adaptTime } from "./kubernetes-time-cel.js";
import { adaptOperator } from "./kubernetes-values-cel.js";

/** Corrects how the CEL library evaluates has(), comparisons, list additions, quantifiers, durations and time zones. */
function adaptKubernetesExpression(node: ASTNode): void {
  adaptHas(node);
  adaptOperator(node);
  adaptQuantifier(node);
  adaptTime(node);
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) for (const entry of value) visit(entry);
    else if (typeof value === "object" && value !== null && "op" in value && "args" in value) adaptKubernetesExpression(value as ASTNode);
  };
  visit(node.args);
}

/**
 * Parses an expression with the semantics, the functions and the cost limit of the Kubernetes API server.
 * An expression costs more if the API server knows the types of its variables, as it does for custom resources.
 */
export function parseKubernetesExpression(environment: Environment, expression: string, typed = false): ParseResult {
  const parsed = parseOptionalElements(environment, expression);
  adaptKubernetesExpression(parsed.ast);
  useKubernetesRegex(parsed.ast);
  useKubernetesStrings(parsed.ast);
  return limitCelCost(validateKubernetesLiterals(parsed, environment), typed);
}
